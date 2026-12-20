package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/GolangDemoGSRKafka/pkg/config"
	pb "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/GolangDemoGSRKafka/pkg/proto"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer"
)

// consumeWindow is how long the demo consumes before it stops by itself.
const consumeWindow = 30 * time.Second

// readTimeout bounds one read, so a worker notices that it was cancelled.
const readTimeout = 5 * time.Second

// retryDelay is how long a worker waits after a read error that is not a
// timeout. It is a variable so that tests can run without the wait.
var retryDelay = time.Second

func main() {
	if err := run(); err != nil {
		log.Fatalf("consumer: %v", err)
	}
}

func run() error {
	// Command line arguments
	var (
		brokers    = flag.String("brokers", "localhost:9092", "Kafka brokers (comma-separated)")
		userTopic  = flag.String("user-topic", "user-events", "Topic for user messages")
		orderTopic = flag.String("order-topic", "order-events", "Topic for order messages")
		groupID    = flag.String("group-id", "gsr-demo-consumer", "Consumer group ID")
		configPath = flag.String("config", "./gsr.properties", "Path to the config file")
	)
	flag.Parse()

	cfg := config.NewConfig(*brokers, *userTopic, *orderTopic, *configPath)
	if err := cfg.Validate(); err != nil {
		return err
	}

	log.Printf("Starting Kafka Consumer with GSR...")
	log.Printf("Kafka Brokers: %v", cfg.Kafka.Brokers)
	log.Printf("User topic: %s, order topic: %s", cfg.Kafka.UserTopic, cfg.Kafka.OrderTopic)
	log.Printf("Group ID: %s", *groupID)

	gsrConfig, err := config.LoadGSRConfig(cfg.AWS.ConfigPath)
	if err != nil {
		return err
	}
	userDeserializer, err := createUserDeserializer(gsrConfig)
	if err != nil {
		return err
	}
	orderDeserializer, err := createOrderDeserializer(gsrConfig)
	if err != nil {
		return errors.Join(err, userDeserializer.Close())
	}

	// Every topic gets the handler for its own message type. The type comes
	// from which flag named the topic, never from the topic's name.
	handlers := map[string]messageHandler{
		cfg.Kafka.UserTopic: func(m kafka.Message) error {
			return processUserMessage(m, userDeserializer)
		},
		cfg.Kafka.OrderTopic: func(m kafka.Message) error {
			return processOrderMessage(m, orderDeserializer)
		},
	}
	workers := make([]worker, 0, len(handlers))
	for topic, handle := range handlers {
		workers = append(workers, worker{
			topic: topic,
			reader: kafka.NewReader(kafka.ReaderConfig{
				Brokers:        cfg.Kafka.Brokers,
				Topic:          topic,
				GroupID:        *groupID,
				StartOffset:    kafka.FirstOffset,
				CommitInterval: time.Second,
				MaxBytes:       10e6, // 10MB
			}),
			handle: handle,
		})
	}

	ctx, cancel := context.WithTimeout(context.Background(), consumeWindow)
	defer cancel()
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigChan)
	go func() {
		select {
		case <-sigChan:
			log.Println("Received interrupt signal, shutting down...")
			cancel()
		case <-ctx.Done():
		}
	}()

	log.Println("Consumer started. Press Ctrl+C to stop...")
	runErr := runWorkers(ctx, cancel, workers)

	closeErr := errors.Join(userDeserializer.Close(), orderDeserializer.Close())
	log.Println("Consumer stopped")
	return errors.Join(runErr, closeErr)
}

// messageHandler processes one message of the topic it was registered for.
type messageHandler func(kafka.Message) error

// messageReader is the part of *kafka.Reader that a worker uses.
type messageReader interface {
	ReadMessage(ctx context.Context) (kafka.Message, error)
	Close() error
}

// worker reads one topic and hands every message to its handler.
type worker struct {
	topic  string
	reader messageReader
	handle messageHandler
}

// runWorkers runs every worker until ctx ends. A worker that fails cancels
// the rest through cancel. It returns after all workers have stopped, with
// every worker error and every reader close error joined.
func runWorkers(ctx context.Context, cancel context.CancelFunc, workers []worker) error {
	var wg sync.WaitGroup
	errCh := make(chan error, len(workers))
	for _, w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.consume(ctx); err != nil {
				errCh <- err
				cancel()
			}
		}()
	}
	wg.Wait()
	close(errCh)

	var errs []error
	for err := range errCh {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// consume reads until ctx ends. It closes the reader on the way out and joins
// the close error to the result.
func (w worker) consume(ctx context.Context) (err error) {
	defer func() {
		if closeErr := w.reader.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close reader for topic %s: %w", w.topic, closeErr))
		}
	}()

	log.Printf("Started consuming from topic: %s", w.topic)
	for ctx.Err() == nil {
		// A read timeout lets the loop check for cancellation.
		readCtx, readCancel := context.WithTimeout(ctx, readTimeout)
		message, readErr := w.reader.ReadMessage(readCtx)
		readCancel()

		if readErr != nil {
			if ctx.Err() != nil {
				break
			}
			if errors.Is(readErr, context.DeadlineExceeded) {
				continue
			}
			log.Printf("Error reading message from %s: %v", w.topic, readErr)
			select {
			case <-ctx.Done():
			case <-time.After(retryDelay):
			}
			continue
		}

		log.Printf("Received message from %s: key=%s, partition=%d, offset=%d, size=%d bytes",
			w.topic, string(message.Key), message.Partition, message.Offset, len(message.Value))
		if handleErr := w.handle(message); handleErr != nil {
			log.Printf("Error processing message from %s: %v", w.topic, handleErr)
		}
	}
	log.Printf("Stopping consumer for topic: %s", w.topic)
	return nil
}

// createUserDeserializer creates a GSR deserializer for User messages
func createUserDeserializer(gsrConfig map[string]string) (*deserializer.Deserializer, error) {
	sampleUser := &pb.User{}
	gsrDeserializer, err := deserializer.NewDeserializer(
		config.ProtobufConfiguration(gsrConfig, sampleUser.ProtoReflect().Descriptor()))
	if err != nil {
		return nil, fmt.Errorf("failed to create GSR deserializer for User: %w", err)
	}
	return gsrDeserializer, nil
}

// createOrderDeserializer creates a GSR deserializer for Order messages
func createOrderDeserializer(gsrConfig map[string]string) (*deserializer.Deserializer, error) {
	sampleOrder := &pb.Order{}
	gsrDeserializer, err := deserializer.NewDeserializer(
		config.ProtobufConfiguration(gsrConfig, sampleOrder.ProtoReflect().Descriptor()))
	if err != nil {
		return nil, fmt.Errorf("failed to create GSR deserializer for Order: %w", err)
	}
	return gsrDeserializer, nil
}

// processUserMessage deserializes and processes a User message
func processUserMessage(message kafka.Message, userDeserializer *deserializer.Deserializer) error {
	// Check if data can be deserialized
	if !userDeserializer.CanDeserialize(message.Value) {
		return fmt.Errorf("user message cannot be deserialized")
	}

	// Deserialize the GSR-encoded data
	deserializedMessage, err := userDeserializer.Deserialize(message.Topic, message.Value)
	if err != nil {
		return fmt.Errorf("failed to deserialize user message: %w", err)
	}

	// Convert dynamic proto message to concrete User message (following integration test pattern)
	protoMessage, ok := deserializedMessage.(proto.Message)
	if !ok {
		return fmt.Errorf("deserialized message should be a proto.Message, got %T", deserializedMessage)
	}

	user, err := convertDynamicToUser(protoMessage)
	if err != nil {
		return fmt.Errorf("failed to convert dynamic message to User: %w", err)
	}

	// Print the user information
	printUser(user)
	return nil
}

// processOrderMessage deserializes and processes an Order message
func processOrderMessage(message kafka.Message, orderDeserializer *deserializer.Deserializer) error {
	// Check if data can be deserialized
	if !orderDeserializer.CanDeserialize(message.Value) {
		return fmt.Errorf("order message cannot be deserialized")
	}

	// Deserialize the GSR-encoded data
	deserializedMessage, err := orderDeserializer.Deserialize(message.Topic, message.Value)
	if err != nil {
		return fmt.Errorf("failed to deserialize order message: %w", err)
	}

	// Convert dynamic proto message to concrete Order message (following integration test pattern)
	protoMessage, ok := deserializedMessage.(proto.Message)
	if !ok {
		return fmt.Errorf("deserialized message should be a proto.Message, got %T", deserializedMessage)
	}

	order, err := convertDynamicToOrder(protoMessage)
	if err != nil {
		return fmt.Errorf("failed to convert dynamic message to Order: %w", err)
	}

	// Print the order information
	printOrder(order)
	return nil
}

// convertDynamicToUser converts a dynamic protobuf message to a concrete User message (following integration test pattern)
func convertDynamicToUser(dynamic proto.Message) (*pb.User, error) {
	// Serialize the dynamic message to bytes
	data, err := proto.Marshal(dynamic)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal dynamic user message: %w", err)
	}

	// Deserialize into the concrete User type
	concrete := &pb.User{}
	if err := proto.Unmarshal(data, concrete); err != nil {
		return nil, fmt.Errorf("failed to unmarshal to User: %w", err)
	}

	return concrete, nil
}

// convertDynamicToOrder converts a dynamic protobuf message to a concrete Order message (following integration test pattern)
func convertDynamicToOrder(dynamic proto.Message) (*pb.Order, error) {
	// Serialize the dynamic message to bytes
	data, err := proto.Marshal(dynamic)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal dynamic order message: %w", err)
	}

	// Deserialize into the concrete Order type
	concrete := &pb.Order{}
	if err := proto.Unmarshal(data, concrete); err != nil {
		return nil, fmt.Errorf("failed to unmarshal to Order: %w", err)
	}

	return concrete, nil
}

// printUser displays user information in a readable format
func printUser(user *pb.User) {
	log.Println("=== USER MESSAGE ===")
	log.Printf("ID: %d", user.Id)
	log.Printf("Name: %s", user.Name)
	log.Printf("Email: %s", user.Email)
	log.Printf("Age: %d", user.Age)
	log.Printf("Hobbies: %v", user.Hobbies)
	if user.Address != nil {
		log.Printf("Address: %s, %s, %s %s, %s",
			user.Address.Street, user.Address.City, user.Address.State,
			user.Address.ZipCode, user.Address.Country)
	}
	log.Println("==================")
}

// printOrder displays order information in a readable format
func printOrder(order *pb.Order) {
	log.Println("=== ORDER MESSAGE ===")
	log.Printf("ID: %d", order.Id)
	log.Printf("User ID: %d", order.UserId)
	log.Printf("Total Amount: $%.2f", order.TotalAmount)
	log.Printf("Status: %s", order.Status.String())
	if order.CreatedAt != nil {
		log.Printf("Created At: %s", order.CreatedAt.AsTime().Format(time.RFC3339))
	}
	if len(order.Items) > 0 {
		log.Printf("Items (%d):", len(order.Items))
		for _, item := range order.Items {
			log.Printf("  - %s (ID: %d): %d x $%.2f = $%.2f",
				item.ProductName, item.ProductId, item.Quantity,
				item.UnitPrice, float64(item.Quantity)*item.UnitPrice)
		}
	}
	log.Println("====================")
}
