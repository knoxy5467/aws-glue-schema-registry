//go:build integration

// Package sarama is the IBM/sarama adapter for the scenario
// harness. Pure-Go, no C toolchain, no librdkafka — this is the "always works"
// path that every scenario can rely on.
package sarama

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/IBM/sarama"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/clients"
)

// Adapter is the sarama clients.Adapter. Each Produce and Consume call builds
// its own sarama client from the broker list.
type Adapter struct {
	brokers []string
}

// New constructs an Adapter against the given Kafka bootstrap list.
// Returns an error only when brokers is empty — sarama itself will
// surface broker-reachability errors lazily on the first call.
func New(brokers []string) (*Adapter, error) {
	if len(brokers) == 0 {
		return nil, errors.New("sarama adapter: no brokers supplied")
	}
	// Copy, so a later write to the caller's slice cannot redirect the adapter.
	return &Adapter{brokers: slices.Clone(brokers)}, nil
}

// Name implements clients.Adapter.
func (a *Adapter) Name() string { return "sarama" }

// Produce sends a single message synchronously. Uses idempotent
// producer config so retries don't cause duplicates — the harness
// asserts byte-identical round-trip and duplicates would defeat that.
func (a *Adapter) Produce(ctx context.Context, topic string, key, value []byte) (err error) {
	cfg := sarama.NewConfig()
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Producer.Retry.Max = 3
	cfg.Producer.Return.Successes = true
	cfg.Producer.Idempotent = true
	cfg.Net.MaxOpenRequests = 1

	producer, perr := sarama.NewSyncProducer(a.brokers, cfg)
	if perr != nil {
		return fmt.Errorf("sarama: new producer: %w", perr)
	}

	msg := &sarama.ProducerMessage{
		Topic: topic,
		Key:   sarama.ByteEncoder(key),
		Value: sarama.ByteEncoder(value),
	}

	// sarama's SyncProducer doesn't accept ctx, so we run the send in
	// a goroutine and select on ctx. The wg ensures producer.Close()
	// only runs after the goroutine has returned — sarama.SyncProducer
	// is not safe under concurrent SendMessage + Close (Close drains
	// the internal input channel SendMessage writes to). On ctx-cancel
	// the caller doesn't wait for the send to finish (that defeats the
	// cancel) but we do queue a deferred wait+close so the goroutine
	// has somewhere to land its result without panicking. Buffered
	// `done` ensures the goroutine never blocks writing the result.
	var wg sync.WaitGroup
	done := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _, sendErr := producer.SendMessage(msg)
		done <- sendErr
	}()
	defer func() {
		wg.Wait()
		clients.CloseInto(&err, "sarama: close producer", producer)
	}()

	select {
	case sendErr := <-done:
		if sendErr != nil {
			return fmt.Errorf("sarama: send: %w", sendErr)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("sarama: produce cancelled: %w", ctx.Err())
	}
}

// Consume reads one message from topic and returns the value. Uses a
// partition consumer at OffsetOldest so the message published by
// Produce above always shows up regardless of test ordering.
func (a *Adapter) Consume(ctx context.Context, topic string) (_ []byte, err error) {
	cfg := sarama.NewConfig()
	cfg.Consumer.Return.Errors = true
	cfg.Consumer.Offsets.Initial = sarama.OffsetOldest

	consumer, cerr := sarama.NewConsumer(a.brokers, cfg)
	if cerr != nil {
		return nil, fmt.Errorf("sarama: new consumer: %w", cerr)
	}
	defer clients.CloseInto(&err, "sarama: close consumer", consumer)

	partitions, err := consumer.Partitions(topic)
	if err != nil {
		return nil, fmt.Errorf("sarama: list partitions: %w", err)
	}
	if len(partitions) == 0 {
		return nil, fmt.Errorf("sarama: topic %q has no partitions", topic)
	}

	pc, err := consumer.ConsumePartition(topic, partitions[0], sarama.OffsetOldest)
	if err != nil {
		return nil, fmt.Errorf("sarama: consume partition: %w", err)
	}
	defer clients.CloseInto(&err, "sarama: close partition consumer", pc)

	// Apply DefaultConsumeTimeout if the caller hasn't set their own;
	// the ctx is the sole authority for the wait. (An earlier version of
	// this function added a redundant time.NewTimer "defense-in-depth"
	// hard cap that violated the caller's longer ctx deadline; removed.)
	if _, deadlineSet := ctx.Deadline(); !deadlineSet {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, clients.DefaultConsumeTimeout)
		defer cancel()
	}

	select {
	case msg := <-pc.Messages():
		return msg.Value, nil
	case err := <-pc.Errors():
		return nil, fmt.Errorf("sarama: consumer error: %w", err)
	case <-ctx.Done():
		return nil, fmt.Errorf("sarama: consume cancelled: %w", ctx.Err())
	}
}

// Close is a no-op; per-call clients release themselves via defer.
func (a *Adapter) Close() error { return nil }

// Compile-time assertion that *Adapter satisfies clients.Adapter.
var _ clients.Adapter = (*Adapter)(nil)
