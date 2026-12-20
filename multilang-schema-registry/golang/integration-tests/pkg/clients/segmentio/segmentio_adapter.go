//go:build integration

// Package segmentio is the segmentio/kafka-go adapter for the scenario
// harness. It is pure Go, like sarama. The adapter stays because the earlier
// suite was built on segmentio. Removing it before validating sarama parity
// would break existing tests.
package segmentio

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/clients"
)

// Adapter is the segmentio-backed clients.Adapter.
type Adapter struct {
	brokers []string
}

// New constructs an Adapter against the given Kafka bootstrap list.
func New(brokers []string) (*Adapter, error) {
	if len(brokers) == 0 {
		return nil, errors.New("segmentio adapter: no brokers supplied")
	}
	// Copy, so a later write to the caller's slice cannot redirect the adapter.
	return &Adapter{brokers: slices.Clone(brokers)}, nil
}

// Name implements clients.Adapter.
func (a *Adapter) Name() string { return "segmentio" }

// Produce uses a fresh kafka.Writer per call — the Writer is cheap and
// keeping it scoped avoids state leaking across topics.
func (a *Adapter) Produce(ctx context.Context, topic string, key, value []byte) (err error) {
	// A private transport keeps topic metadata from being shared through
	// the package-level default across parallel produces.
	transport := &kafka.Transport{}
	defer transport.CloseIdleConnections()
	w := &kafka.Writer{
		Addr:      kafka.TCP(a.brokers...),
		Topic:     topic,
		Balancer:  &kafka.LeastBytes{},
		Transport: transport,
	}
	defer clients.CloseInto(&err, "segmentio: close writer", w)

	if err := a.ensureTopic(ctx, topic); err != nil {
		return err
	}
	return w.WriteMessages(ctx, kafka.Message{Key: key, Value: value})
}

// ensureTopic creates topic with one partition if it does not exist and
// waits until the broker reports a leader for it. The writer does not
// create missing topics, so Produce would otherwise race topic creation.
func (a *Adapter) ensureTopic(ctx context.Context, topic string) (err error) {
	conn, err := kafka.DialContext(ctx, "tcp", a.brokers[0])
	if err != nil {
		return fmt.Errorf("segmentio: dial broker: %w", err)
	}
	defer clients.CloseInto(&err, "segmentio: close broker connection", conn)

	controller, err := conn.Controller()
	if err != nil {
		return fmt.Errorf("segmentio: find controller: %w", err)
	}
	ctrl, err := kafka.DialContext(ctx, "tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return fmt.Errorf("segmentio: dial controller: %w", err)
	}
	defer clients.CloseInto(&err, "segmentio: close controller connection", ctrl)

	// A topic that already exists is not an error; readiness is checked below.
	_ = ctrl.CreateTopics(kafka.TopicConfig{Topic: topic, NumPartitions: 1, ReplicationFactor: 1})

	for {
		partitions, perr := ctrl.ReadPartitions(topic)
		if perr == nil && len(partitions) > 0 && partitions[0].Leader.ID >= 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("segmentio: topic %q not ready: %w", topic, ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// Consume reads one message from partition 0 starting at the oldest
// offset. It uses a partition reader with no consumer group, so it needs
// no group coordinator and shares no committed-offset state across calls.
func (a *Adapter) Consume(ctx context.Context, topic string) (_ []byte, err error) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     a.brokers,
		Topic:       topic,
		Partition:   0,
		StartOffset: kafka.FirstOffset,
	})
	defer clients.CloseInto(&err, "segmentio: close reader", r)

	if _, deadlineSet := ctx.Deadline(); !deadlineSet {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, clients.DefaultConsumeTimeout)
		defer cancel()
	}

	msg, err := r.ReadMessage(ctx)
	if err != nil {
		return nil, fmt.Errorf("segmentio: read: %w", err)
	}
	return msg.Value, nil
}

// Close is a no-op; per-call Writer/Reader release themselves via defer.
func (a *Adapter) Close() error { return nil }

// Compile-time assertion that *Adapter satisfies clients.Adapter.
var _ clients.Adapter = (*Adapter)(nil)
