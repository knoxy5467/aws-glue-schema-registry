//go:build integration

// Package kafkaharness owns the Kafka container lifecycle for the integration
// suite. It replaces the earlier docker-compose path. testcontainers-go
// starts the container from the test process. That removes the out-of-band
// "docker compose up" step. Each suite can also get its own broker.
//
// docker-compose.yml stays under integration-tests/ as a fallback. Use it
// where the test process cannot reach /var/run/docker.sock, as on some CI
// runners. The KAFKA_BROKER env var still wins over the broker that
// testcontainers starts, so compose-based runs keep working.
package kafkaharness

import (
	"context"
	"errors"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/kafka"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/containerguard"
)

var errNoBrokers = errors.New("kafkaharness: Brokers() returned no addresses")

// Default Confluent KRaft image used by testcontainers-go's Kafka module.
// Pinned so test runs stay reproducible across machines.
const defaultKafkaImage = "confluentinc/confluent-local:7.6.1"

// kafkaPublicPort is the listener port that the Kafka module publishes to the host.
const kafkaPublicPort = "9093/tcp"

// Broker bundles the listener addresses a test needs to connect.
//
// Bootstrap is the host-side address (used by sarama, segmentio, confluent
// clients running in the same process as the test). The testcontainers-go
// Kafka module also exposes container-network listeners but tests
// always run in-process, so we only surface the host listener.
type Broker struct {
	Bootstrap string
	Container *kafka.KafkaContainer
}

// Start brings up a Kafka KRaft container and returns a Broker. The
// container is torn down via t.Cleanup so callers don't have to think
// about lifecycle. If KAFKA_BROKER is set, Start short-circuits and
// returns that address without launching a container. This keeps the
// docker-compose path usable for CI environments that pre-provision Kafka.
//
// Prefer StartShared (called from TestMain) over Start (called from each
// SetupSuite). Start is kept for tests that need broker isolation.
// The default flow uses a single package-level container. See TestMain
// in tests/main_test.go.
func Start(ctx context.Context, t testing.TB) *Broker {
	t.Helper()

	if override := os.Getenv("KAFKA_BROKER"); override != "" {
		t.Logf("kafkaharness: KAFKA_BROKER=%s — skipping testcontainers and using the supplied broker", override)
		return &Broker{Bootstrap: override}
	}

	broker, stop, err := startContainer(ctx)
	require.NoError(t, err, "kafkaharness: failed to start Kafka testcontainer")
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Logf("kafkaharness: container teardown returned error (non-fatal): %v", err)
		}
	})
	return broker
}

// StartShared is the TestMain-friendly variant of Start. It returns a
// stop func instead of registering t.Cleanup, because TestMain has no
// testing.TB. The KAFKA_BROKER short-circuit applies the same way.
//
// Call it from a package-level TestMain. Defer the stop func and export
// the bootstrap address as KAFKA_BROKER. Later Start calls then reuse
// the same broker.
func StartShared(ctx context.Context) (*Broker, func() error, error) {
	if override := os.Getenv("KAFKA_BROKER"); override != "" {
		return &Broker{Bootstrap: override}, func() error { return nil }, nil
	}
	return startContainer(ctx)
}

// startContainer is the testing.TB-free workhorse shared by Start and
// StartShared. Returns the broker and a stop closure that terminates
// the container with a 30s fresh-context timeout.
func startContainer(ctx context.Context) (*Broker, func() error, error) {
	// The reaper publishes a port on every interface, so it stays off. This
	// launcher terminates the container itself on every path it controls.
	containerguard.DisableReaper()

	startCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	container, err := kafka.Run(startCtx,
		defaultKafkaImage,
		kafka.WithClusterID("gsr-it-integration-cluster"),
		// The broker is plaintext and unauthenticated, so publish its host port
		// on loopback only.
		testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.PortBindings = network.PortMap{
				network.MustParsePort(kafkaPublicPort): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "0"}},
			}
		}),
	)
	if err != nil {
		// The module can hand back a container together with the error, for
		// example when the readiness check fails. It is running and must go.
		if container != nil {
			err = errors.Join(err, terminate(container))
		}
		return nil, nil, err
	}

	// Refuse a container that is reachable from outside this host.
	if err := containerguard.Verify(startCtx, container); err != nil {
		return nil, nil, errors.Join(err, terminate(container))
	}

	brokers, err := brokerAddresses(startCtx, container)
	if err != nil {
		return nil, nil, err
	}

	stop := func() error { return terminate(container) }
	return &Broker{Bootstrap: brokers[0], Container: container}, stop, nil
}

// terminableBrokers is the part of a started container that startContainer
// uses after the container is up.
type terminableBrokers interface {
	Brokers(ctx context.Context) ([]string, error)
	Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error
}

// terminate stops the container with a fresh 30s context, because the context
// that started it may already be cancelled.
func terminate(c interface {
	Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error
}) error {
	stopCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return c.Terminate(stopCtx)
}

// brokerAddresses returns the listener addresses of a started container. When
// it cannot, it terminates the container. It joins any termination error to
// the setup error. The caller never receives a stop func for that container.
func brokerAddresses(ctx context.Context, c terminableBrokers) ([]string, error) {
	brokers, err := c.Brokers(ctx)
	if err == nil && len(brokers) == 0 {
		err = errNoBrokers
	}
	if err != nil {
		return nil, errors.Join(err, terminate(c))
	}
	return brokers, nil
}
