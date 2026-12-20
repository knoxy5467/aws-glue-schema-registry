//go:build integration

package kafkaharness

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
)

// fakeContainer stands in for a started Kafka container. It records the
// context of each call.
type fakeContainer struct {
	brokers      []string
	brokersErr   error
	terminateErr error
	terminated   int

	brokersCtx context.Context
	// terminateCtxErr and terminateDeadline are what Terminate saw.
	terminateCtxErr   error
	terminateDeadline time.Time
	terminateHasLimit bool
}

func (f *fakeContainer) Brokers(ctx context.Context) ([]string, error) {
	f.brokersCtx = ctx
	return f.brokers, f.brokersErr
}

func (f *fakeContainer) Terminate(ctx context.Context, _ ...testcontainers.TerminateOption) error {
	f.terminated++
	f.terminateCtxErr = ctx.Err()
	f.terminateDeadline, f.terminateHasLimit = ctx.Deadline()
	return f.terminateErr
}

// TestBrokerAddresses_Matrix crosses what Brokers returns, the Brokers error,
// the Terminate error and the state of the caller's context. A container
// that started but cannot report its brokers is still running. The caller
// never gets a stop func for it, so it must be terminated here. That must
// work even when the caller's context is already cancelled.
func TestBrokerAddresses_Matrix(t *testing.T) {
	brokersErr := errors.New("brokers failed")
	terminateErr := errors.New("terminate failed")
	results := map[string][]string{
		"nil": nil, "empty": {}, "one": {"localhost:9092"}, "two": {"a:9092", "b:9092"},
	}
	for _, result := range []string{"nil", "empty", "one", "two"} {
		for _, withBrokersErr := range []bool{false, true} {
			for _, withTerminateErr := range []bool{false, true} {
				for _, callerCtx := range []string{"live", "cancelled"} {
					name := fmt.Sprintf("brokers=%s/brokersErr=%v/terminateErr=%v/ctx=%s", result, withBrokersErr, withTerminateErr, callerCtx)
					t.Run(name, func(t *testing.T) {
						c := &fakeContainer{brokers: results[result]}
						if withBrokersErr {
							c.brokersErr = brokersErr
						}
						if withTerminateErr {
							c.terminateErr = terminateErr
						}
						ctx, cancel := context.WithCancel(context.Background())
						defer cancel()
						if callerCtx == "cancelled" {
							cancel()
						}

						before := time.Now()
						got, err := brokerAddresses(ctx, c)
						after := time.Now()
						require.Equal(t, ctx, c.brokersCtx, "Brokers must get the caller's context")

						// Terminate runs unless the container reported addresses.
						failed := withBrokersErr || len(results[result]) == 0
						if !failed {
							require.NoError(t, err, "a termination error never surfaces on success")
							require.Equal(t, results[result], got)
							require.Zero(t, c.terminated, "a healthy container keeps running")
							return
						}
						require.Nil(t, got)
						require.Equal(t, 1, c.terminated)

						// The text lists the setup error, then the termination error.
						var parts []string
						if withBrokersErr {
							require.ErrorIs(t, err, brokersErr)
							parts = append(parts, brokersErr.Error())
						} else {
							require.ErrorIs(t, err, errNoBrokers)
							parts = append(parts, "kafkaharness: Brokers() returned no addresses")
						}
						if withTerminateErr {
							require.ErrorIs(t, err, terminateErr, "the termination error is joined")
							parts = append(parts, terminateErr.Error())
						} else {
							require.NotErrorIs(t, err, terminateErr)
						}
						require.EqualError(t, err, strings.Join(parts, "\n"))

						// Terminate runs on a fresh context, whatever the caller's state.
						require.NoError(t, c.terminateCtxErr, "Terminate got a context that was already done")
						require.True(t, c.terminateHasLimit, "Terminate got a context without a deadline")
						require.False(t, c.terminateDeadline.Before(before.Add(30*time.Second)), "the deadline is shorter than 30 s")
						require.False(t, c.terminateDeadline.After(after.Add(30*time.Second)), "the deadline is longer than 30 s")
					})
				}
			}
		}
	}
}

// TestBrokerOverride crosses the two entry points with three KAFKA_BROKER
// values. The value is returned verbatim, with no split and no trim, and no
// container starts.
func TestBrokerOverride(t *testing.T) {
	for _, api := range []string{"Start", "StartShared"} {
		for _, value := range []string{"host:1", "a:1,b:2", " spaced "} {
			t.Run(fmt.Sprintf("%s/KAFKA_BROKER=%q", api, value), func(t *testing.T) {
				t.Setenv("KAFKA_BROKER", value)

				var broker *Broker
				var stop func() error
				if api == "Start" {
					broker = Start(context.Background(), t)
				} else {
					var err error
					broker, stop, err = StartShared(context.Background())
					require.NoError(t, err)
				}
				require.Equal(t, value, broker.Bootstrap)
				require.Nil(t, broker.Container, "Container should be nil when override is used")
				if api == "StartShared" {
					require.NotNil(t, stop)
					require.NoError(t, stop())
				}
			})
		}
	}
}
