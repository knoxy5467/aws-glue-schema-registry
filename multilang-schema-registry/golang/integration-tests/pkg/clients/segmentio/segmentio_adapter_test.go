//go:build integration

package segmentio

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/clients"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/clients/clientstest"
)

// TestNew_Contract runs the constructor contract that every adapter meets.
func TestNew_Contract(t *testing.T) {
	clientstest.AdapterContract(t, func(brokers []string) (clients.Adapter, error) {
		a, err := New(brokers)
		if err != nil {
			return nil, err
		}
		return a, nil
	}, "segmentio")
}

func TestNew_RefusesNoBrokers(t *testing.T) {
	for name, brokers := range map[string][]string{"nil-brokers": nil, "empty-brokers": {}} {
		t.Run(name, func(t *testing.T) {
			a, err := New(brokers)
			require.Error(t, err)
			require.Nil(t, a)
		})
	}
}

// listener accepts connections on loopback, counts them and closes each one
// at once, so a dial fails fast instead of waiting for a Kafka reply.
func listener(t *testing.T) (addr string, accepted *atomic.Int32) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	accepted = new(atomic.Int32)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			_ = conn.Close()
		}
	}()
	return ln.Addr().String(), accepted
}

// TestNew_KeepsItsOwnBrokerList writes the address of a second listener into
// the slice after New. Produce dials its first broker, so the listener that
// sees the dial shows which address the adapter uses. It must be the one
// that New was given.
func TestNew_KeepsItsOwnBrokerList(t *testing.T) {
	addrA, acceptedA := listener(t)
	addrB, acceptedB := listener(t)
	brokers := []string{addrA}
	a, err := New(brokers)
	require.NoError(t, err)
	brokers[0] = addrB

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	require.Error(t, a.Produce(ctx, "topic", nil, []byte("v")), "no broker answers, so Produce must fail")

	require.Eventually(t, func() bool { return acceptedA.Load() > 0 }, time.Second, 10*time.Millisecond,
		"the listener that New was given never saw a dial")
	require.Zero(t, acceptedB.Load(), "the adapter followed a later write to the caller's slice")

	require.Equal(t, "segmentio", a.Name())
	require.NoError(t, a.Close())
}
