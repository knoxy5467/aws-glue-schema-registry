//go:build integration

package sarama

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/clients"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/clients/clientstest"
)

// TestNew_Contract runs the constructor contract that every adapter meets.
// Produce and Consume need a live broker, so only the constructor path
// runs here.
func TestNew_Contract(t *testing.T) {
	clientstest.AdapterContract(t, func(brokers []string) (clients.Adapter, error) {
		a, err := New(brokers)
		if err != nil {
			return nil, err
		}
		return a, nil
	}, "sarama")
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

// TestNew_KeepsItsOwnBrokerList writes into the slice after New. The adapter
// must still connect where it was told. NewSyncProducer can block for its
// dial timeout, so the test reads the adapter's list instead of dialling.
func TestNew_KeepsItsOwnBrokerList(t *testing.T) {
	brokers := []string{"first.invalid:9092"}
	a, err := New(brokers)
	require.NoError(t, err)
	brokers[0] = "second.invalid:9092"

	require.Equal(t, "sarama", a.Name())
	require.Equal(t, []string{"first.invalid:9092"}, a.brokers)
	require.NoError(t, a.Close())
}
