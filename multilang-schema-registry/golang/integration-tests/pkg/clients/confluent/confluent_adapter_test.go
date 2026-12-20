//go:build integration && confluent

package confluent

import (
	"testing"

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
	}, "confluent")
}

// TestNew_KeepsItsOwnBrokerList writes into the slice after New. Produce
// reads the first broker, so the adapter's list must keep the address that
// New was given.
func TestNew_KeepsItsOwnBrokerList(t *testing.T) {
	brokers := []string{"first.invalid:9092"}
	a, err := New(brokers)
	require.NoError(t, err)
	brokers[0] = "second.invalid:9092"

	require.Equal(t, []string{"first.invalid:9092"}, a.brokers)
}
