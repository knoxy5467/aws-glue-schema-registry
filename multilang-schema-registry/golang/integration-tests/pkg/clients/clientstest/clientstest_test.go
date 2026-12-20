//go:build integration

package clientstest

import (
	"context"
	"errors"
	"testing"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/clients"
)

// stubAdapter meets the contract, so the contract must pass on it.
type stubAdapter struct{}

func (stubAdapter) Name() string                                          { return "stub" }
func (stubAdapter) Produce(context.Context, string, []byte, []byte) error { return nil }
func (stubAdapter) Consume(context.Context, string) ([]byte, error)       { return nil, nil }
func (stubAdapter) Close() error                                          { return nil }

func newStub(brokers []string) (clients.Adapter, error) {
	if len(brokers) == 0 {
		return nil, errors.New("stub adapter: no brokers supplied")
	}
	return stubAdapter{}, nil
}

func TestAdapterContract_PassesOnAConformingAdapter(t *testing.T) {
	AdapterContract(t, newStub, "stub")
}
