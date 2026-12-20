//go:build integration

// Package clientstest holds the constructor contract that every Kafka
// adapter must meet. Each adapter package calls AdapterContract from its own
// test. New does no I/O, so the contract needs no broker.
package clientstest

import (
	"strings"
	"testing"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/clients"
)

// AdapterContract checks an adapter constructor. A nil or empty broker list
// must fail with "<name> adapter: no brokers supplied". One broker must give
// an adapter named wantName. The name must be lowercase with no spaces, as
// clients.Adapter documents. Close must return nil twice, since it is
// idempotent.
func AdapterContract(t *testing.T, newFn func([]string) (clients.Adapter, error), wantName string) {
	t.Helper()
	for _, tc := range []struct {
		name    string
		brokers []string
	}{{"nil-brokers", nil}, {"empty-brokers", []string{}}} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := newFn(tc.brokers)
			if err == nil {
				t.Fatalf("New(%v) returned no error", tc.brokers)
			}
			if want := wantName + " adapter: no brokers supplied"; err.Error() != want {
				t.Errorf("New(%v) error = %q, want %q", tc.brokers, err.Error(), want)
			}
		})
	}
	t.Run("one-broker", func(t *testing.T) {
		a, err := newFn([]string{"127.0.0.1:9"})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if got := a.Name(); got != wantName {
			t.Errorf("Name() = %q, want %q", got, wantName)
		}
		if got := a.Name(); got != strings.ToLower(got) || strings.ContainsAny(got, " \t") {
			t.Errorf("Name() = %q, want lowercase with no spaces", got)
		}
		for i := 1; i <= 2; i++ {
			if err := a.Close(); err != nil {
				t.Errorf("Close call %d: %v", i, err)
			}
		}
	})
}
