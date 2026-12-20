//go:build integration

package integration_tests

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"testing"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/kafkaharness"
)

// TestMain delegates to runTestMain so deferred teardown runs before exit.
func TestMain(m *testing.M) {
	os.Exit(runTestMain(m))
}

// unroutableGlueEndpoint refuses connections, so a Glue client that bypasses
// the fake fails at once instead of reaching AWS.
const unroutableGlueEndpoint = "http://127.0.0.1:9"

// pinFakeModeEnv points the Glue SDK at the unroutable endpoint and
// disables IMDS, unless GSR_GLUE=real. AWS_PROFILE and the shared config
// and credentials file variables are left alone.
func pinFakeModeEnv() {
	if mode := os.Getenv("GSR_GLUE"); mode != "" && mode != string(glueModeFake) {
		return
	}
	_ = os.Setenv("AWS_ENDPOINT_URL_GLUE", unroutableGlueEndpoint)
	_ = os.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

// runTestMain owns the package-level Kafka container so every suite and
// the round-trip matrix share one broker per `go test` run. It exports the
// shared bootstrap as KAFKA_BROKER, which kafkaharness.Start honors, and
// skips the container when no integration test will run. It returns the
// exit code instead of exiting so the deferred teardown runs.
func runTestMain(m *testing.M) int {
	pinFakeModeEnv()
	if os.Getenv("KAFKA_BROKER") == "" && os.Getenv("AWS_INTEGRATION") == "1" {
		broker, stop, err := kafkaharness.StartShared(context.Background())
		if err != nil {
			fmt.Fprintf(os.Stderr, "integration TestMain: kafkaharness.StartShared: %v\n", err)
			return 1
		}
		// The reaper is off, so nothing else removes the broker. Stop it once,
		// on a normal exit or on an interrupt.
		var stopOnce sync.Once
		teardown := func() {
			stopOnce.Do(func() {
				if err := stop(); err != nil {
					// Stderr only; a teardown error must not mask m.Run's exit code.
					fmt.Fprintf(os.Stderr, "integration TestMain: container teardown (non-fatal): %v\n", err)
				}
			})
		}
		defer teardown()
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
		defer signal.Stop(sigCh)
		go func() {
			if _, ok := <-sigCh; ok {
				teardown()
				os.Exit(130)
			}
		}()
		if broker != nil && broker.Bootstrap != "" {
			_ = os.Setenv("KAFKA_BROKER", broker.Bootstrap)
		}
	}
	return m.Run()
}
