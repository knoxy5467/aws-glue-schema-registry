// Package testkit holds small helpers that tests across the library and the
// integration module share. Its subpackages hold the Glue fakes, the wire
// frame builder, error-chain checks, the all-pairs generator and Avro
// fixtures.
//
// The package imports common, so the in-package tests of common cannot use
// it.
package testkit

import (
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

// MustNew calls a constructor and fails the test when it returns an error.
func MustNew[C, T any](t testing.TB, newFn func(C) (T, error), cfg C) T {
	t.Helper()
	v, err := newFn(cfg)
	require.NoError(t, err)
	return v
}

// Config builds a configuration for one data format plus extra keys.
func Config(format common.DataFormat, extra map[string]any) *common.Configuration {
	configs := map[string]any{common.DataFormatTypeKey: format}
	for k, v := range extra {
		configs[k] = v
	}
	return common.NewConfiguration(configs)
}

// TestSecretKey is the secret of every StaticCreds provider.
const TestSecretKey = "fake-secret"

// StaticCreds returns a provider of fixed fake credentials. An empty access
// key means "AKIDEXAMPLE". Rows that must tell providers apart pass their own
// key and look for it in the signed request.
func StaticCreds(accessKey string) aws.CredentialsProvider {
	if accessKey == "" {
		accessKey = "AKIDEXAMPLE"
	}
	return credentials.NewStaticCredentialsProvider(accessKey, TestSecretKey, "")
}

// RunConcurrently runs fn(0) to fn(n-1) on n goroutines that start together
// and waits for all of them. fn reports through t.Errorf; it must not call
// t.FailNow, require or t.Fatal. Build the inputs before the call.
func RunConcurrently(t testing.TB, n int, fn func(i int)) {
	t.Helper()
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			fn(i)
		}(i)
	}
	close(start)
	wg.Wait()
}

// CloseRace describes a Close that lands while calls run.
type CloseRace struct {
	// Workers is the number of goroutines. Each runs Op Iterations times.
	Workers, Iterations int
	// CloseAfter is the wait between starting the workers and calling Close.
	CloseAfter time.Duration
	// Op is the call under test. It runs on the worker goroutines.
	Op func() error
	// Close closes the object under test. It must return nil.
	Close func() error
	// IsClosed reports whether an Op error is the closed error.
	IsClosed func(error) bool
}

// RaceResult counts the outcomes of the Op calls.
type RaceResult struct {
	OK, Closed int
}

// RunCloseRace runs the race that r describes. Every Op call must succeed or
// fail with the closed error. Any other error fails the test with the
// worker and iteration that saw it.
func RunCloseRace(t testing.TB, r CloseRace) RaceResult {
	t.Helper()
	var mu sync.Mutex
	var res RaceResult
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunConcurrently(t, r.Workers, func(w int) {
			for i := 0; i < r.Iterations; i++ {
				err := r.Op()
				mu.Lock()
				switch {
				case err == nil:
					res.OK++
				case r.IsClosed(err):
					res.Closed++
				default:
					t.Errorf("worker %d call %d: want success or the closed error, got %v", w, i, err)
				}
				mu.Unlock()
			}
		})
	}()
	time.Sleep(r.CloseAfter)
	require.NoError(t, r.Close())
	<-done
	return res
}
