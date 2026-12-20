//go:build integration

package integration_tests

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// Concurrency scenarios. Shared serializer and deserializer instances run
// under TestMultiThreadedIntegrationSuite in inprocess_matrix_test.go.

// concurrent first-encode of the same schema only
// calls CreateSchema once. The encoder's singleflight wrapping
// guarantees this. We pin the Serializer-level invariant by
// running N goroutines against the same schemaName + definition and
// asserting CreateSchema's count is 1.
//
// requiresFake=true. The "exactly one CreateSchema"
// assertion is fake-only.
func TestConcurrency_SingleflightFirstEncode(t *testing.T) {
	t.Parallel()
	scenarioGate(t, false, true)
	h := newGlueHandle(t)
	enc, err := gsrcore.NewGsrEncoderForTest(h.Client, gsrcore.GsrEncoderOptions{
		RegistryName:                  "default-registry",
		SchemaAutoRegistrationEnabled: true,
	})
	require.NoError(t, err)

	const goroutines = 32
	schemaName := randomGlueName(t, "sf-31")

	// Collect per-goroutine errors so a regression that makes the
	// cached-path branch nil-deref (or any other latent encoder bug)
	// surfaces alongside the CreateSchema count. An earlier draft
	// discarded the error with `_, _ = enc.Encode(...)`; the review
	// flagged that pattern as "all 32 goroutines could be erroring
	// and the test would still pass as long as CreateSchema fires
	// exactly once".
	errs := make(chan error, goroutines)
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			_, err := enc.Encode([]byte("payload"), schemaName, &gsrcore.Schema{
				SchemaDefinition: avroSchemaLifecycle,
				SchemaName:       schemaName,
				DataFormat:       "AVRO",
			})
			if err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err, "singleflight encoder must not error on the cached-path branch")
	}

	require.Equal(t, 1, h.Fake.Count("CreateSchema"),
		"N concurrent first-encodes of the same schema must collapse to one CreateSchema call (singleflight)")
}
