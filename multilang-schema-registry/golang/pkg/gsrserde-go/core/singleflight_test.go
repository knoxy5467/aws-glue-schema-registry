package gsrserde

import (
	"fmt"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	smithy "github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
)

// Concurrent first encodes of one definition share one lookup. Java parity:
// the LoadingCache of AWSSchemaRegistryClient loads a missing key once.
func TestEncoder_GetSchemaVersionId_SingleflightDeduplicates(t *testing.T) {
	runSingleflight(t, "encoder-lookup")
}

// TestEncoder_GetSchemaVersionId_CachedAfterFirstCall verifies that once the
// first-encode populates the cache, subsequent concurrent calls take the
// fast-path RLock branch and DON'T call Glue at all.
func TestEncoder_GetSchemaVersionId_CachedAfterFirstCall(t *testing.T) {
	mockClient := &MockGlueClient{}
	cache, _ := NewCache(300000)

	encoder := &GsrEncoder{
		client:       mockClient,
		registryName: "test-registry",
		schemaCache:  cache,
	}

	schemaVersionId := testUUIDString
	mockClient.On("GetSchemaByDefinition", mock.Anything, mock.Anything).
		Return(&glue.GetSchemaByDefinitionOutput{
			SchemaVersionId: &schemaVersionId,
			Status:          types.SchemaVersionStatusAvailable,
		}, nil)

	// Warm the cache.
	_, err := encoder.getSchemaVersionIdByDefinition("def", "schema", "JSON", "")
	require.NoError(t, err)

	// 100 cached lookups — none should reach Glue.
	mockClient.Calls = nil // reset call history
	mockClient.ExpectedCalls = nil
	// Drop any Glue stubs — if anyone calls Glue now, the assertion will
	// surface as an unexpected call.

	var wg sync.WaitGroup
	wg.Add(100)
	for i := 0; i < 100; i++ {
		go func() {
			defer wg.Done()
			id, err := encoder.getSchemaVersionIdByDefinition("def", "schema", "JSON", "")
			assert.NoError(t, err)
			assert.Equal(t, schemaVersionId, id)
		}()
	}
	wg.Wait()

	for _, c := range mockClient.Calls {
		t.Errorf("unexpected post-warm Glue call: %s", c.Method)
	}
}

// TestDecoder_GetSchema_SingleflightDeduplicates is the decoder twin: N
// concurrent first decodes of one version id share one GetSchemaVersion call.
func TestDecoder_GetSchema_SingleflightDeduplicates(t *testing.T) {
	runSingleflight(t, "decoder-lookup")
}

// TestEncoder_GetSchemaVersionId_Singleflight_CreateSchemaExactlyOnce checks
// that N concurrent first encodes of a missing schema create it once.
func TestEncoder_GetSchemaVersionId_Singleflight_CreateSchemaExactlyOnce(t *testing.T) {
	runSingleflight(t, "encoder-create")
}

// TestEncoder_SecondCacheReturnsCachedUUID asserts that the encoder cache is
// keyed by (schemaName, dataFormat) — Java parity with the
// definition→version-id Caffeine cache — and that a hit on that key short-
// circuits the Glue call.
func TestEncoder_SchemaNameDataFormatCacheKeyHits(t *testing.T) {
	mockClient := &MockGlueClient{}
	cache, _ := NewCache(300000)

	encoder := &GsrEncoder{
		client:       mockClient,
		registryName: "test-registry",
		schemaCache:  cache,
	}

	// Pre-populate the cache with the (schemaName, dataFormat, definition)
	// key the encoder uses internally. The mock has no Glue stubs — if the
	// encoder reaches Glue, the test surfaces an unexpected-call error.
	cache.Set(encoderCacheKey("schema", "JSON", "def"), &Schema{
		SchemaName:       "schema",
		SchemaDefinition: "def",
		DataFormat:       "JSON",
		SchemaVersionID:  testUUIDString,
	})

	id, err := encoder.getSchemaVersionIdByDefinition("def", "schema", "JSON", "")
	require.NoError(t, err)
	assert.Equal(t, testUUIDString, id)
	assert.Empty(t, mockClient.Calls, "cached path must not invoke Glue")
}

// TestDecoder_VersionIDCacheKeyHits asserts the symmetric decoder property:
// the cache is keyed by schema-version UUID (the value the wire-format header
// carries), Java parity with the second Caffeine cache.
func TestDecoder_VersionIDCacheKeyHits(t *testing.T) {
	mockClient := &MockGlueClient{}
	cache, _ := NewCache(300000)

	decoder := &GsrDecoder{
		client:       mockClient,
		registryName: "test-registry",
		schemaCache:  cache,
	}

	cache.Set(testUUIDString, &Schema{
		SchemaName:       "schema",
		SchemaDefinition: "def",
		DataFormat:       "JSON",
		SchemaVersionID:  testUUIDString,
	})

	schema, err := decoder.getSchemaByVersionID(testUUIDString)
	require.NoError(t, err)
	assert.Equal(t, testUUIDString, schema.SchemaVersionID)
	assert.Empty(t, mockClient.Calls, "cached path must not invoke Glue")
}

// singleflightKinds builds a cold fixture for each kind. ok selects a Glue
// fake that answers or fails. hold is called first in the Glue method that
// singleflight must share, so a test can keep that call open. key is that
// Glue method, and lookup is the read under test.
var singleflightKinds = map[string]func(t *testing.T, ok bool, hold func()) (lookup func() (string, error), fake *gluefake.Scripted, key string){
	"encoder-lookup": singleflightEncoderLookup,
	"decoder-lookup": singleflightDecoderLookup,
	"encoder-create": singleflightEncoderCreate,
}

func singleflightEncoderLookup(t *testing.T, ok bool, hold func()) (func() (string, error), *gluefake.Scripted, string) {
	serve := gluefake.ServesVersion(testUUIDString)
	fake := &gluefake.Scripted{OnGetSchemaByDefinition: func(in *glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error) {
		hold()
		if !ok {
			return nil, gluefake.Throttled()
		}
		return serve(in)
	}}
	enc, err := NewGsrEncoderForTest(fake, GsrEncoderOptions{RegistryName: "test-registry"})
	require.NoError(t, err, "encoder fixture")
	return func() (string, error) { return enc.getSchemaVersionIdByDefinition("def", "schema", "JSON", "") },
		fake, "GetSchemaByDefinition"
}

func singleflightDecoderLookup(t *testing.T, ok bool, hold func()) (func() (string, error), *gluefake.Scripted, string) {
	serve := gluefake.ServesSchema(types.DataFormatJson, "test-definition")
	fake := &gluefake.Scripted{OnGetSchemaVersion: func(in *glue.GetSchemaVersionInput) (*glue.GetSchemaVersionOutput, error) {
		hold()
		if !ok {
			return nil, gluefake.Throttled()
		}
		return serve(in)
	}}
	dec, err := NewGsrDecoderForTest(fake, GsrDecoderOptions{RegistryName: "test-registry"})
	require.NoError(t, err, "decoder fixture")
	return func() (string, error) {
		s, err := dec.getSchemaByVersionID(testUUIDString)
		if err != nil {
			return "", err
		}
		return s.SchemaDefinition, nil
	}, fake, "GetSchemaVersion"
}

func singleflightEncoderCreate(t *testing.T, ok bool, hold func()) (func() (string, error), *gluefake.Scripted, string) {
	fake := &gluefake.Scripted{
		OnGetSchemaByDefinition: func(*glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error) {
			return nil, newEntityNotFoundError()
		},
		OnCreateSchema: func(*glue.CreateSchemaInput) (*glue.CreateSchemaOutput, error) {
			hold()
			if !ok {
				return nil, gluefake.Throttled()
			}
			return &glue.CreateSchemaOutput{SchemaVersionId: aws.String(testUUIDString), LatestSchemaVersion: ptrInt64(1)}, nil
		},
		OnPutSchemaVersionMetadata: gluefake.AcceptsMetadata,
	}
	enc, err := NewGsrEncoderForTest(fake, GsrEncoderOptions{RegistryName: "test-registry", SchemaAutoRegistrationEnabled: true})
	require.NoError(t, err, "encoder fixture")
	return func() (string, error) { return enc.getSchemaVersionIdByDefinition("def", "schema-name", "JSON", "") },
		fake, "CreateSchema"
}

// runSingleflight starts 32 callers on a cold fixture of kind. The Glue call
// of the first caller stays open until every other caller is blocked behind
// it, so the wave overlaps by construction. The test runs in a synctest
// bubble. There Wait returns once every goroutine is durably blocked: the
// leader on the held Glue call and the others on the shared call. The wave
// must make one Glue call, whether Glue then answers or fails. When Glue
// answers, every caller gets the value. When it fails, every caller gets the
// Glue error and the error is not cached. A later call reaches Glue again.
func runSingleflight(t *testing.T, kind string) {
	const n = 32
	want := map[string]string{"encoder-lookup": testUUIDString, "decoder-lookup": "test-definition", "encoder-create": testUUIDString}[kind]
	type result struct {
		got string
		err error
	}
	for _, ok := range []bool{true, false} {
		t.Run(fmt.Sprintf("%s/glue-ok=%t", kind, ok), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				lookup, fake, key := singleflightKinds[kind](t, ok, func() { <-release })
				results := make([]result, n)
				var wg sync.WaitGroup
				for i := range results {
					wg.Go(func() { results[i].got, results[i].err = lookup() })
				}
				synctest.Wait()
				// Release the callers before any check, so that a failure
				// reports itself instead of leaving them blocked.
				overlapped := fake.Count(key)
				close(release)
				wg.Wait()
				assert.Equal(t, 1, overlapped, "the callers overlap behind one open Glue call")

				for i, r := range results {
					if ok {
						assert.NoError(t, r.err, "caller %d succeeds", i)
						assert.Equal(t, want, r.got, "caller %d gets the value", i)
					} else {
						assert.ErrorAs(t, r.err, new(smithy.APIError), "caller %d gets the Glue error", i)
					}
				}
				assert.Equal(t, 1, fake.Count(key), "one shared Glue call")
				if ok {
					return
				}
				_, err := lookup()
				require.Error(t, err, "the error is not cached")
				assert.Equal(t, 2, fake.Count(key), "a later call reaches Glue again")
			})
		})
	}
}
