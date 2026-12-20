//go:build integration

package integration_tests

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// Schema-lifecycle scenarios.

const (
	avroSchemaLifecycle = `{"type":"record","name":"User","fields":[{"name":"id","type":"string"}]}`
)

// auto-register a new schema; subsequent encode reuses
// the cached version-id. Asserted by counting CreateSchema /
// GetSchemaByDefinition invocations on the fake.
//
// gated requiresFake=true. The assertion shape (exact
// CallCounts on the GlueClient) only makes sense against fakeglue;
// real Glue has no equivalent introspection. A companion
// requiresReal=true test would assert the behavior by another route,
// such as equal wire-format prefix bytes across calls. That
// companion is fmt:lifecycle_real_test.go in the same package.
func TestLifecycle_AutoRegister_ThenCacheReuse(t *testing.T) {
	t.Parallel()
	scenarioGate(t, false, true)
	h := newGlueHandle(t)
	enc, err := gsrcore.NewGsrEncoderForTest(h.Client, gsrcore.GsrEncoderOptions{
		RegistryName:                  "default-registry",
		Compatibility:                 "BACKWARD",
		SchemaAutoRegistrationEnabled: true,
	})
	require.NoError(t, err)

	schemaName := randomGlueName(t, "lifecycle-13")
	schema := &gsrcore.Schema{
		SchemaDefinition: avroSchemaLifecycle,
		SchemaName:       schemaName,
		DataFormat:       "AVRO",
	}
	out1, err := enc.Encode([]byte("payload-1"), schemaName, schema)
	require.NoError(t, err)
	out2, err := enc.Encode([]byte("payload-2"), schemaName, schema)
	require.NoError(t, err)

	require.Equal(t, out1[:gsrcore.WireFormatHeaderSize], out2[:gsrcore.WireFormatHeaderSize],
		"both encodes should reuse the same wire-format prefix (cached version-id)")

	require.Equal(t, 1, h.Fake.Count("CreateSchema"),
		"second Encode must hit the cache, not call CreateSchema again")
	require.LessOrEqual(t, h.Fake.Count("GetSchemaByDefinition"), 1,
		"second Encode must hit the cache, not re-call GetSchemaByDefinition")
}

// pre-registered schema id is used when set explicitly. The current
// Serializer API doesn't expose an explicit "use this version id" path; the
// encoder looks up by definition every time. This test pins the behavior
// under the test-seam encoder so a future "pre-registered schema id" feature
// has a clear regression backstop. requiresFake=true.
func TestLifecycle_PreRegisteredSchemaID(t *testing.T) {
	t.Parallel()
	scenarioGate(t, false, true)
	h := newGlueHandle(t)
	schemaName := randomGlueName(t, "lifecycle-15")
	// Seed the encoder cache as if the schema were created out-of-band.
	priorSchema := &gsrcore.Schema{
		SchemaDefinition: avroSchemaLifecycle,
		SchemaName:       schemaName,
		DataFormat:       "AVRO",
		SchemaVersionID:  "00000000-0000-0000-0000-000000000123",
	}
	enc, err := gsrcore.NewGsrEncoderForTest(h.Client, gsrcore.GsrEncoderOptions{
		RegistryName: "default-registry",
	})
	require.NoError(t, err)
	gsrcore.PrimeEncoderCache(enc, priorSchema.SchemaName, priorSchema.DataFormat, priorSchema)

	out, err := enc.Encode([]byte("payload"), schemaName, priorSchema)
	require.NoError(t, err)
	// Bytes 2..17 of the wire-format prefix are the UUID; assert the
	// cached UUID flowed through verbatim.
	require.Equal(t,
		[]byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x23},
		out[2:gsrcore.WireFormatHeaderSize],
		"primed cache must short-circuit Glue lookup and use the seeded version UUID")

	require.Equal(t, 0, h.Fake.Count("GetSchemaByDefinition"), "primed cache must skip Glue lookup")
	require.Equal(t, 0, h.Fake.Count("CreateSchema"), "primed cache must skip CreateSchema")
}

// cache TTL eviction. After TTL, a fresh GetSchemaByDefinition call is made.
// Hardcoded short TTL keeps the wall-clock cost down — 50ms is comfortably
// above the cache's per-entry expiry resolution. requiresFake=true. Verifying
// TTL eviction requires counting GetSchemaByDefinition calls; that's
// fake-specific. It stays a wall-clock test with RealClock and a real
// time.Sleep, so it runs the production path end to end. The FakeClock
// contract is in pkg/gsrserde-go/core/cache_test.go.
func TestLifecycle_CacheTTLEviction(t *testing.T) {
	t.Parallel()
	scenarioGate(t, false, true)
	h := newGlueHandle(t)
	enc, err := gsrcore.NewGsrEncoderForTest(h.Client, gsrcore.GsrEncoderOptions{
		RegistryName:                  "default-registry",
		SchemaAutoRegistrationEnabled: true,
		CacheTTLMillis:                50,
	})
	require.NoError(t, err)

	schemaName := randomGlueName(t, "lifecycle-16")
	schema := &gsrcore.Schema{
		SchemaDefinition: avroSchemaLifecycle,
		SchemaName:       schemaName,
		DataFormat:       "AVRO",
	}
	_, err = enc.Encode([]byte("payload-1"), schemaName, schema)
	require.NoError(t, err)

	time.Sleep(200 * time.Millisecond) // > TTL + cleanup tick

	_, err = enc.Encode([]byte("payload-2"), schemaName, schema)
	require.NoError(t, err)

	// After TTL eviction, the second encode must re-resolve the
	// schema. GetSchemaByDefinition succeeds (the fake still has the
	// schema from the first encode), so CreateSchema is NOT called
	// twice.
	require.GreaterOrEqual(t, h.Fake.Count("GetSchemaByDefinition"), 2,
		"GetSchemaByDefinition should be called again after TTL eviction")
	require.Equal(t, 1, h.Fake.Count("CreateSchema"),
		"CreateSchema should still be called only once — the schema exists in Glue after the first encode")
}

// Cache size eviction. Distinct schemas beyond the cache size evict the
// oldest entry. GsrEncoderOptions.CacheSize sets the hard cap.
//
// Integration contract: with CacheSize=3, register 4 distinct
// schemas in insertion order; the 4th insert evicts the oldest (name[0]).
// Re-encoding name[0] must then fire a fresh GetSchemaByDefinition —
// one more than the post-fill baseline. Proving the cache MISSED on
// the oldest entry rather than returning the stale cached version.
func TestLifecycle_CacheSizeEviction(t *testing.T) {
	t.Parallel()
	scenarioGate(t, false, true) // fake-only assertion via CallCounts
	h := newGlueHandle(t)
	enc, err := gsrcore.NewGsrEncoderForTest(h.Client, gsrcore.GsrEncoderOptions{
		RegistryName:                  "default-registry",
		SchemaAutoRegistrationEnabled: true,
		CacheSize:                     3,
	})
	require.NoError(t, err)

	// Register 4 distinct schemas — cap=3 means the first eviction
	// happens on schema #4's insert. We then re-encode schema #1 and
	// expect a fresh GetSchemaByDefinition (proving its cache entry
	// was evicted, not just stale).
	names := make([]string, 4)
	for i := range names {
		names[i] = randomGlueName(t, fmt.Sprintf("lifecycle-17-%d", i))
		if h.Cleanup != nil {
			h.Cleanup.TrackSchema("default-registry", names[i])
		}
		_, err := enc.Encode([]byte("p"), names[i], &gsrcore.Schema{
			SchemaDefinition: avroSchemaLifecycle,
			SchemaName:       names[i],
			DataFormat:       "AVRO",
		})
		require.NoError(t, err)
	}

	baselineGet := h.Fake.Count("GetSchemaByDefinition")

	// Re-encode the oldest — if size eviction works, this triggers
	// GetSchemaByDefinition again (one more than baseline).
	_, err = enc.Encode([]byte("p"), names[0], &gsrcore.Schema{
		SchemaDefinition: avroSchemaLifecycle,
		SchemaName:       names[0],
		DataFormat:       "AVRO",
	})
	require.NoError(t, err)

	require.Equal(t, baselineGet+1, h.Fake.Count("GetSchemaByDefinition"),
		"re-encoding the oldest entry after cap-driven eviction must re-fetch from Glue")
}

// _Real companion. Validates the size-eviction contract against real Glue
// (account 111122223333) without depending on a Glue-side call counter (real
// Glue has none). Uses gsrcore.EncoderCacheHas — the read-side mirror of
// PrimeEncoderCache (test_seam.go) — to inspect the encoder's in-process LRU
// directly. Contract under test: with CacheSize=3, inserting a 4th distinct
// schema must evict the oldest in-memory entry (name[0]). Re-encoding name[0]
// then re-populates the cache. This complements the fake-gated
// TestLifecycle_CacheSizeEviction (which asserts the same contract via
// fakeglue's GetSchemaByDefinitionCount). Here we observe the LRU directly so
// the assertion is meaningful under GSR_GLUE=real where the fakeglue counter
// does not exist.
func TestLifecycle_CacheSizeEviction_Real(t *testing.T) {
	t.Parallel()
	scenarioGate(t, true, false)
	h := newGlueHandle(t)
	enc, err := gsrcore.NewGsrEncoderForTest(h.Client, gsrcore.GsrEncoderOptions{
		RegistryName:                  testRegistryName,
		Compatibility:                 "BACKWARD",
		SchemaAutoRegistrationEnabled: true,
		CacheSize:                     3,
	})
	require.NoError(t, err)

	names := make([]string, 4)
	for i := range names {
		names[i] = randomGlueName(t, fmt.Sprintf("lifecycle-17-real-%d", i))
		if h.Cleanup != nil {
			h.Cleanup.TrackSchema(testRegistryName, names[i])
		}
		_, err := enc.Encode([]byte("p"), names[i], &gsrcore.Schema{
			SchemaDefinition: avroSchemaLifecycle,
			SchemaName:       names[i],
			DataFormat:       "AVRO",
		})
		require.NoError(t, err)
	}

	// After 4 inserts at CacheSize=3, the oldest (names[0]) was evicted.
	require.False(t, gsrcore.EncoderCacheHas(enc, names[0], "AVRO"),
		"oldest entry must be evicted after Nth insert at CacheSize=3")
	require.True(t, gsrcore.EncoderCacheHas(enc, names[3], "AVRO"),
		"newest entry must be present after its insert")

	// Re-encoding the evicted name re-populates the cache (and evicts a
	// different entry — names[1] becomes the new oldest).
	_, err = enc.Encode([]byte("p"), names[0], &gsrcore.Schema{
		SchemaDefinition: avroSchemaLifecycle,
		SchemaName:       names[0],
		DataFormat:       "AVRO",
	})
	require.NoError(t, err)

	require.True(t, gsrcore.EncoderCacheHas(enc, names[0], "AVRO"),
		"re-encoded entry must be present in cache after re-insert")
}
