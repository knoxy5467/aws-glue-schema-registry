package gsrserde

import (
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
)

// expiryTTL is the time to live of every expiry cell. An entry is stale only
// when the clock is strictly past its deadline, as in Guava refreshAfterWrite.
const expiryTTL = time.Second

// reloadOutcomes are the answers Glue gives to the reload of a stale entry.
// Only new-value succeeds. Every other outcome keeps the old value.
var reloadOutcomes = []string{"new-value", "throttled", "not-found", "generic-error", "not-ready"}

// expiryFixture is one encoder or decoder over a fake clock. access reads the
// cached value through the read-through path. calls counts the Glue lookups
// and writeCalls counts the Glue registrations.
type expiryFixture struct {
	clk        *FakeClock
	access     func() (string, error)
	calls      func() int
	writeCalls func() int
}

// expiryKind builds a fixture whose first lookup answers old and whose later
// lookups answer the outcome. A nil cache keeps the default cache.
type expiryKind struct {
	name     string
	old, new string
	build    func(t *testing.T, outcome string, cache Cache) expiryFixture
}

var expiryKinds = []expiryKind{
	{"encoder", uuidN(1), uuidN(2), buildEncoderExpiry},
	{"decoder", "old-definition", "new-definition", buildDecoderExpiry},
}

func buildEncoderExpiry(t *testing.T, outcome string, cache Cache) expiryFixture {
	t.Helper()
	clk := newFakeClock()
	lookups := 0
	fake := &gluefake.Scripted{OnGetSchemaByDefinition: func(*glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error) {
		lookups++
		answer := map[string]*glue.GetSchemaByDefinitionOutput{
			"first":     {SchemaVersionId: aws.String(uuidN(1)), Status: types.SchemaVersionStatusAvailable},
			"new-value": {SchemaVersionId: aws.String(uuidN(2)), Status: types.SchemaVersionStatusAvailable},
			"not-ready": {SchemaVersionId: aws.String(uuidN(2)), Status: types.SchemaVersionStatusPending},
		}
		if lookups == 1 {
			return answer["first"], nil
		}
		return answer[outcome], reloadError(outcome, gluefake.SchemaNotFound)
	}}
	opts := buildTestOptions([]testOption{withClock(clk), withCacheTTL(expiryTTL.Milliseconds()), withAutoRegister()}).enc
	enc, err := NewGsrEncoderForTest(fake, opts)
	require.NoError(t, err, "encoder fixture")
	if cache != nil {
		enc.schemaCache = cache
	}
	return expiryFixture{
		clk:        clk,
		access:     func() (string, error) { return enc.getSchemaVersionIdByDefinition("def", "schema", "JSON", "") },
		calls:      func() int { return fake.Count("GetSchemaByDefinition") },
		writeCalls: func() int { return fake.Count("CreateSchema") + fake.Count("RegisterSchemaVersion") },
	}
}

func buildDecoderExpiry(t *testing.T, outcome string, cache Cache) expiryFixture {
	t.Helper()
	clk := newFakeClock()
	lookups := 0
	fake := &gluefake.Scripted{OnGetSchemaVersion: func(in *glue.GetSchemaVersionInput) (*glue.GetSchemaVersionOutput, error) {
		lookups++
		out := &glue.GetSchemaVersionOutput{
			SchemaVersionId:  in.SchemaVersionId,
			SchemaDefinition: aws.String("old-definition"),
			DataFormat:       types.DataFormatAvro,
			SchemaArn:        aws.String(gluefake.SchemaARN("test-registry", "orders")),
		}
		switch {
		case lookups == 1:
			return out, nil
		case outcome == "new-value":
			out.SchemaDefinition = aws.String("new-definition")
			return out, nil
		case outcome == "not-ready":
			out.SchemaDefinition = nil
			return out, nil
		}
		return nil, reloadError(outcome, gluefake.SchemaVersionNotFound)
	}}
	opts := buildTestOptions([]testOption{withClock(clk), withCacheTTL(expiryTTL.Milliseconds())}).dec
	dec, err := NewGsrDecoderForTest(fake, opts)
	require.NoError(t, err, "decoder fixture")
	if cache != nil {
		dec.schemaCache = cache
	}
	return expiryFixture{
		clk: clk,
		access: func() (string, error) {
			s, err := dec.getSchemaByVersionID(testUUIDString)
			if err != nil {
				return "", err
			}
			return s.SchemaDefinition, nil
		},
		calls:      func() int { return fake.Count("GetSchemaVersion") },
		writeCalls: func() int { return 0 },
	}
}

// reloadError is the error of a failing reload outcome, or nil.
func reloadError(outcome, notFoundMsg string) error {
	switch outcome {
	case "throttled":
		return gluefake.Throttled()
	case "not-found":
		return gluefake.EntityNotFound(notFoundMsg)
	case "generic-error":
		return errors.New("glue unavailable")
	}
	return nil
}

// TestExpiry_FreshEntryIsServedFromCache reads an entry at TTL-1ms and at
// exactly the TTL. Both reads come from the cache.
func TestExpiry_FreshEntryIsServedFromCache(t *testing.T) {
	for _, k := range expiryKinds {
		for _, after := range []time.Duration{expiryTTL - time.Millisecond, expiryTTL} {
			t.Run(k.name+"/after="+after.String(), func(t *testing.T) {
				f := k.build(t, "new-value", nil)
				first, err := f.access()
				require.NoError(t, err, "fill")
				require.Equal(t, k.old, first, "first value")

				f.clk.Advance(after)
				got, err := f.access()
				require.NoError(t, err, "fresh read")
				assert.Equal(t, k.old, got, "a fresh entry keeps its value")
				assert.Equal(t, 1, f.calls(), "a fresh entry makes no Glue call")
			})
		}
	}
}

// TestExpiry_StaleEntryIsReloaded reads an entry at TTL+1ms and at twice
// the TTL, with each reload outcome. The read makes exactly one more Glue
// call. A successful reload returns the new value and restarts the TTL. A
// failed reload returns the old value and no error, keeps the stale entry,
// and the next read calls Glue again. A reload never registers a schema.
func TestExpiry_StaleEntryIsReloaded(t *testing.T) {
	for _, k := range expiryKinds {
		for _, after := range []time.Duration{expiryTTL + time.Millisecond, 2 * expiryTTL} {
			for _, outcome := range reloadOutcomes {
				t.Run(k.name+"/after="+after.String()+"/reload="+outcome, func(t *testing.T) {
					f := k.build(t, outcome, nil)
					first, err := f.access()
					require.NoError(t, err, "fill")
					require.Equal(t, k.old, first, "first value")

					f.clk.Advance(after)
					got, err := f.access()
					require.NoError(t, err, "a failed reload must not fail the read")
					assert.Equal(t, 2, f.calls(), "a stale entry makes one Glue call")

					if outcome == "new-value" {
						assert.Equal(t, k.new, got, "the reload replaces the value")
						f.clk.Advance(expiryTTL - time.Millisecond)
						got, err = f.access()
						require.NoError(t, err, "read after the reload")
						assert.Equal(t, k.new, got, "the new value stays")
						assert.Equal(t, 2, f.calls(), "the reload restarted the TTL")
					} else {
						assert.Equal(t, k.old, got, "a failed reload serves the old value")
						got, err = f.access()
						require.NoError(t, err, "read after the failed reload")
						assert.Equal(t, k.old, got, "the stale entry is kept")
						assert.Equal(t, 3, f.calls(), "the next read tries the reload again")
					}
					assert.Zero(t, f.writeCalls(), "a reload never registers")
				})
			}
		}
	}
}

// TestExpiry_CacheOff runs each kind over a cache that keeps nothing. Every
// read reaches Glue.
func TestExpiry_CacheOff(t *testing.T) {
	for _, k := range expiryKinds {
		t.Run(k.name+"/cache=off", func(t *testing.T) {
			off, err := NewCacheWithOptions(CacheOptions{Disabled: true})
			require.NoError(t, err, "cache")
			f := k.build(t, "new-value", off)
			first, err := f.access()
			require.NoError(t, err, "first read")
			assert.Equal(t, k.old, first, "first value")
			second, err := f.access()
			require.NoError(t, err, "second read")
			assert.Equal(t, k.new, second, "the second read is a new lookup")
			assert.Equal(t, 2, f.calls(), "each read reaches Glue")
		})
	}
}

// TestExpiry_CacheGet checks the strict deadline on Cache.Get. An entry is
// present at TTL-1ms and at exactly the TTL, and gone after it.
func TestExpiry_CacheGet(t *testing.T) {
	for _, c := range []struct {
		after   time.Duration
		present bool
	}{
		{expiryTTL - time.Millisecond, true},
		{expiryTTL, true},
		{expiryTTL + time.Millisecond, false},
		{2 * expiryTTL, false},
	} {
		t.Run("cache/after="+c.after.String(), func(t *testing.T) {
			clk := newFakeClock()
			cache, err := NewCacheWithOptions(CacheOptions{TTLMillis: expiryTTL.Milliseconds(), Size: 10, Clock: clk})
			require.NoError(t, err, "cache")
			cache.Set("k", &Schema{SchemaName: "s"})
			v, ok := cache.Get("k")
			require.True(t, ok, "present right after Set")
			require.Equal(t, "s", v.(*Schema).SchemaName, "value right after Set")

			clk.Advance(c.after)
			_, ok = cache.Get("k")
			assert.Equal(t, c.present, ok, "present after %s", c.after)
		})
	}
}
