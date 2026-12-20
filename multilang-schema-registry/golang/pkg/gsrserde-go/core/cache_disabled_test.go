package gsrserde

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var cacheTestSchema = &Schema{
	SchemaName:       "orders",
	DataFormat:       "JSON",
	SchemaDefinition: `{"type":"object"}`,
}

func encodeThreeTimes(t *testing.T, configMap map[string]string) {
	t.Helper()
	enc, err := NewGsrEncoder(configMap)
	require.NoError(t, err)
	defer enc.Close()
	for i := 0; i < 3; i++ {
		_, err := enc.Encode([]byte(`{}`), "topic", cacheTestSchema)
		require.NoError(t, err)
	}
}

func decodeThreeTimes(t *testing.T, configMap map[string]string) {
	t.Helper()
	dec, err := NewGsrDecoder(configMap)
	require.NoError(t, err)
	defer dec.Close()
	frame, err := EncodeWireFormat(countingGlueVersionID, CompressionByteNone, []byte(`{}`))
	require.NoError(t, err)
	for i := 0; i < 3; i++ {
		_, err := dec.Decode(frame)
		require.NoError(t, err)
	}
}

func TestCacheSizeZero_EveryEncodeCallsGlue(t *testing.T) {
	useTestRegion(t)
	t.Run("cacheSize 0 looks the schema up on every encode", func(t *testing.T) {
		glue, endpoint := newCountingGlue(t)
		encodeThreeTimes(t, map[string]string{ConfigKeyEndpoint: endpoint, ConfigKeyCacheSize: "0"})
		assert.Equal(t, 3, glue.count("GetSchemaByDefinition"))
	})
	t.Run("the default keeps the schema cached", func(t *testing.T) {
		glue, endpoint := newCountingGlue(t)
		encodeThreeTimes(t, map[string]string{ConfigKeyEndpoint: endpoint})
		assert.Equal(t, 1, glue.count("GetSchemaByDefinition"))
	})
}

func TestCacheSizeZero_EveryDecodeCallsGlue(t *testing.T) {
	useTestRegion(t)
	t.Run("cacheSize 0 looks the schema up on every decode", func(t *testing.T) {
		glue, endpoint := newCountingGlue(t)
		decodeThreeTimes(t, map[string]string{ConfigKeyEndpoint: endpoint, ConfigKeyCacheSize: "0"})
		assert.Equal(t, 3, glue.count("GetSchemaVersion"))
	})
	t.Run("the default keeps the schema cached", func(t *testing.T) {
		glue, endpoint := newCountingGlue(t)
		decodeThreeTimes(t, map[string]string{ConfigKeyEndpoint: endpoint})
		assert.Equal(t, 1, glue.count("GetSchemaVersion"))
	})
}

func TestNewCacheWithOptions_Disabled(t *testing.T) {
	cache, err := NewCacheWithOptions(CacheOptions{Disabled: true, Size: 10, TTLMillis: 1000})
	require.NoError(t, err)
	cache.Set("k", "v")
	_, ok := cache.Get("k")
	assert.False(t, ok, "a disabled cache keeps nothing")
	assert.False(t, cache.Remove("k"))
	cache.Close()
}

// A size below zero and a time to live of zero or less select the defaults.
// Java rejects both when it builds its caches, so the defaults lose no mode.
func TestNewCacheWithOptions_NegativeSizeAndNonPositiveTTLUseDefaults(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts CacheOptions
	}{
		{"negative size", CacheOptions{Size: -1}},
		{"zero time to live", CacheOptions{TTLMillis: 0}},
		{"negative time to live", CacheOptions{TTLMillis: -5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := NewFakeClock(time.Unix(1_700_000_000, 0))
			tc.opts.Clock = clock
			cache, err := NewCacheWithOptions(tc.opts)
			require.NoError(t, err)
			defer cache.Close()

			for i := 0; i < DefaultCacheSize; i++ {
				cache.Set(fmt.Sprintf("k%d", i), i)
			}
			_, ok := cache.Get("k0")
			assert.True(t, ok, "the default size holds %d entries", DefaultCacheSize)

			clock.Advance(time.Duration(DefaultCacheTTLMillis-1) * time.Millisecond)
			_, ok = cache.Get("k0")
			assert.True(t, ok, "the entry lives for the default time to live")
			clock.Advance(2 * time.Millisecond)
			_, ok = cache.Get("k0")
			assert.False(t, ok, "the entry expires after the default time to live")
		})
	}
}

// Java throws when it builds the cache with a negative size. It throws for a
// time to live of zero or less too. The configuration is rejected before any
// client exists.
// The cache that is built by hand keeps its fallback to the defaults, which
// TestNewCacheWithOptions_NegativeSizeAndNonPositiveTTLUseDefaults covers.
func TestConfig_NegativeCacheSizeAndNonPositiveTTLAreRejected(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   map[string]string
		want error
	}{
		{"cacheSize=-1", map[string]string{ConfigKeyCacheSize: "-1"}, ErrInvalidCacheSize},
		{"timeToLiveMillis=0", map[string]string{ConfigKeyCacheTTLMillis: "0"}, ErrInvalidCacheTTL},
		{"timeToLiveMillis=-1", map[string]string{ConfigKeyCacheTTLMillis: "-1"}, ErrInvalidCacheTTL},
	} {
		t.Run(tc.name, func(t *testing.T) {
			useTestRegion(t)
			glue, endpoint := newCountingGlue(t)
			tc.in[ConfigKeyEndpoint] = endpoint
			for name, build := range map[string]func() error{
				"encoder": func() error { _, err := NewGsrEncoder(tc.in); return err },
				"decoder": func() error { _, err := NewGsrDecoder(tc.in); return err },
			} {
				err := build()
				assert.ErrorIs(t, err, tc.want, name)
				assert.ErrorIs(t, err, ErrGSR, name)
			}
			assert.Zero(t, glue.count("GetSchemaByDefinition")+glue.count("GetSchemaVersion"))
		})
	}
}
