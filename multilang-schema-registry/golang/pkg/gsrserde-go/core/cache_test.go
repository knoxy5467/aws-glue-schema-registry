package gsrserde

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestCache_TTLEvictsAgainstWallClock checks that a nil Clock evicts on the
// wall clock. It sleeps 75ms past a 50ms TTL to absorb scheduler jitter.
func TestCache_TTLEvictsAgainstWallClock(t *testing.T) {
	// RealClock is the production path: Clock: nil causes NewCacheWithOptions to
	// default to RealClock (clock.go).
	cache, err := NewCacheWithOptions(CacheOptions{TTLMillis: 50})
	require.NoError(t, err)
	defer cache.Close()

	cache.Set("wc", &Schema{SchemaName: "wall-clock"})

	// Entry must be present immediately after Set.
	v, ok := cache.Get("wc")
	require.True(t, ok, "entry must exist immediately after Set on real-clock path")
	require.Equal(t, "wall-clock", v.(*Schema).SchemaName)

	// Sleep past TTL + slack to let the wall clock advance.
	time.Sleep(75 * time.Millisecond)

	_, ok = cache.Get("wc")
	require.False(t, ok, "entry must be evicted after TTL elapses on real-clock path")
}

func TestCacheInterface(t *testing.T) {
	cache, err := NewCache(60000)
	if err != nil {
		t.Fatalf("Failed to create cache: %v", err)
	}
	defer cache.Close()

	// Test non-existent key
	if _, exists := cache.Get("nonexistent"); exists {
		t.Error("Non-existent key should not exist")
	}

	// Test basic set/get
	schema := &Schema{SchemaName: "test"}
	cache.Set("key", schema)

	if value, exists := cache.Get("key"); !exists {
		t.Error("Value should exist immediately after set")
	} else if value.(*Schema).SchemaName != "test" {
		t.Error("Retrieved value doesn't match")
	}
}

// TestCache_SizeEvictsOldestEntry asserts that, with CacheSize=N and N+1
// distinct inserts (no intervening Gets), the LRU-oldest entry is evicted on
// the N+1 insert. The test deliberately does not call Get between inserts
// because simplelru promotes on Get, which would reshuffle the LRU order and
// make the eviction non-deterministic. Uses production RealClock — the
// size-cap scenario is orthogonal to the TTL seam (the size-cap test does not inject FakeClock).
func TestCache_SizeEvictsOldestEntry(t *testing.T) {
	cache, err := NewCacheWithOptions(CacheOptions{
		TTLMillis: 60_000,
		Size:      3,
	})
	require.NoError(t, err)
	defer cache.Close()

	cache.Set("k1", &Schema{SchemaName: "s1"})
	cache.Set("k2", &Schema{SchemaName: "s2"})
	cache.Set("k3", &Schema{SchemaName: "s3"})

	// All three present before the cap is exceeded.
	for _, k := range []string{"k1", "k2", "k3"} {
		_, ok := cache.Get(k)
		require.Truef(t, ok, "%s should be present before cap exceeded", k)
	}

	// Insert a fourth — k1 (oldest by insertion under no intervening Gets)
	// must be evicted by LRU.
	cache.Set("k4", &Schema{SchemaName: "s4"})

	_, ok := cache.Get("k1")
	require.False(t, ok, "oldest entry (k1) must be evicted when cap exceeded")
	for _, k := range []string{"k2", "k3", "k4"} {
		_, ok := cache.Get(k)
		require.Truef(t, ok, "%s should still be present after eviction of oldest", k)
	}
}

// TestCache_DefaultSizeMatchesJava asserts the default size of the cache that
// the no-size constructor NewCache(ttlMillis) creates. It matches the Java
// default of 200, the Caffeine `maximumSize` set by the `cacheSize` field of
// GlueSchemaRegistryConfiguration.
func TestCache_DefaultSizeMatchesJava(t *testing.T) {
	const javaDefault = 200 // must equal DefaultCacheSize in config.go
	const overshoot = 50    // insert this many beyond the cap
	const total = javaDefault + overshoot

	// NewCache uses DefaultCacheSize (=200) — the legacy path callers use.
	// Use a very long TTL so entries never expire by time during this test.
	cache, err := NewCache(int64(24 * 60 * 60 * 1000))
	require.NoError(t, err)
	defer cache.Close()

	keys := make([]string, total)
	for i := 0; i < total; i++ {
		keys[i] = fmt.Sprintf("key-%04d", i)
		cache.Set(keys[i], &Schema{SchemaName: keys[i]})
	}

	// LRU-oldest (first 50 inserted) must be evicted.
	for i := 0; i < overshoot; i++ {
		_, ok := cache.Get(keys[i])
		require.Falsef(t, ok, "key-%04d: LRU-oldest entry must be evicted when cap=%d exceeded",
			i, javaDefault)
	}

	// The 200 most-recently inserted entries must be retained.
	for i := overshoot; i < total; i++ {
		_, ok := cache.Get(keys[i])
		require.Truef(t, ok, "key-%04d: entry must be retained within cap=%d", i, javaDefault)
	}
}
