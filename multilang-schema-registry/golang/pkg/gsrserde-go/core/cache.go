package gsrserde

import (
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/golang-lru/v2/simplelru"
	"golang.org/x/sync/singleflight"
)

// Cache stores the results of the two Glue lookups, schema text to version ID
// and version ID to schema, as Java's two Caffeine caches do.
type Cache interface {
	Get(key string) (interface{}, bool)
	Set(key string, value interface{})
	// Remove evicts a single entry by key. Returns true if the key was present
	// and removed, false if it was absent.
	Remove(key string) bool
	Close()
}

// CacheOptions configures a cache instance. The zero value is usable.
type CacheOptions struct {
	// TTLMillis is the entry lifetime. Zero or less selects DefaultCacheTTLMillis.
	TTLMillis int64
	// Size caps the entries and evicts the least recently used, as Caffeine
	// maximumSize does. Zero or less selects DefaultCacheSize.
	Size int
	// Disabled keeps nothing, so every lookup goes to Glue.
	Disabled bool
	// Clock is the time source. nil selects RealClock.
	Clock Clock
}

// noCache is the Cache for a cache size of zero, as maximumSize(0) in Java.
type noCache struct{}

func (noCache) Get(string) (interface{}, bool) { return nil, false }
func (noCache) Set(string, interface{})        {}
func (noCache) Remove(string) bool             { return false }
func (noCache) Close()                         {}

// cacheEntry pairs a stored value with its absolute expiry deadline. The
// deadline is computed once on Set (clock.Now() + ttl) and re-evaluated on
// every Get against the injected Clock.
type cacheEntry struct {
	value     interface{}
	expiresAt time.Time
}

// LRUCacheWrapper is the default Cache, an in-process simplelru with a size
// cap and a per-entry TTL measured by the injected Clock.
//
// One mutex guards the non-concurrent simplelru, held across Get's lookup,
// expiry check and removal, so a concurrent Set cannot slip in between.
type LRUCacheWrapper struct {
	mu    sync.Mutex
	lru   *simplelru.LRU[string, cacheEntry]
	ttl   time.Duration
	clock Clock
}

// NewCache returns a Cache with the given TTL in milliseconds and the default size.
func NewCache(ttlMillis int64) (Cache, error) {
	return NewCacheWithOptions(CacheOptions{TTLMillis: ttlMillis})
}

// NewCacheWithOptions is the configurable constructor.
// Zero / negative TTLMillis or Size are coerced to their defaults
// (DefaultCacheTTLMillis, DefaultCacheSize). A nil Clock defaults to
// RealClock.
func NewCacheWithOptions(opts CacheOptions) (Cache, error) {
	if opts.Disabled {
		return noCache{}, nil
	}
	ttlMillis := opts.TTLMillis
	if ttlMillis <= 0 {
		ttlMillis = DefaultCacheTTLMillis
	}
	ttl := time.Duration(ttlMillis) * time.Millisecond

	size := opts.Size
	if size <= 0 {
		size = DefaultCacheSize
	}

	clk := opts.Clock
	if clk == nil {
		clk = RealClock
	}

	lru, err := simplelru.NewLRU[string, cacheEntry](size, nil)
	if err != nil {
		return nil, err
	}

	return &LRUCacheWrapper{
		lru:   lru,
		ttl:   ttl,
		clock: clk,
	}, nil
}

// Get returns the cached value for key, or (nil, false) if absent or
// expired. Expired entries are evicted under the same mutex hold that
// observed the expiry, so there is no window where a concurrent Set of
// the same key could be racing the eviction.
func (c *LRUCacheWrapper) Get(key string) (interface{}, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.lru.Get(key)
	if !ok {
		return nil, false
	}
	// Use After (strict greater-than) for Java Caffeine parity: an entry expires
	// only once clock.Now() strictly exceeds expiresAt, not when it equals it.
	// !Before(x) evicts at Now==expiresAt (one tick early); After(x) does not.
	// time.Since uses monotonic clock arithmetic to avoid NTP/DST skew.
	if c.clock.Now().After(entry.expiresAt) {
		c.lru.Remove(key)
		return nil, false
	}
	return entry.value, true
}

// Set inserts or refreshes the entry for key. If the cache is at capacity
// the LRU-oldest entry is evicted by simplelru.Add. expiresAt is computed
// from the injected Clock, so tests can drive TTL eviction via
// FakeClock.Advance.
func (c *LRUCacheWrapper) Set(key string, value interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lru.Add(key, cacheEntry{
		value:     value,
		expiresAt: c.clock.Now().Add(c.ttl),
	})
}

// Remove evicts the entry for key. Returns true if the key existed and was
// removed, false if absent. Thread-safe.
func (c *LRUCacheWrapper) Remove(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lru.Remove(key)
}

// Close drops all entries. Mirrors the prior cache wrapper's Flush()
// semantics so callers that defer Close() on test caches stay
// behaviorally identical.
func (c *LRUCacheWrapper) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lru.Purge()
}

// staleAwareCache is an optional Cache capability. Get never returns an
// expired entry; lookup does.
type staleAwareCache interface {
	// lookup returns the entry for key and reports whether it is past its
	// deadline. The entry is kept either way.
	lookup(key string) (value interface{}, stale, ok bool)
}

// keyScanner is an optional Cache capability used by the test seams to find
// encoder entries by name and format.
type keyScanner interface {
	// keysWithPrefix lists keys that start with prefix, skipping expired
	// entries when liveOnly is set. Recency is untouched.
	keysWithPrefix(prefix string, liveOnly bool) []string
}

// lookup implements staleAwareCache.
func (c *LRUCacheWrapper) lookup(key string) (interface{}, bool, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.lru.Get(key)
	if !ok {
		return nil, false, false
	}
	return entry.value, c.clock.Now().After(entry.expiresAt), true
}

// keysWithPrefix implements keyScanner.
func (c *LRUCacheWrapper) keysWithPrefix(prefix string, liveOnly bool) []string {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.clock.Now()
	var out []string
	for _, key := range c.lru.Keys() {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		if liveOnly {
			entry, ok := c.lru.Peek(key)
			if !ok || now.After(entry.expiresAt) {
				continue
			}
		}
		out = append(out, key)
	}
	return out
}

// cacheLookup reads key from cache. A cache that cannot report staleness
// behaves like a strict-expiry cache: it never returns a stale entry.
func cacheLookup(cache Cache, key string) (value interface{}, stale, ok bool) {
	if c, isStaleAware := cache.(staleAwareCache); isStaleAware {
		return c.lookup(key)
	}
	value, ok = cache.Get(key)
	return value, false, ok
}

// loadOrFetch is the read-through path shared by the encoder and the decoder.
//
// A fresh entry is returned as is. A missing entry is filled by load.
// An expired entry stays in the cache. The first access after the deadline
// refreshes it with reload, like Guava refreshAfterWrite in the Java library.
// If that reload fails, the stale value is returned and the error is dropped.
// Concurrent callers for one key share a single load or reload. A successful
// result is stored, which restarts the time to live.
func loadOrFetch(cache Cache, group *singleflight.Group, key string, load, reload func() (interface{}, error)) (interface{}, error) {
	cached, stale, found := cacheLookup(cache, key)
	if found && !stale {
		return cached, nil
	}

	fetch := load
	if found {
		fetch = reload
	}

	result, err, _ := group.Do(key, func() (interface{}, error) {
		// A sibling may have filled the entry between the lookup above and
		// this call becoming the singleflight leader.
		if v, isStale, ok := cacheLookup(cache, key); ok && !isStale {
			return v, nil
		}
		v, err := fetch()
		if err != nil {
			return nil, err
		}
		cache.Set(key, v)
		return v, nil
	})
	if err != nil {
		if found {
			return cached, nil
		}
		return nil, err
	}
	return result, nil
}
