package gsrserde

import (
	"fmt"
	"time"
)

// GsrEncoderOptions is the subset of Configuration that GsrEncoder reads at
// encode time. It exists so test code can pin the fields it cares about
// without round-tripping through LoadConfigFromMap.
type GsrEncoderOptions struct {
	RegistryName  string
	Compatibility string
	Description   string
	Tags          map[string]string
	// Metadata is the metadata.<key> map put after CreateSchema or
	// RegisterSchemaVersion. The transport entry is always put.
	Metadata        map[string]string
	CompressionType string
	// CacheTTLMillis is the time-to-live for the schema cache. Zero means
	// "use the default" (matching LoadConfigFromMap behaviour).
	CacheTTLMillis int64
	// CacheSize caps the schema cache. Zero selects DefaultCacheSize.
	CacheSize int
	// SchemaAutoRegistrationEnabled is the Java setting of the same name.
	SchemaAutoRegistrationEnabled bool
	// Clock drives TTL eviction. nil selects RealClock, and tests pass a *FakeClock.
	Clock Clock
	// SleepFn replaces time.Sleep in the PENDING poll loop; nil means time.Sleep.
	SleepFn func(time.Duration)
}

// NewGsrEncoderForTest builds a *GsrEncoder on an injected GlueClient without
// LoadConfigFromMap. Tests in other packages use it to set a Clock and a sleep
// function, which no configuration key carries. Production code calls
// NewGsrEncoder.
func NewGsrEncoderForTest(client GlueClient, opts GsrEncoderOptions) (*GsrEncoder, error) {
	if client == nil {
		return nil, fmt.Errorf("test seam: client must not be nil")
	}
	ttl := opts.CacheTTLMillis
	if ttl == 0 {
		ttl = DefaultCacheTTLMillis
	}
	cache, err := NewCacheWithOptions(CacheOptions{
		TTLMillis: ttl,
		Size:      opts.CacheSize,
		Clock:     opts.Clock,
	})
	if err != nil {
		return nil, fmt.Errorf("test seam: cache: %w", err)
	}
	enc := &GsrEncoder{
		registryName:                  opts.RegistryName,
		compatibility:                 opts.Compatibility,
		tags:                          opts.Tags,
		metadata:                      opts.Metadata,
		schemaCache:                   cache,
		description:                   opts.Description,
		schemaAutoRegistrationEnabled: opts.SchemaAutoRegistrationEnabled,
		compressionType:               opts.CompressionType,
		sleepFn:                       opts.SleepFn,
	}
	if enc.sleepFn == nil {
		enc.sleepFn = time.Sleep
	}
	enc.client = newClosableClient(client, &enc.closed)
	return enc, nil
}

// GsrDecoderOptions is the subset of Configuration that GsrDecoder reads.
type GsrDecoderOptions struct {
	RegistryName   string
	CacheTTLMillis int64
	// CacheSize mirrors GsrEncoderOptions.CacheSize — see that field's comment.
	CacheSize int
	// Clock mirrors GsrEncoderOptions.Clock — see that field's comment.
	Clock Clock
}

// NewGsrDecoderForTest builds a *GsrDecoder wired with an injected
// GlueClient. Mirrors NewGsrEncoderForTest.
func NewGsrDecoderForTest(client GlueClient, opts GsrDecoderOptions) (*GsrDecoder, error) {
	if client == nil {
		return nil, fmt.Errorf("test seam: client must not be nil")
	}
	ttl := opts.CacheTTLMillis
	if ttl == 0 {
		ttl = DefaultCacheTTLMillis
	}
	cache, err := NewCacheWithOptions(CacheOptions{
		TTLMillis: ttl,
		Size:      opts.CacheSize,
		Clock:     opts.Clock,
	})
	if err != nil {
		return nil, fmt.Errorf("test seam: cache: %w", err)
	}
	dec := &GsrDecoder{
		registryName: opts.RegistryName,
		schemaCache:  cache,
	}
	dec.client = newClosableClient(client, &dec.closed)
	return dec, nil
}

// PrimeSchemaCache seeds the decoder cache, so a test decodes without a
// GetSchemaVersion call.
func PrimeSchemaCache(d *GsrDecoder, schemaVersionID string, schema *Schema) {
	d.schemaCache.Set(schemaVersionID, schema)
}

// PrimeEncoderCache stores schema under its SchemaDefinition, so Encode finds it
// only for that definition.
func PrimeEncoderCache(e *GsrEncoder, schemaName, dataFormat string, schema *Schema) {
	e.schemaCache.Set(encoderCacheKey(schemaName, dataFormat, schema.SchemaDefinition), schema)
}

// EncoderCacheHas is the read-side mirror of PrimeEncoderCache. It returns
// true when the encoder's cache holds a live entry for (schemaName,
// dataFormat) under any definition. Integration tests use it to observe LRU
// eviction without a Glue-side call counter.
func EncoderCacheHas(e *GsrEncoder, schemaName, dataFormat string) bool {
	scanner, ok := e.schemaCache.(keyScanner)
	if !ok {
		return false
	}
	return len(scanner.keysWithPrefix(encoderCacheKeyPrefix(schemaName, dataFormat), true)) > 0
}

// DecoderCacheHas is the read-side mirror of PrimeSchemaCache. Returns true
// iff the decoder's schemaCache currently holds an entry under the given
// schemaVersionID key. Used by tests that need to observe LRU eviction on the
// decoder without depending on a Glue-side call counter.
func DecoderCacheHas(d *GsrDecoder, schemaVersionID string) bool {
	_, ok := d.schemaCache.Get(schemaVersionID)
	return ok
}

// EvictEncoderCache removes every entry for (schemaName, dataFormat) from the
// encoder's cache, whatever its definition. It returns true when at least one
// entry was evicted. The demo binary uses it to show cache miss, hit, eviction
// and re-fetch against real Glue.
func EvictEncoderCache(e *GsrEncoder, schemaName, dataFormat string) bool {
	scanner, ok := e.schemaCache.(keyScanner)
	if !ok {
		return false
	}
	evicted := false
	for _, key := range scanner.keysWithPrefix(encoderCacheKeyPrefix(schemaName, dataFormat), false) {
		if e.schemaCache.Remove(key) {
			evicted = true
		}
	}
	return evicted
}
