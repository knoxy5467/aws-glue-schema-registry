package gsrserde

import (
	"container/list"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
)

// lruModel is the reference least recently used cache of the size cells.
// A read promotes its key. A miss loads the key and inserts it.
// Capacity 0 keeps nothing.
type lruModel struct {
	capacity int
	order    *list.List
	where    map[int]*list.Element
}

func newLRUModel(capacity int) *lruModel {
	return &lruModel{capacity: capacity, order: list.New(), where: map[int]*list.Element{}}
}

func (m *lruModel) insert(k int) {
	if e, ok := m.where[k]; ok {
		m.order.MoveToFront(e)
		return
	}
	if m.capacity == 0 {
		return
	}
	m.where[k] = m.order.PushFront(k)
	if m.order.Len() > m.capacity {
		oldest := m.order.Back()
		m.order.Remove(oldest)
		delete(m.where, oldest.Value.(int))
	}
}

// read reports whether k was present. A miss inserts k, as a read-through
// cache does.
func (m *lruModel) read(k int) bool {
	if e, ok := m.where[k]; ok {
		m.order.MoveToFront(e)
		return true
	}
	m.insert(k)
	return false
}

// sizeKind adapts the encoder or the decoder to the size cells. prime stores
// entry i, read reads it through the read-through path, and has reports
// whether it is cached.
type sizeKind struct {
	name  string
	build func(t *testing.T, config map[string]string) (prime, read func(i int), has func(i int) bool, calls func() int)
}

func cacheSizeName(i int) string { return fmt.Sprintf("schema-%d", i) }
func cacheSizeDef(i int) string  { return fmt.Sprintf(`{"title":"def-%d"}`, i) }

var sizeKinds = []sizeKind{{"encoder", buildEncoderSize}, {"decoder", buildDecoderSize}}

func buildEncoderSize(t *testing.T, config map[string]string) (prime, read func(int), has func(int) bool, calls func() int) {
	fake := &gluefake.Scripted{OnGetSchemaByDefinition: gluefake.ServesVersion(uuidN(999))}
	enc, err := NewGsrEncoder(config, WithGlueClient(fake))
	require.NoError(t, err, "encoder fixture")
	t.Cleanup(func() { _ = enc.Close() })
	prime = func(i int) {
		PrimeEncoderCache(enc, cacheSizeName(i), "JSON", &Schema{
			SchemaName: cacheSizeName(i), DataFormat: "JSON", SchemaDefinition: cacheSizeDef(i), SchemaVersionID: uuidN(i),
		})
	}
	read = func(i int) {
		_, err := enc.getSchemaVersionIdByDefinition(cacheSizeDef(i), cacheSizeName(i), "JSON", "")
		require.NoError(t, err, "read entry %d", i)
	}
	has = func(i int) bool { return EncoderCacheHas(enc, cacheSizeName(i), "JSON") }
	return prime, read, has, func() int { return fake.Count("GetSchemaByDefinition") }
}

func buildDecoderSize(t *testing.T, config map[string]string) (prime, read func(int), has func(int) bool, calls func() int) {
	fake := &gluefake.Scripted{OnGetSchemaVersion: gluefake.ServesSchema(types.DataFormatJson, opaqueDefinition)}
	dec, err := NewGsrDecoder(config, WithGlueClient(fake))
	require.NoError(t, err, "decoder fixture")
	t.Cleanup(func() { _ = dec.Close() })
	prime = func(i int) {
		PrimeSchemaCache(dec, uuidN(i), &Schema{SchemaVersionID: uuidN(i), SchemaName: cacheSizeName(i), DataFormat: "JSON"})
	}
	read = func(i int) {
		_, err := dec.getSchemaByVersionID(uuidN(i))
		require.NoError(t, err, "read entry %d", i)
	}
	has = func(i int) bool { return DecoderCacheHas(dec, uuidN(i)) }
	return prime, read, has, func() int { return fake.Count("GetSchemaVersion") }
}

// TestCacheSize_LRUOrder crosses the cacheSize key with an access pattern on
// both kinds. Absent selects the default of 200, and "0" keeps nothing. A
// negative size is rejected when the configuration loads, which the
// configuration tests check. Each cell inserts one entry more than the capacity. The
// read-oldest pattern reads entry 1 before the last insert, so the next
// oldest entry is evicted instead. The model gives the expected set. The
// decoder presence check promotes, as the model does.
func TestCacheSize_LRUOrder(t *testing.T) {
	sizes := []struct {
		name     string
		value    string
		capacity int
	}{
		{"absent", "", 200},
		{"1", "1", 1},
		{"5", "5", 5},
		{"0", "0", 0},
	}
	for _, k := range sizeKinds {
		for _, size := range sizes {
			for _, readOldest := range []bool{false, true} {
				name := fmt.Sprintf("%s/cacheSize=%s/read-oldest=%t", k.name, size.name, readOldest)
				t.Run(name, func(t *testing.T) {
					useTestRegion(t)
					config := map[string]string{ConfigKeyRegistryName: "test-registry"}
					if size.value != "" {
						config[ConfigKeyCacheSize] = size.value
					}
					prime, read, has, calls := k.build(t, config)
					model := newLRUModel(size.capacity)

					last := size.capacity + 1
					for i := 1; i < last; i++ {
						prime(i)
						model.insert(i)
					}
					wantCalls := 0
					if readOldest {
						read(1)
						if !model.read(1) {
							wantCalls = 1
						}
					}
					prime(last)
					model.insert(last)
					assert.Equal(t, wantCalls, calls(), "Glue calls of the read")

					cached := 0
					for i := 1; i <= last; i++ {
						_, want := model.where[i]
						got := has(i)
						if got {
							cached++
						}
						if want {
							assert.True(t, got, "entry %d must be kept", i)
							model.read(i)
						} else {
							assert.False(t, got, "entry %d must be evicted", i)
						}
					}
					assert.Equal(t, min(size.capacity, last), cached, "cached entries")
				})
			}
		}
	}
}
