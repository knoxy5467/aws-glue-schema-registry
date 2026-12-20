package gsrserde

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A second known UUID, used by tests that need to distinguish a Glue-returned
// UUID from the canonical testUUIDString.
const otherUUIDString = "00112233-4455-6677-8899-aabbccddeeff"

func TestCache_EdgeCases(t *testing.T) {
	cache, err := NewCache(100)
	require.NoError(t, err)

	cache.Set("key1", "value1")
	value, exists := cache.Get("key1")
	assert.True(t, exists)
	assert.Equal(t, "value1", value)

	cache.Set("key1", "new-value")
	value, exists = cache.Get("key1")
	assert.True(t, exists)
	assert.Equal(t, "new-value", value)

	_, exists = cache.Get("non-existent")
	assert.False(t, exists)

	cache.Close()
}
