package gsrserde

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeserializer_GetSchemaByVersionID_Cached(t *testing.T) {
	cache, _ := NewCache(300000)
	deserializer := &GsrDecoder{schemaCache: cache}

	expectedSchema := &Schema{
		SchemaName:       "test",
		SchemaDefinition: "def",
		DataFormat:       "JSON",
		SchemaVersionID:  testUUIDString,
	}
	cache.Set(testUUIDString, expectedSchema)

	schema, err := deserializer.getSchemaByVersionID(testUUIDString)

	require.NoError(t, err)
	assert.Equal(t, expectedSchema, schema)
}

func TestDeserializer_ExtractSchemaNameFromArn(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"arn:aws:glue:us-east-1:123456789:schema/registry/schema-name", "schema-name"},
		{"arn:aws:glue:us-west-2:987654321:schema/my-registry/my-schema", "my-schema"},
		{"invalid-arn", ""},
		{"arn:aws:glue:us-east-1:123456789:schema/registry", ""},
	}

	for _, test := range tests {
		result := extractSchemaNameFromArn(test.input)
		assert.Equal(t, test.expected, result)
	}
}

// createValidGSRData builds a valid 18-byte-prefixed wire-format payload for
// tests. uuid must be a parseable UUID string; payload is appended verbatim
// (no compression). Helper kept package-level so multiple tests can share it.
func createValidGSRData(t *testing.T, schemaVersionID string, payload []byte) []byte {
	t.Helper()
	out, err := EncodeWireFormat(schemaVersionID, CompressionByteNone, payload)
	require.NoError(t, err)
	return out
}
