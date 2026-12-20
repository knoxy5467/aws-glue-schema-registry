package deserializer

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The decoder caches the Schema it returns. A caller that changes its copy must
// not change what the next decode sees.
func TestDeserializer_GetSchemaReturnsACopy(t *testing.T) {
	d, err := NewDeserializerWithDecoder(jsonConfig(), primedJSONDecoder(t))
	require.NoError(t, err)
	framed := framePayload(t, knownJSONVersionID, []byte(`{"name":"bob"}`))

	first, err := d.GetSchema(framed)
	require.NoError(t, err)
	first.SchemaDefinition = `{"type":"string"}`
	first.DataFormat = "AVRO"

	second, err := d.GetSchema(framed)
	require.NoError(t, err)
	require.Equal(t, jsonSchemaDefinition, second.SchemaDefinition)
	require.Equal(t, "JSON", second.DataFormat)

	got, err := d.Deserialize("topic", framed)
	require.NoError(t, err)
	require.JSONEq(t, `{"name":"bob"}`, got.(string))
}
