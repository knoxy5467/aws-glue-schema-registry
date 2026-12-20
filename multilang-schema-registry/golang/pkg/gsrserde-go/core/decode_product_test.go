package gsrserde

import (
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
)

// decodeBody is the body every decode cell carries after the protobuf index.
var decodeBody = []byte{0x0a, 0x01, 'x'}

// decodeSchemaCase is one value of the schema and index axis. A JSON case
// has index -1, because JSON has no message index. wantName is the full
// message name. It is empty when the index is out of range.
type decodeSchemaCase struct {
	name     string
	format   types.DataFormat
	def      string
	index    int
	wantName string
}

// decodeSchemaCases holds the names in sorted order as literals.
var decodeSchemaCases = []decodeSchemaCase{
	{"JSON", types.DataFormatJson, opaqueDefinition, -1, ""},
	{"PROTOBUF/index=0", types.DataFormatProtobuf, decodeTestProtoSchema, 0, "demo.Alpha"},
	{"PROTOBUF/index=1", types.DataFormatProtobuf, decodeTestProtoSchema, 1, "demo.Alpha.Inner"},
	{"PROTOBUF/index=2", types.DataFormatProtobuf, decodeTestProtoSchema, 2, "demo.Zeta"},
	{"PROTOBUF/index=3-out-of-range", types.DataFormatProtobuf, decodeTestProtoSchema, 3, ""},
}

// decodeFrameFor builds the frame of a cell from literals with wire.Build.
func decodeFrameFor(t *testing.T, sc decodeSchemaCase, zlib bool) []byte {
	t.Helper()
	plain := decodeBody
	if sc.index >= 0 {
		plain = append([]byte{byte(sc.index)}, decodeBody...)
	}
	if zlib {
		return wire.Build(t, testUUIDString, wire.CompressionZlib, wire.Zlib(t, plain))
	}
	return wire.Build(t, testUUIDString, wire.CompressionNone, plain)
}

// TestDecodeProduct crosses schema and index, compression, entry point and
// cache state. The entry points are Decode and DecodeWithSchema.
// TestHeaderProduct and TestDecode_GetSchemaErrorReachesEveryEntry cover
// DecodeSchema. A cold cache makes one Glue call; a primed cache makes none.
// A repeat call of the same entry point never reaches Glue again.
func TestDecodeProduct(t *testing.T) {
	for _, sc := range decodeSchemaCases {
		for _, zlib := range []bool{false, true} {
			for _, entry := range []string{"Decode", "DecodeWithSchema"} {
				for _, primed := range []bool{false, true} {
					name := fmt.Sprintf("%s/zlib=%t/%s/primed=%t", sc.name, zlib, entry, primed)
					t.Run(name, func(t *testing.T) {
						runDecodeCell(t, sc, zlib, entry, primed)
					})
				}
			}
		}
	}
}

func runDecodeCell(t *testing.T, sc decodeSchemaCase, zlib bool, entry string, primed bool) {
	dec, glue := newServingDecoder(t, sc.format, sc.def)
	cached := &Schema{
		SchemaName:       "contract",
		SchemaDefinition: sc.def,
		DataFormat:       string(sc.format),
		SchemaVersionID:  testUUIDString,
	}
	wantCalls := 1
	if primed {
		PrimeSchemaCache(dec, testUUIDString, cached)
		wantCalls = 0
	}
	frame := decodeFrameFor(t, sc, zlib)
	outOfRange := sc.index >= 0 && sc.wantName == ""

	for call := 1; call <= 2; call++ {
		var got []byte
		var schema *Schema
		var err error
		switch entry {
		case "Decode":
			got, err = dec.Decode(frame)
		case "DecodeWithSchema":
			got, schema, err = dec.DecodeWithSchema(frame)
		}
		assert.Equal(t, wantCalls, glue.Count("GetSchemaVersion"), "Glue calls after call %d", call)

		if outOfRange {
			assert.Nil(t, got, "payload of an unknown index")
			assert.Nil(t, schema, "schema of an unknown index")
			require.Error(t, err, "an unknown index must fail")
			assert.ErrorIs(t, err, ErrGSR)
			assert.ErrorIs(t, err, ErrMessageTypeNotFound)
			assert.Contains(t, err.Error(), "No corresponding descriptor found for the index: 3")
			continue
		}
		require.NoError(t, err, "call %d", call)
		require.NotNil(t, got, "an empty body stays non-nil")
		assert.Equal(t, decodeBody, got, "payload")
		if entry == "Decode" {
			continue
		}
		require.NotNil(t, schema, "schema")
		assert.Equal(t, string(sc.format), schema.DataFormat, "data format")
		assert.Equal(t, testUUIDString, schema.SchemaVersionID, "version id")
		assert.Equal(t, sc.def, schema.SchemaDefinition, "definition")
		assert.Equal(t, "contract", schema.SchemaName, "schema name from the ARN")

		stored, err := dec.getSchemaByVersionID(testUUIDString)
		require.NoError(t, err, "cached schema")
		assert.Empty(t, stored.AdditionalInfo, "the cached schema is never changed")
		if sc.format == types.DataFormatProtobuf {
			assert.Equal(t, sc.wantName, schema.AdditionalInfo, "message name")
			assert.NotSame(t, stored, schema, "the protobuf schema is a copy")
		} else {
			assert.Empty(t, schema.AdditionalInfo, "no message name")
			assert.Same(t, stored, schema, "the cached schema as is")
		}
	}
}

// TestDecodeProduct_EmptyProtobufBody decodes a frame whose protobuf body is
// only the index byte, with and without zlib. The body stays non-nil, so it
// decodes to a default message.
func TestDecodeProduct_EmptyProtobufBody(t *testing.T) {
	for _, zlib := range []bool{false, true} {
		for _, entry := range []string{"Decode", "DecodeWithSchema"} {
			t.Run(fmt.Sprintf("zlib=%t/%s", zlib, entry), func(t *testing.T) {
				dec, glue := newServingDecoder(t, types.DataFormatProtobuf, decodeTestProtoSchema)
				frame := wire.Build(t, testUUIDString, wire.CompressionNone, []byte{0x00})
				if zlib {
					frame = wire.Build(t, testUUIDString, wire.CompressionZlib, wire.Zlib(t, []byte{0x00}))
				}
				var got []byte
				var schema *Schema
				var err error
				if entry == "Decode" {
					got, err = dec.Decode(frame)
				} else {
					got, schema, err = dec.DecodeWithSchema(frame)
					require.NotNil(t, schema, "schema")
					assert.Equal(t, "demo.Alpha", schema.AdditionalInfo, "message name")
				}
				require.NoError(t, err, "decode")
				assert.NotNil(t, got, "an empty body must stay non-nil")
				assert.Empty(t, got, "empty body")
				assert.Equal(t, 1, glue.Count("GetSchemaVersion"), "one Glue call")
			})
		}
	}
}
