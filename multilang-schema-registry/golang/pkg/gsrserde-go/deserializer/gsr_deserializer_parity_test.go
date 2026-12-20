package deserializer

import (
	"bytes"
	"compress/zlib"
	"testing"

	hambaavro "github.com/hamba/avro/v2"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

const (
	userWriterSchema = `{"type":"record","name":"User","fields":[
		{"name":"id","type":"int"},{"name":"name","type":"string"},{"name":"legacy","type":"string"}]}`
	userReaderSchema = `{"type":"record","name":"User","fields":[
		{"name":"id","type":"int"},{"name":"name","type":"string"}]}`
	knownAvroVersionID = "44444444-4444-4444-4444-444444444444"
)

func avroUserFrame(t *testing.T) []byte {
	t.Helper()
	schema, err := hambaavro.Parse(userWriterSchema)
	require.NoError(t, err)
	body, err := hambaavro.Marshal(schema, map[string]any{"id": 7, "name": "Ada", "legacy": "old"})
	require.NoError(t, err)
	return framePayload(t, knownAvroVersionID, body)
}

func primedAvroDecoder(t *testing.T) *gsrcore.GsrDecoder {
	t.Helper()
	return newCoreDecoder(t, &fakeGlueClient{}, map[string]*gsrcore.Schema{
		knownAvroVersionID: {
			SchemaName:       "users",
			SchemaDefinition: userWriterSchema,
			DataFormat:       "AVRO",
			SchemaVersionID:  knownAvroVersionID,
		},
	})
}

const (
	knownProtoVersionID = "55555555-5555-5555-5555-555555555555"
	greetingProto       = "syntax = \"proto3\";\npackage demo;\nmessage Greeting { string text = 1; }\n"
)

// dispatchDecoder primes one schema of each registry data format.
func dispatchDecoder(t *testing.T) *gsrcore.GsrDecoder {
	t.Helper()
	dec := primedAvroDecoder(t)
	gsrcore.PrimeSchemaCache(dec, knownJSONVersionID, &gsrcore.Schema{
		SchemaName: "events", SchemaDefinition: jsonSchemaDefinition, DataFormat: "JSON", SchemaVersionID: knownJSONVersionID,
	})
	gsrcore.PrimeSchemaCache(dec, knownProtoVersionID, &gsrcore.Schema{
		SchemaName: "greetings", SchemaDefinition: greetingProto, DataFormat: "PROTOBUF", SchemaVersionID: knownProtoVersionID,
	})
	return dec
}

// Java picks the deserializer from the registry data format of each message.
// One deserializer built without a data format must therefore decode all three.
func TestDeserialize_DispatchesOnRegistryDataFormat(t *testing.T) {
	d, err := NewDeserializerWithDecoder(common.NewConfiguration(nil), dispatchDecoder(t))
	require.NoError(t, err)

	got, err := d.Deserialize("t", avroUserFrame(t))
	require.NoError(t, err)
	require.Equal(t, "Ada", got.(map[string]any)["name"])

	got, err = d.Deserialize("t", framePayload(t, knownJSONVersionID, []byte(`{"name":"bob"}`)))
	require.NoError(t, err)
	require.JSONEq(t, `{"name":"bob"}`, got.(string))

	// The message index 0 comes first, then field 1 holding "hi".
	got, err = d.Deserialize("t", framePayload(t, knownProtoVersionID, []byte{0x00, 0x0a, 0x02, 'h', 'i'}))
	require.NoError(t, err)
	msg, ok := got.(*dynamicpb.Message)
	require.True(t, ok, "got %T", got)
	require.Equal(t, "demo.Greeting", string(msg.Descriptor().FullName()))
	require.Equal(t, "hi", msg.Get(msg.Descriptor().Fields().ByName("text")).String())
}

// zlibFrame builds a GSR frame whose payload inflates to body.
func zlibFrame(t *testing.T, versionID string, body []byte) []byte {
	t.Helper()
	var packed bytes.Buffer
	zw := zlib.NewWriter(&packed)
	_, err := zw.Write(body)
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	frame := framePayload(t, versionID, packed.Bytes())
	frame[1] = wire.CompressionZlib
	return frame
}

// Grid bodies, written out by hand. The Avro body is a userWriterSchema
// record with id 7, name "Ada" and legacy "old". Zigzag 7 is 0x0e. Each
// string starts with its zigzag length 3, which is 0x06. The protobuf body
// is the message index 0, then field 1 holding "hi".
var (
	gridAvroBody     = []byte{0x0e, 0x06, 'A', 'd', 'a', 0x06, 'o', 'l', 'd'}
	gridJSONBody     = []byte(`{"name":"bob"}`)
	gridProtobufBody = []byte{0x00, 0x0a, 0x02, 'h', 'i'}
)

// dispatchCell is one grid cell. registry is the registry data format of
// the frame. With reader set, the GsrConfig map holds userReaderSchema.
type dispatchCell struct {
	registry   string
	configured common.DataFormat
	zlib       bool
	reader     bool
}

func (c dispatchCell) name() string {
	configured, compression, reader := "unset", "NONE", "absent"
	if c.configured != common.DataFormatUnknown {
		configured = c.configured.String()
	}
	if c.zlib {
		compression = "ZLIB"
	}
	if c.reader {
		reader = "set"
	}
	return "registry=" + c.registry + "/configured=" + configured + "/compression=" + compression + "/reader=" + reader
}

// TestDeserialize_DispatchGrid decodes frames of each registry data format
// under each configured format and compression. Only the Avro deserializer
// reads the reader schema, so Avro frames also cross the reader axis. Two
// focused cells check that a reader schema leaves JSON and protobuf frames
// alone. Oracle: each frame decodes by its registry format, and neither the
// configured format nor the compression changes the result. YAML frames fail
// with ErrUnsupportedDataFormat.
func TestDeserialize_DispatchGrid(t *testing.T) {
	var cells []dispatchCell
	for _, configured := range []common.DataFormat{common.DataFormatUnknown, common.DataFormatAvro, common.DataFormatJSON, common.DataFormatProtobuf} {
		for _, zlib := range []bool{false, true} {
			cells = append(cells,
				dispatchCell{"AVRO", configured, zlib, false},
				dispatchCell{"AVRO", configured, zlib, true},
				dispatchCell{"JSON", configured, zlib, false},
				dispatchCell{"PROTOBUF", configured, zlib, false})
		}
		cells = append(cells, dispatchCell{"YAML", configured, false, false})
	}
	cells = append(cells,
		dispatchCell{"JSON", common.DataFormatAvro, false, true},
		dispatchCell{"PROTOBUF", common.DataFormatAvro, false, true})
	for _, c := range cells {
		t.Run(c.name(), func(t *testing.T) { runDispatchCell(t, c) })
	}
}

// runDispatchCell builds a fresh Glue fake, decoder and deserializer for one
// cell. The cache holds the schema of the frame, and the fake answers no
// call, so the cell fails if the deserializer asks Glue.
func runDispatchCell(t *testing.T, c dispatchCell) {
	versionID, definition, body := knownAvroVersionID, userWriterSchema, gridAvroBody
	switch c.registry {
	case "JSON":
		versionID, definition, body = knownJSONVersionID, jsonSchemaDefinition, gridJSONBody
	case "PROTOBUF":
		versionID, definition, body = knownProtoVersionID, greetingProto, gridProtobufBody
	case "YAML":
		definition, body = "x", []byte("x")
	}
	fake := &gluefake.Scripted{}
	dec := newCoreDecoder(t, fake, map[string]*gsrcore.Schema{
		versionID: {SchemaName: "events", SchemaDefinition: definition, DataFormat: c.registry, SchemaVersionID: versionID},
	})
	extra := map[string]any{}
	if c.reader {
		extra[common.GSRConfigPathKey] = map[string]string{common.AvroReaderSchemaKey: userReaderSchema}
	}
	cfg := testkit.Config(c.configured, extra)
	require.NoError(t, cfg.Validate())
	d, err := NewDeserializerWithDecoder(cfg, dec)
	require.NoError(t, err)
	compression := wire.CompressionNone
	if c.zlib {
		compression, body = wire.CompressionZlib, wire.Zlib(t, body)
	}

	got, err := d.Deserialize("topic", wire.Build(t, versionID, compression, body))
	require.Zero(t, fake.Count("GetSchemaVersion"), "GetSchemaVersion calls")
	switch c.registry {
	case "AVRO":
		require.NoError(t, err)
		record, ok := got.(map[string]any)
		require.True(t, ok, "got %T", got)
		require.Equal(t, 7, record["id"])
		require.Equal(t, "Ada", record["name"])
		if c.reader {
			require.NotContains(t, record, "legacy", "the reader schema has no legacy field")
		} else {
			require.Equal(t, "old", record["legacy"])
		}
	case "JSON":
		require.NoError(t, err)
		require.Equal(t, string(gridJSONBody), got)
	case "PROTOBUF":
		require.NoError(t, err)
		msg, ok := got.(*dynamicpb.Message)
		require.True(t, ok, "got %T", got)
		require.Equal(t, "demo.Greeting", string(msg.Descriptor().FullName()))
		require.Equal(t, "hi", msg.Get(msg.Descriptor().Fields().ByName("text")).String())
	case "YAML":
		require.ErrorIs(t, err, ErrUnsupportedDataFormat)
		require.Nil(t, got)
	}
}
