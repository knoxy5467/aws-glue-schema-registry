//go:build integration

package integration_tests

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/realglue"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/testpb"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/avro"
	gsrjson "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/json"
)

// serdeOpts describes a serializer or deserializer configuration. Zero
// values give the scenario defaults: region us-east-1, the test registry
// and auto-registration on. An empty Compression leaves the key out.
// Descriptor serves protobuf dynamic messages and POJOType protobuf POJO
// decoding. SpecificType selects Avro SPECIFIC_RECORD.
type serdeOpts struct {
	Format       common.DataFormat
	Compression  string
	NoAutoReg    bool
	Region       string
	Registry     string
	Descriptor   protoreflect.MessageDescriptor
	POJOType     proto.Message
	SpecificType reflect.Type
	ReaderSchema string
}

// serdeConfig builds the configuration that o describes.
func serdeConfig(o serdeOpts) *common.Configuration {
	gsr := map[string]string{
		"region":                        defaultAWSRegion,
		"registry.name":                 testRegistryName,
		"schemaAutoRegistrationEnabled": "true",
	}
	if o.Region != "" {
		gsr["region"] = o.Region
	}
	if o.Registry != "" {
		gsr["registry.name"] = o.Registry
	}
	if o.NoAutoReg {
		gsr["schemaAutoRegistrationEnabled"] = "false"
	}
	if o.Compression != "" {
		gsr["compression"] = o.Compression
	}
	configs := map[string]any{common.DataFormatTypeKey: o.Format, common.GSRConfigPathKey: gsr}
	if o.Descriptor != nil {
		configs[common.ProtobufMessageDescriptorKey] = o.Descriptor
	}
	if o.POJOType != nil {
		configs[common.ProtobufMessageTypeKey] = common.ProtobufMessageTypePOJO
		configs[common.ProtobufPOJOTypeKey] = o.POJOType
	}
	if o.SpecificType != nil {
		configs[common.AvroRecordTypeKey] = common.AvroRecordTypeSpecific
		configs[common.AvroSpecificTypeKey] = o.SpecificType
	}
	if o.ReaderSchema != "" {
		configs[common.AvroReaderSchemaKey] = o.ReaderSchema
	}
	return common.NewConfiguration(configs)
}

// newEncoder builds a core encoder over the handle's client with the
// scenario defaults. Each edit changes the options before the build.
func newEncoder(t testing.TB, h *glueHandle, edits ...func(*gsrcore.GsrEncoderOptions)) *gsrcore.GsrEncoder {
	t.Helper()
	opts := gsrcore.GsrEncoderOptions{
		RegistryName:                  testRegistryName,
		Compatibility:                 gsrcore.DefaultCompatibility,
		CompressionType:               gsrcore.DefaultCompressionType,
		SchemaAutoRegistrationEnabled: true,
	}
	for _, edit := range edits {
		edit(&opts)
	}
	enc, err := gsrcore.NewGsrEncoderForTest(h.Client, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = enc.Close() })
	return enc
}

// newDecoder builds a core decoder over the handle's client.
func newDecoder(t testing.TB, h *glueHandle) *gsrcore.GsrDecoder {
	t.Helper()
	dec, err := gsrcore.NewGsrDecoderForTest(h.Client, gsrcore.GsrDecoderOptions{RegistryName: testRegistryName})
	require.NoError(t, err)
	t.Cleanup(func() { _ = dec.Close() })
	return dec
}

// schemaOf returns a core schema.
func schemaOf(name, definition, format string) *gsrcore.Schema {
	return &gsrcore.Schema{SchemaName: name, SchemaDefinition: definition, DataFormat: format}
}

// assertFrame checks the header of a frame against literal bytes and
// returns the parsed frame. The body of a zlib frame comes back inflated.
func assertFrame(t testing.TB, frame []byte, wantCompression byte) wire.Frame {
	t.Helper()
	f := wire.Parse(t, frame)
	require.Equal(t, byte(0x03), f.Version, "version byte")
	require.Equal(t, wantCompression, f.Compression, "compression byte")
	_, err := uuid.Parse(f.VersionID)
	require.NoError(t, err, "schema version id")
	if f.Compression == wire.CompressionZlib {
		f.Body = wire.Unzlib(t, f.Body)
	}
	return f
}

// assertRecordEqual compares a deserialized value with the serialized one.
// The type of want picks the check:
//   - a protobuf message must equal got after a marshal round trip.
//   - a JSON wrapper must hold the same JSON text as got.
//   - an Avro record must hold the same data as got.
//   - any other value must be equal to got.
func assertRecordEqual(t testing.TB, want, got any) {
	t.Helper()
	switch w := want.(type) {
	case proto.Message:
		gotMsg, ok := got.(proto.Message)
		require.True(t, ok, "got %T, want a proto.Message", got)
		data, err := proto.Marshal(gotMsg)
		require.NoError(t, err)
		decoded := w.ProtoReflect().New().Interface()
		require.NoError(t, proto.Unmarshal(data, decoded))
		require.True(t, proto.Equal(w, decoded), "got %v, want %v", decoded, w)
	case *gsrjson.JsonDataWithSchema:
		text, ok := got.(string)
		require.True(t, ok, "got %T, want the JSON payload string", got)
		require.JSONEq(t, w.Payload(), text)
	case *avro.AvroRecord:
		wantJSON, err := json.Marshal(w.Data())
		require.NoError(t, err)
		gotJSON, err := json.Marshal(got)
		require.NoError(t, err)
		require.JSONEq(t, string(wantJSON), string(gotJSON))
	default:
		require.Equal(t, want, got)
	}
}

// runCaptured runs fn against a capturingT and returns it, so a test can
// read whether fn failed or skipped and what it logged.
func runCaptured(t *testing.T, fn func(testing.TB)) *capturingT {
	t.Helper()
	captured := newCapturingT(t)
	func() {
		defer recoverCapturingFatal(t)
		fn(captured)
	}()
	return captured
}

// TestHelpers_RoundTripThroughTheFake drives each format through the
// helpers and the fake, so a broken helper fails here first.
func TestHelpers_RoundTripThroughTheFake(t *testing.T) {
	scenarioGate(t, false, true)
	const avroSchema = `{"type":"record","name":"HelperUser","fields":[{"name":"id","type":"string"}]}`
	const jsonSchema = `{"type":"object","properties":{"id":{"type":"string"}},"required":["id"]}`
	protoDesc := (&testpb.TestMessage{}).ProtoReflect().Descriptor()
	tests := []struct {
		name   string
		opts   serdeOpts
		data   any
		wantCB byte
	}{
		{"AVRO/NONE", serdeOpts{Format: common.DataFormatAvro}, avro.NewAvroRecord(avroSchema, map[string]any{"id": "a"}), wire.CompressionNone},
		{"AVRO/ZLIB", serdeOpts{Format: common.DataFormatAvro, Compression: "ZLIB"}, avro.NewAvroRecord(avroSchema, map[string]any{"id": "a"}), wire.CompressionZlib},
		{"JSON/NONE", serdeOpts{Format: common.DataFormatJSON}, mustJSONRecord(jsonSchema, `{"id":"j"}`), wire.CompressionNone},
		{"PROTOBUF/ZLIB", serdeOpts{Format: common.DataFormatProtobuf, Compression: "ZLIB", Descriptor: protoDesc},
			&testpb.TestMessage{Id: "p", Name: "n", Age: 3}, wire.CompressionZlib},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newGlueHandle(t)
			cfg := serdeConfig(tc.opts)
			ser := newSerializerForHandle(t, h, cfg)
			defer func() { _ = ser.Close() }()
			des := newDeserializerForHandle(t, h, cfg)
			defer func() { _ = des.Close() }()

			frame, err := ser.Serialize("helpers-topic", tc.data)
			require.NoError(t, err)
			f := assertFrame(t, frame, tc.wantCB)
			require.NotEmpty(t, f.Body)
			require.Equal(t, 1, h.Fake.Count("CreateSchema"))

			got, err := des.Deserialize("helpers-topic", frame)
			require.NoError(t, err)
			assertRecordEqual(t, tc.data, got)
		})
	}
}

// TestHelpers_CoreEncoderAndDecoder covers newEncoder, newDecoder and
// schemaOf on raw bytes.
func TestHelpers_CoreEncoderAndDecoder(t *testing.T) {
	scenarioGate(t, false, true)
	h := newGlueHandle(t)
	enc := newEncoder(t, h, func(o *gsrcore.GsrEncoderOptions) { o.CompressionType = "ZLIB" })
	dec := newDecoder(t, h)
	schema := schemaOf("helpers-raw", `{"type":"object"}`, "JSON")

	frame, err := enc.Encode([]byte(`{"k":1}`), "helpers-raw", schema)
	require.NoError(t, err)
	f := assertFrame(t, frame, wire.CompressionZlib)
	require.Equal(t, []byte(`{"k":1}`), f.Body)
	stored, ok := h.Fake.VersionIDFor(testRegistryName, "helpers-raw", `{"type":"object"}`)
	require.True(t, ok)
	require.Equal(t, stored, f.VersionID)

	body, decoded, err := dec.DecodeWithSchema(frame)
	require.NoError(t, err)
	require.Equal(t, []byte(`{"k":1}`), body)
	require.Equal(t, "JSON", decoded.DataFormat)
}

// TestHelpers_RunCapturedAndTheFactorySeam checks runCaptured and that
// fake mode never calls the real-Glue factory.
func TestHelpers_RunCapturedAndTheFactorySeam(t *testing.T) {
	t.Setenv("GSR_GLUE", "fake")
	called := false
	captured := runCaptured(t, func(tb testing.TB) {
		h := newGlueHandleWith(tb, func(context.Context) (*realglue.Real, error) {
			called = true
			return nil, errors.New("stub factory")
		})
		require.Equal(t, glueModeFake, h.Mode)
	})
	require.False(t, captured.failed, captured.log)
	require.False(t, called, "fake mode must not call the real-Glue factory")

	captured = runCaptured(t, func(tb testing.TB) { tb.Fatalf("boom %d", 1) })
	require.True(t, captured.failed)
	require.Equal(t, "boom 1", captured.log)
}

// mustJSONRecord wraps a schema and a payload for the JSON serializer. It
// panics on a blank schema, which the fixtures never use.
func mustJSONRecord(schema, payload string) *gsrjson.JsonDataWithSchema {
	rec, err := gsrjson.NewJsonDataWithSchema(schema, payload)
	if err != nil {
		panic(err)
	}
	return rec
}
