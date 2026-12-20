package protobuf

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/testhelpers"
)

const (
	nameA    = "google.protobuf.StringValue"
	nameB    = "google.protobuf.Int32Value"
	nameGone = "nowhere.Message"
	secret   = "customer-secret"
)

var (
	descA = (&wrapperspb.StringValue{}).ProtoReflect().Descriptor()
	descB = (&wrapperspb.Int32Value{}).ProtoReflect().Descriptor()
	// bodyA is a StringValue written by hand.
	bodyA = wString(1, secret)
)

const (
	protoHead = "syntax = \"proto3\";\npackage google.protobuf;\n"
	defA      = "message StringValue { string value = 1; }\n"
	defB      = "message Int32Value { int32 value = 1; }\n"
)

// schemaTexts maps a row value to schema text. The "unparseable" text has
// no valid syntax.
var schemaTexts = map[string]string{
	"AB":          protoHead + defA + defB,
	"onlyB":       protoHead + defB,
	"unparseable": "this is not a proto file {",
}

// wVarint writes a varint field. The other w helpers write the other wire types.
func wVarint(num protowire.Number, v uint64) []byte {
	return protowire.AppendVarint(protowire.AppendTag(nil, num, protowire.VarintType), v)
}

func wBytes(num protowire.Number, b []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(nil, num, protowire.BytesType), b)
}

func wString(num protowire.Number, s string) []byte { return wBytes(num, []byte(s)) }

func wDouble(num protowire.Number, f float64) []byte {
	return protowire.AppendFixed64(protowire.AppendTag(nil, num, protowire.Fixed64Type), math.Float64bits(f))
}

func cat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

// newDeserializer builds a protobuf deserializer from the extra keys.
func newDeserializer(t *testing.T, extra map[string]any) *ProtobufDeserializer {
	t.Helper()
	d, err := NewProtobufDeserializer(testkit.Config(common.DataFormatProtobuf, extra))
	require.NoError(t, err)
	require.NotNil(t, d)
	return d
}

// decode calls Deserialize and fails the row on a panic.
func decode(t *testing.T, d *ProtobufDeserializer, body []byte, schema *gsrcore.Schema) (got any, err error) {
	t.Helper()
	assert.NotPanics(t, func() { got, err = d.Deserialize(body, schema) })
	return got, err
}

// outcome is what an oracle expects from one Deserialize call. A success
// names the Go type and the message. A failure lists the error chain.
type outcome struct {
	is, isNot []error
	texts     []string
	goType    string
	name      protoreflect.FullName
}

// check compares one call with the outcome. An error must not print the
// payload.
func (o outcome) check(t *testing.T, got any, err error) {
	t.Helper()
	if o.goType != "" {
		require.NoError(t, err)
		m, ok := got.(proto.Message)
		require.True(t, ok, "got %T", got)
		assert.Equal(t, o.goType, fmt.Sprintf("%T", got))
		assert.Equal(t, o.name, m.ProtoReflect().Descriptor().FullName())
		return
	}
	assert.Nil(t, got, "a failed call returns no message")
	require.Error(t, err)
	for _, target := range o.is {
		assert.ErrorIs(t, err, target)
	}
	for _, target := range o.isNot {
		assert.NotErrorIs(t, err, target)
	}
	for _, text := range o.texts {
		assert.Contains(t, err.Error(), text)
	}
	assert.NotContains(t, err.Error(), secret, "the error must not print the payload")
}

// fault is the outcome of an error that matches sentinel and ErrGSR.
func fault(sentinel error, texts ...string) outcome {
	return outcome{is: []error{sentinel, gsrcore.ErrGSR}, texts: texts}
}

// populated counts the fields that a message holds.
func populated(m proto.Message) int {
	n := 0
	m.ProtoReflect().Range(func(protoreflect.FieldDescriptor, protoreflect.Value) bool {
		n++
		return true
	})
	return n
}

// createProtobufDeserializerConfig creates a Configuration object for Protobuf deserializer tests
func createProtobufDeserializerConfig() *common.Configuration {
	// Create a simple message descriptor for testing
	desc := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("test_deserializer.proto"),
		Package: proto.String("test"),
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("TestMessage"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{
						Name:   proto.String("id"),
						Number: proto.Int32(1),
						Type:   descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum(),
					},
					{
						Name:   proto.String("name"),
						Number: proto.Int32(2),
						Type:   descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
					},
				},
			},
		},
	}

	// Create file descriptor
	fileDesc, _ := protodesc.NewFile(desc, protoregistry.GlobalFiles)

	// Get message descriptor
	msgDesc := fileDesc.Messages().ByName("TestMessage")

	configMap := make(map[string]interface{})
	configMap[common.DataFormatTypeKey] = common.DataFormatProtobuf
	configMap[common.ProtobufMessageDescriptorKey] = msgDesc
	return common.NewConfiguration(configMap)
}

// createValidProtobufSchema creates a valid protobuf schema for testing
func createValidProtobufSchema() *gsrcore.Schema {
	return &gsrcore.Schema{
		SchemaName:       "TestSchema",
		SchemaDefinition: testhelpers.CreateTestProtoSchema(),
		DataFormat:       "PROTOBUF",
		AdditionalInfo:   "test.TestMessage",
	}
}

func TestNewProtobufDeserializer(t *testing.T) {
	rows := []struct {
		name string
		cfg  *common.Configuration
		err  error
		desc protoreflect.MessageDescriptor
	}{
		{"config=nil", nil, common.ErrNilConfig, nil},
		{"descriptor=unset", testkit.Config(common.DataFormatProtobuf, nil), nil, nil},
		{"descriptor=set", testkit.Config(common.DataFormatProtobuf, map[string]any{common.ProtobufMessageDescriptorKey: descA}), nil, descA},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			d, err := NewProtobufDeserializer(row.cfg)
			if row.err != nil {
				assert.Nil(t, d)
				assert.ErrorIs(t, err, row.err)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, d)
			assert.Same(t, row.cfg, d.config)
			assert.Equal(t, row.cfg, d.config)
			assert.Equal(t, row.desc, d.messageDescriptor)
			assert.Equal(t, common.ProtobufMessageTypeUnknown, d.config.ProtobufMessageType)
		})
	}
}

// A body that proto cannot parse gives ErrMalformedProtobuf in every mode.
func TestProtobufDeserializer_MalformedBody(t *testing.T) {
	pojo := map[string]any{common.ProtobufMessageTypeKey: common.ProtobufMessageTypePOJO}
	template := map[string]any{common.ProtobufMessageTypeKey: common.ProtobufMessageTypePOJO, common.ProtobufPOJOTypeKey: &wrapperspb.StringValue{}}
	rows := []struct {
		name  string
		extra map[string]any
		body  []byte
	}{
		{"mode=dynamic/body=81-82-83", nil, []byte{0x81, 0x82, 0x83}},
		{"mode=dynamic/body=08-truncated", nil, []byte{0x08}},
		{"mode=dynamic/body=ff-ff-ff-ff", nil, []byte{0xFF, 0xFF, 0xFF, 0xFF}},
		{"mode=pojo-template/body=81-82-83", template, []byte{0x81, 0x82, 0x83}},
		{"mode=pojo-registered/body=81-82-83", pojo, []byte{0x81, 0x82, 0x83}},
		{"mode=dynamic/body=payload-then-truncated-tag", nil, append(append([]byte{}, bodyA...), 0x81)},
	}
	want := outcome{
		is:    []error{gsrcore.ErrMalformedProtobuf, ErrDeserializationFailed, gsrcore.ErrGSR},
		texts: []string{"protobuf deserializer: deserialization failed:"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			schema := &gsrcore.Schema{SchemaDefinition: schemaTexts["AB"], DataFormat: "PROTOBUF", AdditionalInfo: nameA}
			got, err := decode(t, newDeserializer(t, row.extra), row.body, schema)
			want.check(t, got, err)
			var wrapped *ProtobufDeserializationError
			require.ErrorAs(t, err, &wrapped)
			assert.NotNil(t, wrapped.Cause, "the proto error stays for diagnostics")
		})
	}
}

// Guards run in a fixed order: data, schema, format, definition, body.
func TestProtobufDeserializer_Guards(t *testing.T) {
	configs := []struct {
		name  string
		extra func() map[string]any
		ok    outcome
	}{
		{"dynamic/descriptor=none", func() map[string]any { return nil }, outcome{goType: "*dynamicpb.Message", name: nameA}},
		{"dynamic/descriptor=A", func() map[string]any {
			return map[string]any{common.ProtobufMessageDescriptorKey: descA}
		}, outcome{goType: "*dynamicpb.Message", name: nameA}},
		{"pojo/template=none", func() map[string]any {
			return map[string]any{common.ProtobufMessageTypeKey: common.ProtobufMessageTypePOJO}
		}, outcome{goType: "*wrapperspb.StringValue", name: nameA}},
		{"pojo/template=A", func() map[string]any {
			return map[string]any{common.ProtobufMessageTypeKey: common.ProtobufMessageTypePOJO, common.ProtobufPOJOTypeKey: &wrapperspb.StringValue{}}
		}, outcome{goType: "*wrapperspb.StringValue", name: nameA}},
	}
	schemas := []struct {
		name string
		make func() *gsrcore.Schema
	}{
		{"nil", func() *gsrcore.Schema { return nil }},
		{"format=AVRO", func() *gsrcore.Schema { return &gsrcore.Schema{DataFormat: "AVRO", SchemaDefinition: "{}"} }},
		{"format=JSON", func() *gsrcore.Schema { return &gsrcore.Schema{DataFormat: "JSON", SchemaDefinition: "{}"} }},
		{"definition=empty", func() *gsrcore.Schema { return &gsrcore.Schema{DataFormat: "PROTOBUF"} }},
		{"valid", func() *gsrcore.Schema {
			return &gsrcore.Schema{DataFormat: "PROTOBUF", SchemaDefinition: schemaTexts["AB"], AdditionalInfo: nameA}
		}},
	}
	bodies := []struct {
		name string
		body []byte
	}{{"nil", nil}, {"empty", []byte{}}, {"malformed", []byte{0x81, 0x82, 0x83}}}

	faults := []outcome{fault(ErrNilSchema), fault(ErrSchemaNotProtobuf), fault(ErrSchemaNotProtobuf), fault(ErrInvalidSchema)}
	for _, cfg := range configs {
		// The grid holds one outcome per body and schema.
		grid := map[string][]outcome{
			"nil":       {fault(ErrNilData), fault(ErrNilData), fault(ErrNilData), fault(ErrNilData), fault(ErrNilData)},
			"empty":     append(append([]outcome{}, faults...), cfg.ok),
			"malformed": append(append([]outcome{}, faults...), fault(gsrcore.ErrMalformedProtobuf, "deserialization failed")),
		}
		for _, b := range bodies {
			for i, s := range schemas {
				t.Run(fmt.Sprintf("config=%s/body=%s/schema=%s", cfg.name, b.name, s.name), func(t *testing.T) {
					got, err := decode(t, newDeserializer(t, cfg.extra()), b.body, s.make())
					want := grid[b.name][i]
					want.check(t, got, err)
					if want.goType != "" {
						assert.Zero(t, populated(got.(proto.Message)), "an empty body is a default message")
					}
				})
			}
		}
	}
}

func TestProtobufDeserializer_ErrorMessages(t *testing.T) {
	rows := []struct {
		name string
		err  error
		text string
	}{
		{"ErrNilData", ErrNilData, "protobuf deserializer: data cannot be nil"},
		{"ErrEmptyData", ErrEmptyData, "protobuf deserializer: data cannot be empty"},
		{"ErrNilSchema", ErrNilSchema, "protobuf deserializer: schema cannot be nil"},
		{"ErrInvalidSchema", ErrInvalidSchema, "protobuf deserializer: invalid schema definition"},
		{"ErrSchemaNotProtobuf", ErrSchemaNotProtobuf, "protobuf deserializer: schema is not a protobuf schema"},
		{"ErrMessageDescriptorNotFound", ErrMessageDescriptorNotFound, "protobuf deserializer: message descriptor not found"},
		{"ErrDeserializationFailed", ErrDeserializationFailed, "protobuf deserializer: deserialization failed"},
		{"ErrNilDescriptor", ErrNilDescriptor, "AWS Glue Schema Registry error: value is not a valid protobuf message: protobuf deserializer: message descriptor cannot be nil"},
		{"ErrDescriptorMismatch", ErrDescriptorMismatch, "AWS Glue Schema Registry error: value is not a valid protobuf message: protobuf deserializer: configured message does not match the message on the wire"},
		{"ErrMissingProtobufPOJOType", ErrMissingProtobufPOJOType, "AWS Glue Schema Registry error: protobuf deserializer: POJO requires ProtobufPOJOMessage in configuration"},
		{"ErrProtobufTypeNotRegistered", ErrProtobufTypeNotRegistered, "AWS Glue Schema Registry error: protobuf deserializer: POJO requires ProtobufPOJOMessage in configuration: no registered type for the message on the wire"},
		{"ErrProtobufTypeNotAllowed", ErrProtobufTypeNotAllowed, "AWS Glue Schema Registry error: value is not a valid protobuf message: protobuf deserializer: message is not in the allowlist"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			assert.Equal(t, row.text, row.err.Error())
		})
	}
}

// BenchmarkProtobufDeserializer_Deserialize benchmarks the deserialization performance
func BenchmarkProtobufDeserializer_Deserialize(b *testing.B) {
	config := createProtobufDeserializerConfig()
	deserializer, err := NewProtobufDeserializer(config)
	assert.Nil(b, err, "err should be nil")

	// Setup test data
	testMsg := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("benchmark_deserializer.proto"),
		Package: proto.String("benchmark"),
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("BenchmarkMessage"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{
						Name:   proto.String("id"),
						Number: proto.Int32(1),
						Type:   descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum(),
					},
					{
						Name:   proto.String("name"),
						Number: proto.Int32(2),
						Type:   descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
					},
				},
			},
		},
	}

	serializedData, err := proto.Marshal(testMsg)
	if err != nil {
		b.Fatalf("Failed to serialize test message: %v", err)
	}

	schema := createValidProtobufSchema()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		result, err := deserializer.Deserialize(serializedData, schema)
		if err != nil {
			b.Fatalf("Deserialization failed: %v", err)
		}
		if result == nil {
			b.Fatal("Result should not be nil")
		}
	}
}

// BenchmarkProtobufDeserializer_LargeMessage benchmarks deserialization of large messages
func BenchmarkProtobufDeserializer_LargeMessage(b *testing.B) {
	config := createProtobufDeserializerConfig()
	deserializer, err := NewProtobufDeserializer(config)
	assert.Nil(b, err, "err should be nil")

	// Create a large test message
	largeMsg := &descriptorpb.FileDescriptorProto{
		Name:        proto.String("large_benchmark.proto"),
		Package:     proto.String("benchmark"),
		MessageType: make([]*descriptorpb.DescriptorProto, 100),
	}

	// Fill with many message types
	for i := 0; i < 100; i++ {
		largeMsg.MessageType[i] = &descriptorpb.DescriptorProto{
			Name: proto.String(fmt.Sprintf("Message%d", i)),
			Field: []*descriptorpb.FieldDescriptorProto{
				{
					Name:   proto.String("field1"),
					Number: proto.Int32(1),
					Type:   descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
				},
				{
					Name:   proto.String("field2"),
					Number: proto.Int32(2),
					Type:   descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum(),
				},
			},
		}
	}

	serializedData, err := proto.Marshal(largeMsg)
	if err != nil {
		b.Fatalf("Failed to serialize large test message: %v", err)
	}

	schema := createValidProtobufSchema()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		result, err := deserializer.Deserialize(serializedData, schema)
		if err != nil {
			b.Fatalf("Large message deserialization failed: %v", err)
		}
		if result == nil {
			b.Fatal("Result should not be nil")
		}
	}
}
