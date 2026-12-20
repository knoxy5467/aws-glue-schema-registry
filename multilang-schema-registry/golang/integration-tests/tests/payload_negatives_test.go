//go:build integration

package integration_tests

// Fake-backend test for the per-format malformed-payload sentinels.

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer"
	avroDeser "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer/avro"
	protobufDeser "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer/protobuf"
)

// payloadNegUUID is the version UUID primed into the decoder cache of every
// row.
const payloadNegUUID = "deadbeef-dead-dead-dead-deaddeadbeef"

// payloadNegDescriptor builds a one-field protobuf message descriptor inline,
// so the test needs no generated code and no protoc.
func payloadNegDescriptor(t testing.TB) protoreflect.MessageDescriptor {
	t.Helper()
	fileDesc, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:    proto.String("payload_neg_test.proto"),
		Package: proto.String("integration_tests"),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("PayloadNegMsg"),
			Field: []*descriptorpb.FieldDescriptorProto{{
				Name:   proto.String("id"),
				Number: proto.Int32(1),
				Label:  descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:   descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
			}},
		}},
	}, protoregistry.GlobalFiles)
	require.NoError(t, err, "protodesc.NewFile must succeed for inline descriptor")
	msgDesc := fileDesc.Messages().ByName("PayloadNegMsg")
	require.NotNil(t, msgDesc, "PayloadNegMsg must be found in inline descriptor")
	return msgDesc
}

// TestPayloadNegatives_SurfaceSentinels sends a malformed body for each
// format through the deserializer. The caller must get the format sentinel
// under ErrGSR, and the typed wrapper where the format has one. The decoder
// cache is primed, so the fake never sees a lookup.
func TestPayloadNegatives_SurfaceSentinels(t *testing.T) {
	t.Parallel()
	scenarioGate(t, false, true)
	msgDesc := payloadNegDescriptor(t)

	tests := []struct {
		name     string
		schema   *gsrcore.Schema
		cfg      map[string]interface{}
		body     []byte
		sentinel error
		typed    func() any // a fresh ErrorAs target; nil when the format has no typed wrapper
	}{
		{
			name:   "JSON",
			schema: schemaOf("neg-26-json", `{"type":"object"}`, "JSON"),
			cfg:    map[string]interface{}{common.DataFormatTypeKey: common.DataFormatJSON},
			// A colon-only fragment that fails encoding/json unmarshal.
			body:     []byte(`{"x":}`),
			sentinel: gsrcore.ErrMalformedJSON,
		},
		{
			name: "AVRO",
			schema: schemaOf("neg-26-avro",
				`{"type":"record","name":"NegTest","fields":[{"name":"message","type":"string"}]}`, "AVRO"),
			cfg: map[string]interface{}{
				common.DataFormatTypeKey: common.DataFormatAvro,
				common.AvroRecordTypeKey: common.AvroRecordTypeGeneric,
			},
			// 5-byte varint 0xFE 0xFF 0xFF 0xFF 0x0F zig-zag-decodes to ~2^31,
			// a string length far beyond hamba/avro's MaxByteSliceSize. Plain
			// truncation is no reliable trigger: hamba zero-values missing
			// fields when unmarshalling into map[string]any.
			body:     []byte{0xFE, 0xFF, 0xFF, 0xFF, 0x0F},
			sentinel: gsrcore.ErrMalformedAvro,
			typed:    func() any { return new(*avroDeser.AvroDeserializationError) },
		},
		{
			name: "PROTOBUF",
			schema: schemaOf("neg-26-proto",
				`syntax = "proto3"; package integration_tests; message PayloadNegMsg { string id = 1; }`, "PROTOBUF"),
			cfg: map[string]interface{}{
				common.DataFormatTypeKey:            common.DataFormatProtobuf,
				common.ProtobufMessageDescriptorKey: msgDesc,
			},
			// 0x00 is the message-index varint that the decoder strips. 0x81
			// 0x82 0x83 is an incomplete varint, which proto.Unmarshal rejects.
			body:     []byte{0x00, 0x81, 0x82, 0x83},
			sentinel: gsrcore.ErrMalformedProtobuf,
			typed:    func() any { return new(*protobufDeser.ProtobufDeserializationError) },
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newGlueHandle(t)
			dec := newDecoder(t, h)
			tc.schema.SchemaVersionID = payloadNegUUID
			gsrcore.PrimeSchemaCache(dec, payloadNegUUID, tc.schema)
			des, err := deserializer.NewDeserializerWithDecoder(common.NewConfiguration(tc.cfg), dec)
			require.NoError(t, err)

			_, err = des.Deserialize("topic", wire.Build(t, payloadNegUUID, wire.CompressionNone, tc.body))

			require.Error(t, err, "malformed body must surface an error end-to-end")
			require.ErrorIs(t, err, tc.sentinel, "format sentinel through the deserializer chain (got: %v)", err)
			require.ErrorIs(t, err, gsrcore.ErrGSR, "the sentinel wraps ErrGSR")
			if tc.typed != nil {
				require.ErrorAs(t, err, tc.typed(), "typed wrapper must survive (got: %T: %v)", err, err)
			}
			require.Equal(t, 0, h.Fake.Count("GetSchemaVersion"), "primed cache must skip Glue")
		})
	}
}
