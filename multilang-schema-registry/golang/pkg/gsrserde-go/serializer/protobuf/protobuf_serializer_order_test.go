package protobuf

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// orderedStringField declares an optional string field of a proto2 message.
func orderedStringField(name string, number int32) *descriptorpb.FieldDescriptorProto {
	return &descriptorpb.FieldDescriptorProto{
		Name:     proto.String(name),
		JsonName: proto.String(name),
		Number:   proto.Int32(number),
		Type:     descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
		Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
	}
}

// TestProtobufSerializer_Serialize_DynamicFieldOrder checks that a dynamic
// message with only plain fields gives the same bytes on every call, in
// field number order. The fields are declared as 3, 1, 4, 2 and set in the
// reverse of number order. A oneof member, an extension or a map can come
// out in another order, so this test does not cover them.
// The expected bytes are what protobuf-java 3.25.5 writes for a
// DynamicMessage with this descriptor and these values. Java gets them from
// message.toByteArray().
func TestProtobufSerializer_Serialize_DynamicFieldOrder(t *testing.T) {
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:    proto.String("order.proto"),
		Package: proto.String("order"),
		Syntax:  proto.String("proto2"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("M"),
			Field: []*descriptorpb.FieldDescriptorProto{
				orderedStringField("c", 3), orderedStringField("a", 1),
				orderedStringField("d", 4), orderedStringField("b", 2),
			},
		}},
	}, nil)
	require.NoError(t, err)
	desc := file.Messages().Get(0)

	want := []byte{
		0x0a, 0x01, 'a', // field 1
		0x12, 0x01, 'b', // field 2
		0x1a, 0x01, 'c', // field 3
		0x22, 0x01, 'd', // field 4
	}
	s := mustNewProtobufSerializer(t, createProtobufConfig())
	for i := 0; i < 100; i++ {
		msg := dynamicpb.NewMessage(desc)
		for _, name := range []string{"d", "c", "b", "a"} {
			msg.Set(desc.Fields().ByName(protoreflect.Name(name)), protoreflect.ValueOfString(name))
		}
		got, err := s.Serialize(msg)
		require.NoError(t, err)
		require.Equal(t, want, got, "call %d", i)
	}
}
