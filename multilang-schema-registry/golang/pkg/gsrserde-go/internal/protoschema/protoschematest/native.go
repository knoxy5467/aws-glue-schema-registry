//lint:file-ignore SA1019 The native form is parsed with jhump, as protoschema does.

package protoschematest

import (
	"sort"

	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/desc/protoparse"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// ParseNative parses .proto text with the plain parser, without the Java
// text rewrite of protoschema. It is an independent oracle for the parser.
func ParseNative(text string) (*desc.FileDescriptor, error) {
	files, err := protoparse.Parser{Accessor: protoparse.FileContentsFromMap(map[string]string{"schema.proto": text})}.ParseFiles("schema.proto")
	if err != nil {
		return nil, err
	}
	return files[0], nil
}

// Canonical returns the file descriptor with the nested types of every
// message sorted by name. The Java text and the native parser place the map
// entry message differently.
func Canonical(file *desc.FileDescriptor) *descriptorpb.FileDescriptorProto {
	out := proto.Clone(file.AsFileDescriptorProto()).(*descriptorpb.FileDescriptorProto)
	var sortNested func(ms []*descriptorpb.DescriptorProto)
	sortNested = func(ms []*descriptorpb.DescriptorProto) {
		for _, m := range ms {
			sort.Slice(m.NestedType, func(i, j int) bool { return m.NestedType[i].GetName() < m.NestedType[j].GetName() })
			sortNested(m.NestedType)
		}
	}
	sortNested(out.MessageType)
	return out
}

// sampleScalars holds a value for each scalar kind.
var sampleScalars = map[protoreflect.Kind]protoreflect.Value{
	protoreflect.BoolKind: protoreflect.ValueOfBool(true), protoreflect.StringKind: protoreflect.ValueOfString("s"),
	protoreflect.BytesKind: protoreflect.ValueOfBytes([]byte{1, 2}), protoreflect.EnumKind: protoreflect.ValueOfEnum(1),
	protoreflect.FloatKind: protoreflect.ValueOfFloat32(1.5), protoreflect.DoubleKind: protoreflect.ValueOfFloat64(2.5),
	protoreflect.Int32Kind: protoreflect.ValueOfInt32(7), protoreflect.Sint32Kind: protoreflect.ValueOfInt32(7), protoreflect.Sfixed32Kind: protoreflect.ValueOfInt32(7),
	protoreflect.Int64Kind: protoreflect.ValueOfInt64(42), protoreflect.Sint64Kind: protoreflect.ValueOfInt64(42), protoreflect.Sfixed64Kind: protoreflect.ValueOfInt64(42),
	protoreflect.Uint32Kind: protoreflect.ValueOfUint32(9), protoreflect.Fixed32Kind: protoreflect.ValueOfUint32(9),
	protoreflect.Uint64Kind: protoreflect.ValueOfUint64(99), protoreflect.Fixed64Kind: protoreflect.ValueOfUint64(99),
}

// sampleValue returns a value of the field kind. A message field goes down depth levels.
func sampleValue(fd protoreflect.FieldDescriptor, depth int) (protoreflect.Value, bool) {
	if v, ok := sampleScalars[fd.Kind()]; ok {
		return v, true
	}
	if depth == 0 {
		return protoreflect.Value{}, false
	}
	return protoreflect.ValueOfMessage(Populated(fd.Message(), depth-1)), true
}

// Populated returns a message with every field set: two items in a list, one
// entry in a map, and message fields down depth levels.
func Populated(md protoreflect.MessageDescriptor, depth int) *dynamicpb.Message {
	m := dynamicpb.NewMessage(md)
	for i := 0; i < md.Fields().Len(); i++ {
		fd := md.Fields().Get(i)
		if fd.IsMap() {
			key, _ := sampleValue(fd.MapKey(), 0)
			if value, ok := sampleValue(fd.MapValue(), depth); ok {
				m.Mutable(fd).Map().Set(key.MapKey(), value)
			}
		} else if value, ok := sampleValue(fd, depth); ok && fd.IsList() {
			m.Mutable(fd).List().Append(value)
			m.Mutable(fd).List().Append(value)
		} else if ok {
			m.Set(fd, value)
		}
	}
	return m
}
