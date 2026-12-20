package serializer

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/protobuf"
)

const javaTextVersionID = "0a0b0c0d-0e0f-4a1b-8c2d-3e4f5a6b7c8d"

// javaTextFile returns the last file of the descriptor set in dir, which is
// the file protoc was run on.
func javaTextFile(t *testing.T, dir string) protoreflect.FileDescriptor {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "descriptors.pb"))
	require.NoError(t, err)
	var set descriptorpb.FileDescriptorSet
	require.NoError(t, proto.Unmarshal(raw, &set))
	files, err := protodesc.NewFiles(&set)
	require.NoError(t, err)
	file, err := files.FindFileByPath(set.File[len(set.File)-1].GetName())
	require.NoError(t, err)
	return file
}

// fillMessage sets every field of m, nesting messages to the given depth. It
// leaves groups empty. Java prints a group as a message field, so the Go
// deserializer reads a group as an unknown field under the registered text.
func fillMessage(m protoreflect.Message, depth int) {
	fields := m.Descriptor().Fields()
	for i := 0; i < fields.Len(); i++ {
		f := fields.Get(i)
		if f.Kind() == protoreflect.GroupKind || (f.Message() != nil && !f.IsMap() && depth == 0) {
			continue
		}
		switch {
		case f.IsMap():
			entries := m.Mutable(f).Map()
			entries.Set(sampleValue(f.MapKey(), nil, depth).MapKey(), sampleValue(f.MapValue(), entries.NewValue, depth))
		case f.IsList():
			list := m.Mutable(f).List()
			list.Append(sampleValue(f, list.NewElement, depth))
		default:
			m.Set(f, sampleValue(f, func() protoreflect.Value { return m.NewField(f) }, depth))
		}
	}
}

func sampleValue(f protoreflect.FieldDescriptor, newMessage func() protoreflect.Value, depth int) protoreflect.Value {
	switch f.Kind() {
	case protoreflect.BoolKind:
		return protoreflect.ValueOfBool(true)
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return protoreflect.ValueOfInt32(-7)
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return protoreflect.ValueOfInt64(-7)
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return protoreflect.ValueOfUint32(7)
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return protoreflect.ValueOfUint64(7)
	case protoreflect.FloatKind:
		return protoreflect.ValueOfFloat32(1.5)
	case protoreflect.DoubleKind:
		return protoreflect.ValueOfFloat64(1.5)
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(string(f.Name()))
	case protoreflect.BytesKind:
		return protoreflect.ValueOfBytes([]byte{0x00, 0xff})
	case protoreflect.EnumKind:
		values := f.Enum().Values()
		return protoreflect.ValueOfEnum(values.Get(values.Len() - 1).Number())
	default:
		v := newMessage()
		if depth > 0 {
			fillMessage(v.Message(), depth-1)
		}
		return v
	}
}

// hasUnknownFields reports whether m or a message in it holds unknown fields.
func hasUnknownFields(m protoreflect.Message) bool {
	unknown := len(m.GetUnknown()) > 0
	m.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case f.IsMap() && f.MapValue().Message() != nil:
			v.Map().Range(func(_ protoreflect.MapKey, e protoreflect.Value) bool {
				unknown = unknown || hasUnknownFields(e.Message())
				return !unknown
			})
		case f.IsList() && f.Message() != nil:
			for i := 0; i < v.List().Len() && !unknown; i++ {
				unknown = hasUnknownFields(v.List().Get(i).Message())
			}
		case !f.IsMap() && !f.IsList() && f.Message() != nil:
			unknown = unknown || hasUnknownFields(v.Message())
		}
		return !unknown
	})
	return unknown
}

// roundTrip serializes msg with a fake registry and returns the definition
// the serializer registered and the record the deserializer read back.
func roundTrip(t *testing.T, msg proto.Message) (string, proto.Message) {
	t.Helper()
	fake := &fakeGlueClient{}
	definitions := captureDefinitions(fake, javaTextVersionID)
	s, err := NewSerializerWithEncoder(configFor(common.DataFormatProtobuf, nil), newCoreEncoder(t, fake))
	require.NoError(t, err)
	frame, err := s.Serialize("topic", msg)
	require.NoError(t, err)
	require.Len(t, *definitions, 1)
	definition := (*definitions)[0]

	fake.On("GetSchemaVersion", mock.Anything, mock.Anything).Return(&glue.GetSchemaVersionOutput{
		SchemaDefinition: &definition,
		DataFormat:       types.DataFormatProtobuf,
	}, nil)
	dec, err := gsrcore.NewGsrDecoderForTest(fake, gsrcore.GsrDecoderOptions{RegistryName: "test-registry"})
	require.NoError(t, err)
	d, err := deserializer.NewDeserializerWithDecoder(configFor(common.DataFormatProtobuf, nil), dec)
	require.NoError(t, err)
	got, err := d.Deserialize("topic", frame)
	require.NoError(t, err)
	decoded, ok := got.(proto.Message)
	require.True(t, ok, "got %T", got)
	return definition, decoded
}

// testdata/javatext/proto holds one directory per file, see its README.
func TestProtobufSchemaText_MatchesJava(t *testing.T) {
	root := filepath.Join("testdata", "javatext", "proto")
	dirs, err := os.ReadDir(root)
	require.NoError(t, err)
	rows := 0
	for _, entry := range dirs {
		if !entry.IsDir() {
			continue
		}
		rows++
		dir := filepath.Join(root, entry.Name())
		t.Run(entry.Name(), func(t *testing.T) {
			file := javaTextFile(t, dir)
			texts, err := filepath.Glob(filepath.Join(dir, "*.txt"))
			require.NoError(t, err)
			_, statErr := os.Stat(filepath.Join(dir, "ERROR"))
			javaThrows := statErr == nil
			if !javaThrows {
				require.Len(t, texts, file.Messages().Len(), "one Java text per top-level message")
			}

			messages := file.Messages()
			for i := 0; i < messages.Len(); i++ {
				md := messages.Get(i)
				t.Run(string(md.Name()), func(t *testing.T) {
					msg := dynamicpb.NewMessage(md)
					fillMessage(msg, 3)
					if md.Fields().Len() > 0 {
						require.NotZero(t, proto.Size(msg))
					}
					definition, decoded := roundTrip(t, msg)

					if javaThrows {
						// Java throws for this file, on a field name such as
						// foo__bar. Go keeps the name and registers its own
						// text, which must still read back below.
						assert.Empty(t, texts)
						decodedFields := decoded.ProtoReflect().Descriptor().Fields()
						for i := 0; i < md.Fields().Len(); i++ {
							name := md.Fields().Get(i).Name()
							assert.Contains(t, definition, " "+string(name)+" = ")
							assert.NotNil(t, decodedFields.ByName(name), name)
						}
					} else {
						want, err := os.ReadFile(filepath.Join(dir, string(md.Name())+".txt"))
						require.NoError(t, err)
						assert.Equal(t, string(want), definition)
					}

					// The record decodes to the same values, with no field
					// left unknown under the registered text.
					assert.Equal(t, md.FullName(), decoded.ProtoReflect().Descriptor().FullName())
					assert.False(t, hasUnknownFields(decoded.ProtoReflect()), "fields left unknown: %v", decoded)
					data, err := proto.Marshal(decoded)
					require.NoError(t, err)
					back := dynamicpb.NewMessage(md)
					require.NoError(t, proto.Unmarshal(data, back))
					assert.True(t, proto.Equal(msg, back), "decoded %v, want %v", back, msg)

					// The descriptor built from the text prints the text again.
					ps, err := protobuf.NewProtobufSerializer(configFor(common.DataFormatProtobuf, nil))
					require.NoError(t, err)
					again, err := ps.GetSchemaDefinition(decoded)
					require.NoError(t, err)
					assert.Equal(t, definition, again)
				})
			}
		})
	}
	assert.NotZero(t, rows)
}
