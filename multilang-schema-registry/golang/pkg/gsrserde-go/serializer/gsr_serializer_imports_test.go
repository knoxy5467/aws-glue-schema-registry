//lint:file-ignore SA1019 The fixtures are compiled with jhump.

package serializer

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/desc/protoparse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema"
)

// importingMessage builds an empty events.Event message whose file imports the
// given file. The imported file must be registered in files.
func importingMessage(t *testing.T, files *protoregistry.Files, importPath, typeName string) proto.Message {
	t.Helper()
	fdp := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("event.proto"),
		Package:    proto.String("events"),
		Syntax:     proto.String("proto3"),
		Dependency: []string{importPath},
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Event"),
			Field: []*descriptorpb.FieldDescriptorProto{{
				Name:     proto.String("at"),
				Number:   proto.Int32(1),
				Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
				TypeName: proto.String(typeName),
				JsonName: proto.String("at"),
			}},
		}},
	}
	file, err := protodesc.NewFile(fdp, files)
	require.NoError(t, err)
	return dynamicpb.NewMessage(file.Messages().ByName(protoreflect.Name("Event")))
}

func TestSerialize_ProtobufMessageImportingAWellKnownType(t *testing.T) {
	fake := &fakeGlueClient{}
	onGetSchemaByDefinitionReturning(fake, knownAvroVersionID)
	s, err := NewSerializerWithEncoder(configFor(common.DataFormatProtobuf, nil), newCoreEncoder(t, fake))
	require.NoError(t, err)

	msg := importingMessage(t, protoregistry.GlobalFiles, "google/protobuf/timestamp.proto", ".google.protobuf.Timestamp")
	definition, err := s.formatSerializer.GetSchemaDefinition(msg)
	require.NoError(t, err)
	require.Contains(t, definition, `import "google/protobuf/timestamp.proto";`)

	out, err := s.Serialize("topic", msg)
	require.NoError(t, err)
	require.NotEmpty(t, out)
}

// captureDefinitions records every schema definition the encoder looks up.
func captureDefinitions(fake *fakeGlueClient, versionID string) *[]string {
	var definitions []string
	id := versionID
	fake.On("GetSchemaByDefinition", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			in := args.Get(1).(*glue.GetSchemaByDefinitionInput)
			definitions = append(definitions, aws.ToString(in.SchemaDefinition))
		}).
		Return(&glue.GetSchemaByDefinitionOutput{
			SchemaVersionId: &id,
			Status:          types.SchemaVersionStatusAvailable,
		}, nil)
	return &definitions
}

func TestSerialize_ProtobufMessageUsingWireExtensionsOptions(t *testing.T) {
	fake := &fakeGlueClient{}
	definitions := captureDefinitions(fake, knownAvroVersionID)
	s, err := NewSerializerWithEncoder(configFor(common.DataFormatProtobuf, nil), newCoreEncoder(t, fake))
	require.NoError(t, err)

	entry, err := protoschema.NewCache(2).Get("syntax = \"proto3\";\npackage uses;\nimport \"wire/extensions.proto\";\n" +
		"message Holder {\n  string name = 1 [(wire.since) = \"1.0\"];\n}\n")
	require.NoError(t, err)
	descriptor, ok := entry.MessageDescriptor("uses.Holder")
	require.True(t, ok)
	msg := dynamicpb.NewMessage(descriptor)
	msg.Set(descriptor.Fields().ByName("name"), protoreflect.ValueOfString("ada"))

	out, err := s.Serialize("topic", msg)
	require.NoError(t, err)
	assert.Equal(t, []byte{0x00, 0x0a, 0x03, 'a', 'd', 'a'}, out[gsrcore.WireFormatHeaderSize:])

	require.Len(t, *definitions, 1)
	definition := (*definitions)[0]
	// Java keeps the import and drops the custom option from the text, and
	// so does Go (testdata/javatext/proto/crafted_WireSince).
	assert.Contains(t, definition, `import "wire/extensions.proto";`)
	assert.NotContains(t, definition, "wire.since")
	readBack, err := protoschema.Lookup(definition)
	require.NoError(t, err)
	assert.Equal(t, []string{"uses.Holder"}, readBack.Names())
}

func TestSerialize_ProtobufMessageImportingAFileOutsideTheSupportedSet(t *testing.T) {
	fake := &fakeGlueClient{}
	definitions := captureDefinitions(fake, knownAvroVersionID)
	s, err := NewSerializerWithEncoder(configFor(common.DataFormatProtobuf, nil), newCoreEncoder(t, fake))
	require.NoError(t, err)

	// A file of the caller's own is not in the supported set. Java registers
	// the root file alone and keeps the import by name, and so does Go.
	custom, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:    proto.String("acme/custom.proto"),
		Package: proto.String("acme"),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Custom"),
		}},
	}, nil)
	require.NoError(t, err)
	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(custom))

	msg := importingMessage(t, files, "acme/custom.proto", ".acme.Custom")
	out, err := s.Serialize("topic", msg)
	require.NoError(t, err)
	assert.Equal(t, []byte{0x00}, out[gsrcore.WireFormatHeaderSize:])
	require.Len(t, *definitions, 1)
	assert.Equal(t, "syntax = \"proto3\";\n\npackage events;\n\nimport \"acme/custom.proto\";\n\n"+
		"message Event {\n  .acme.Custom at = 1;\n}\n", (*definitions)[0])
}

// javaFixtureVersionID is the schema version id the Java fixtures were written with.
const javaFixtureVersionID = "01020304-0506-0708-090a-0b0c0d0e0f10"

// compileFixture compiles uses/holder.proto of a fixture directory and returns
// the descriptor of the named message. A fixture with descriptors.pb is read
// from that protoc output instead, because the Go parsers reject its options.
func compileFixture(t *testing.T, dir, message string) protoreflect.MessageDescriptor {
	t.Helper()
	if raw, err := os.ReadFile(filepath.Join(dir, "descriptors.pb")); err == nil {
		var set descriptorpb.FileDescriptorSet
		require.NoError(t, proto.Unmarshal(raw, &set))
		files, err := protodesc.NewFiles(&set)
		require.NoError(t, err)
		found, err := files.FindDescriptorByName(protoreflect.FullName(message))
		require.NoError(t, err)
		return found.(protoreflect.MessageDescriptor)
	}
	parser := protoparse.Parser{ImportPaths: []string{dir, filepath.Join("..", "internal", "protoschema", "deps")}}
	parsed, err := parser.ParseFiles("uses/holder.proto")
	require.NoError(t, err)
	files := new(protoregistry.Files)
	var register func(f *desc.FileDescriptor)
	register = func(f *desc.FileDescriptor) {
		if _, err := files.FindFileByPath(f.GetName()); err == nil {
			return
		}
		for _, dep := range f.GetDependencies() {
			register(dep)
		}
		file, err := protodesc.NewFile(f.AsFileDescriptorProto(), files)
		require.NoError(t, err)
		require.NoError(t, files.RegisterFile(file))
	}
	register(parsed[0])
	found, err := files.FindDescriptorByName(protoreflect.FullName(message))
	require.NoError(t, err)
	return found.(protoreflect.MessageDescriptor)
}

// Go must register Java's text and write Java's bytes (testdata/userimport).
func TestSerialize_ProtobufMessageImportingAUserFileMatchesJava(t *testing.T) {
	// Each fixture sets one field per message, so the bytes do not depend on
	// field order. The message index differs in each.
	tests := map[string]string{
		"minimal": "uses.Holder",
		"rich":    "uses.rich.Other",
		"proto2":  "uses.two.Holder.Nested",
		// php_generic_services is field 42 of the file options. The Go
		// descriptor type does not model it, but Java prints it.
		"phpservices": "uses.php.Holder",
	}
	for name, message := range tests {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join("testdata", "userimport", name)
			wantText, err := os.ReadFile(filepath.Join(dir, "java-schema.txt"))
			require.NoError(t, err)
			wantRecord, err := os.ReadFile(filepath.Join(dir, "java-record.bin"))
			require.NoError(t, err)
			values, err := os.ReadFile(filepath.Join(dir, "message.txtpb"))
			require.NoError(t, err)

			msg := dynamicpb.NewMessage(compileFixture(t, dir, message))
			require.NoError(t, prototext.Unmarshal(values, msg))

			fake := &fakeGlueClient{}
			definitions := captureDefinitions(fake, javaFixtureVersionID)
			s, err := NewSerializerWithEncoder(configFor(common.DataFormatProtobuf, nil), newCoreEncoder(t, fake))
			require.NoError(t, err)
			for i := 0; i < 2; i++ {
				out, err := s.Serialize("topic", msg)
				require.NoError(t, err)
				assert.Equal(t, wantRecord, out)
			}
			require.NotEmpty(t, *definitions)
			assert.Equal(t, string(wantText), (*definitions)[0])
		})
	}
}
