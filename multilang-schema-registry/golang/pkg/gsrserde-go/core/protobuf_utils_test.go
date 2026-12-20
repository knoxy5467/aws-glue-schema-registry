package gsrserde

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema"
)

// singleMessageSchema has one top-level message, so its index is 0 and the
// prefix is the single byte 0x00.
const singleMessageSchema = `syntax = "proto3"; message SingleMessage { string name = 1; }`

// javaIndexSchema is the worked example in the Java MessageIndexFinder. The
// sorted names B, B.A, B.A.D and B.C get the indexes 0 to 3.
const javaIndexSchema = `syntax = "proto3";
	message B {
		message C {}
		message A { message D {} }
	}`

const treeSchema = `syntax = "proto3";
package tree;
message Node {
  Node next = 1;
  repeated Node children = 2;
  message Leaf { Node owner = 1; }
}
message Forest { repeated Node roots = 1; }
`

// Each row names a message and its index. Both the index lookup and the
// prefix that the encoder writes are checked. The prefix is the unsigned
// varint of the index, built here with encoding/binary, then the payload.
func TestMessageIndex_Lookup(t *testing.T) {
	nodeFile := &descriptorpb.FileDescriptorProto{
		Name: proto.String("tree.proto"), Package: proto.String("tree"), Syntax: proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Node"),
			Field: []*descriptorpb.FieldDescriptorProto{{
				Name: proto.String("next"), Number: proto.Int32(1), JsonName: proto.String("next"),
				Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
				TypeName: proto.String(".tree.Node"),
			}},
		}},
	}
	multi := `syntax = "proto3";
		message FirstMessage { string name = 1; }
		message SecondMessage { int32 id = 1; }
		message ThirdMessage { bool active = 1; }`
	nested := `syntax = "proto3"; message Outer { message Inner { string value = 1; } Inner inner = 1; }`
	for _, tc := range []struct {
		name, schema, message string
		want                  uint32
	}{
		{"single/SingleMessage", singleMessageSchema, "SingleMessage", 0},
		{"multiple/FirstMessage", multi, "FirstMessage", 0},
		{"multiple/SecondMessage", multi, "SecondMessage", 1},
		{"multiple/ThirdMessage", multi, "ThirdMessage", 2},
		{"nested/Outer", nested, "Outer", 0},
		{"java-example/B", javaIndexSchema, "B", 0},
		{"java-example/B.A", javaIndexSchema, "B.A", 1},
		{"java-example/B.A.D", javaIndexSchema, "B.A.D", 2},
		{"java-example/B.C", javaIndexSchema, "B.C", 3},
		{"recursive/Forest", treeSchema, "tree.Forest", 0},
		{"recursive/Node", treeSchema, "tree.Node", 1},
		{"recursive/Node.Leaf", treeSchema, "tree.Node.Leaf", 2},
		{"recursive/encoded-descriptor", fileDescriptorProtoBase64(t, nodeFile), "tree.Node", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := getMessageIndexFromProtoDefinition(tc.schema, tc.message)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)

			data := []byte("test-data")
			prefixed, err := prefixMessageIndexToBytes(data, tc.schema, tc.message)
			require.NoError(t, err)
			assert.Equal(t, append(binary.AppendUvarint(nil, uint64(tc.want)), data...), prefixed)
		})
	}
}

// A message that the schema lacks fails with ErrMessageTypeNotFound, so the
// caller cannot ship a prefix for another message. Text that does not parse
// fails too, without that sentinel.
func TestMessageIndex_Rejected(t *testing.T) {
	for _, tc := range []struct {
		name, schema, message string
		notFound              bool
	}{
		{"not-found/single-schema", singleMessageSchema, "NotInSchema", true},
		{"not-found/other-message", `syntax = "proto3"; message Other { string name = 1; }`, "NonExistent", true},
		{"not-found/only-message", `syntax = "proto3"; message Only { string name = 1; }`, "NotPresent", true},
		{"not-found/inner-without-outer", javaIndexSchema, "A", true},
		{"syntax-error", "not a valid proto definition", "TestMessage", false},
		{"empty-definition", "", "TestMessage", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := getMessageIndexFromProtoDefinition(tc.schema, tc.message)
			require.Error(t, err)
			_, prefixErr := prefixMessageIndexToBytes([]byte("test"), tc.schema, tc.message)
			require.Error(t, prefixErr)
			for _, got := range []error{err, prefixErr} {
				if tc.notFound {
					assert.ErrorIs(t, got, ErrMessageTypeNotFound)
				} else {
					assert.NotErrorIs(t, got, ErrMessageTypeNotFound)
				}
			}
		})
	}
}

// The varint of the index changes length at 128. A schema of n messages named
// M000 and up sorts in declaration order, so the position is the index.
func TestMessageIndex_VarintBoundaries(t *testing.T) {
	for _, size := range []int{1, 127, 128, 129} {
		positions := map[string]int{"first": 0}
		if size > 1 {
			positions["middle"], positions["last"] = size/2, size-1
		}
		var schema strings.Builder
		schema.WriteString(`syntax = "proto3";`)
		for i := 0; i < size; i++ {
			fmt.Fprintf(&schema, " message M%03d { string v = 1; }", i)
		}
		for label, index := range positions {
			t.Run(fmt.Sprintf("messages=%d/position=%s", size, label), func(t *testing.T) {
				data := []byte("x")
				prefixed, err := prefixMessageIndexToBytes(data, schema.String(), fmt.Sprintf("M%03d", index))
				require.NoError(t, err)
				assert.Equal(t, append(binary.AppendUvarint(nil, uint64(index)), data...), prefixed)
			})
		}
	}
}

// stripMessageIndex reads an unsigned varint of up to ten bytes and keeps its
// low 32 bits, as Java's CodedInputStream.readUInt32 does. A varint that is
// cut short or runs past ten bytes fails with ErrGSR.
func TestStripMessageIndex(t *testing.T) {
	ten := []byte{0x85, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00}
	for _, tc := range []struct {
		name            string
		prefix, payload []byte
		want            uint32
	}{
		{"index=0", []byte{0x00}, []byte{0xAB, 0xCD}, 0},
		{"index=127 last single byte", []byte{0x7f}, []byte{0xAB, 0xCD}, 127},
		{"index=128 first two bytes", []byte{0x80, 0x01}, []byte{0xAB, 0xCD}, 128},
		{"index=16383 last two bytes", []byte{0xff, 0x7f}, []byte{0xAB, 0xCD}, 16383},
		{"index=16384 first three bytes", []byte{0x80, 0x80, 0x01}, []byte{0xAB, 0xCD}, 16384},
		{"ten-byte varint for 5", ten, []byte{0xAB, 0xCD}, 5},
		{"bit 32 is dropped", []byte{0x81, 0x80, 0x80, 0x80, 0x10}, []byte{0x42}, 1},
		{"all low bits survive", []byte{0xff, 0xff, 0xff, 0xff, 0x0f}, []byte{0x42}, 0xFFFFFFFF},
		{"high bits of the fifth byte are dropped", []byte{0xff, 0xff, 0xff, 0xff, 0x7f}, []byte{0x42}, 0xFFFFFFFF},
		{"bits in bytes six to ten are dropped", []byte{0x82, 0x80, 0x80, 0x80, 0x80, 0xff, 0xff, 0xff, 0xff, 0x01}, []byte{0x42}, 2},
		{"varint(0) alone leaves no payload", []byte{0x00}, []byte{}, 0},
		{"varint(0) strips one byte of four", []byte{0x00}, []byte{0x00, 0x00, 0x00}, 0},
		{"varint(0) then Hello", []byte{0x00}, []byte("Hello"), 0},
		{"varint(128) then hi", []byte{0x80, 0x01}, []byte("hi"), 128},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idx, rest, err := stripMessageIndex(append(append([]byte{}, tc.prefix...), tc.payload...))
			require.NoError(t, err)
			assert.Equal(t, tc.want, idx)
			assert.Equal(t, tc.payload, rest)
		})
	}
	for _, tc := range []struct {
		name string
		in   []byte
	}{
		{"empty input", nil},
		{"five continuation bytes and no end", []byte{0x80, 0x80, 0x80, 0x80, 0x80}},
		{"eleven bytes", append(make([]byte, 0, 11), []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00}...)},
	} {
		t.Run("rejected/"+tc.name, func(t *testing.T) {
			_, _, err := stripMessageIndex(tc.in)
			require.Error(t, err)
			assert.ErrorIs(t, err, ErrGSR)
		})
	}
}

// A payload survives the prefix that the encoder writes and the strip that
// the decoder runs.
func TestStripMessageIndex_RoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload []byte
	}{
		{"empty", []byte{}},
		{"one-zero-byte", []byte{0x00}},
		{"high-bytes", []byte{0xFF, 0xFE}},
		{"text", []byte("Hello")},
		{"256-zero-bytes", make([]byte, 256)},
	} {
		t.Run("payload="+tc.name, func(t *testing.T) {
			wire, err := prefixMessageIndexToBytes(tc.payload, singleMessageSchema, "SingleMessage")
			require.NoError(t, err)
			assert.Equal(t, append([]byte{0x00}, tc.payload...), wire)

			idx, got, err := stripMessageIndex(wire)
			require.NoError(t, err)
			assert.Equal(t, uint32(0), idx)
			assert.Equal(t, tc.payload, got)
		})
	}
}

// fileDescriptorProtoBase64 encodes a file the way the serializer does: a
// FileDescriptorProto, marshaled, then base64.
func fileDescriptorProtoBase64(t *testing.T, fd *descriptorpb.FileDescriptorProto) string {
	t.Helper()
	raw, err := proto.Marshal(fd)
	require.NoError(t, err)
	return base64.StdEncoding.EncodeToString(raw)
}

func TestParseDescriptor_ValidEncodedProto(t *testing.T) {
	fd := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("encoded.proto"),
		Package: proto.String("encoded"),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Second")},
			{
				Name:       proto.String("First"),
				NestedType: []*descriptorpb.DescriptorProto{{Name: proto.String("Child")}},
			},
		},
	}

	file, err := protoschema.Parse(fileDescriptorProtoBase64(t, fd))
	require.NoError(t, err)
	require.NotNil(t, file)
	assert.Equal(t, "encoded.proto", file.GetName())
	assert.Equal(t, "encoded", file.GetPackage())
	require.Len(t, file.GetMessageTypes(), 2)
	assert.Equal(t, "encoded.Second", file.GetMessageTypes()[0].GetFullyQualifiedName())

	// The same text resolves to the same indices the encoder would use.
	idx, err := getMessageIndexFromProtoDefinition(fileDescriptorProtoBase64(t, fd), "encoded.First.Child")
	require.NoError(t, err)
	assert.Equal(t, uint32(1), idx)
}

func TestParseDescriptor_InvalidBase64FallsBackToText(t *testing.T) {
	file, err := protoschema.Parse(singleMessageSchema)
	require.NoError(t, err)
	require.NotNil(t, file)
	require.Len(t, file.GetMessageTypes(), 1)
	assert.Equal(t, "SingleMessage", file.GetMessageTypes()[0].GetFullyQualifiedName())
}

func TestParseDescriptor_ValidBase64InvalidProtoErrors(t *testing.T) {
	t.Run("bytes that are not a FileDescriptorProto", func(t *testing.T) {
		// Field 1, length-delimited, claims 255 bytes but has none.
		encoded := base64.StdEncoding.EncodeToString([]byte{0x0a, 0xff})

		file, err := protoschema.Parse(encoded)
		assert.Nil(t, file)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unmarshal FileDescriptorProto")
		assert.NotContains(t, err.Error(), ".proto text", "must not reach the text parser")
	})

	t.Run("unmarshals but does not link", func(t *testing.T) {
		fd := &descriptorpb.FileDescriptorProto{
			Name:       proto.String("needs_dep.proto"),
			Dependency: []string{"missing_dependency.proto"},
		}

		file, err := protoschema.Parse(fileDescriptorProtoBase64(t, fd))
		assert.Nil(t, file)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "create file descriptor")
		assert.NotContains(t, err.Error(), ".proto text", "must not reach the text parser")
	})
}

func TestMessageIndex_CachedPerDescriptor(t *testing.T) {
	const schema = `syntax = "proto3"; package cached; message Only { string v = 1; }`

	first, err := getMessageIndexFromProtoDefinition(schema, "cached.Only")
	require.NoError(t, err)
	entry1, err := protoschema.Lookup(schema)
	require.NoError(t, err)

	second, err := getMessageIndexFromProtoDefinition(schema, "cached.Only")
	require.NoError(t, err)
	entry2, err := protoschema.Lookup(schema)
	require.NoError(t, err)

	assert.Equal(t, first, second)
	assert.Same(t, entry1, entry2, "the parsed schema must be reused, not parsed again")

	_, err = getMessageIndexFromProtoDefinition(schema, "cached.Missing")
	assert.ErrorIs(t, err, ErrMessageTypeNotFound)
}
