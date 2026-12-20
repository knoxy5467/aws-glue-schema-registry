package gsrserde_test

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/bufbuild/protocompile"
	hambaavro "github.com/hamba/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

// The tests below parse every .proto fixture.

// protoSkipList contains files we intentionally skip. Each entry documents why.
var protoSkipList = map[string]string{
	// Known Java-vs-Go parity gap, NOT a Go parser bug.
	"TestOrderingSyntax3Options.proto": "protocompile, the compiler of these sweeps, rejects php_generic_services, which protobuf-java 3.25.5 still accepts. The library reads the file through internal/protoschema/testdata/javatext/javaserde_TestOrderingSyntax3Options.txt.",
}

func TestSharedFixtures_ProtoParseSweep(t *testing.T) {
	protosDir, err := filepath.Abs(filepath.Join(".", "..", "..", "..", "shared", "test", "protos"))
	require.NoError(t, err, "resolving protos dir")
	_, err = os.Stat(protosDir)
	require.NoError(t, err, "protos directory must exist: %s", protosDir)

	// Only the top-level protos are fixtures. The google/type/ files are imports.
	topLevelProtos, err := filepath.Glob(filepath.Join(protosDir, "*.proto"))
	require.NoError(t, err)
	require.NotEmpty(t, topLevelProtos, "expected top-level .proto fixtures")

	var passed, skipped int
	for _, protoPath := range topLevelProtos {
		basename := filepath.Base(protoPath)
		t.Run("proto/"+basename, func(t *testing.T) {
			if reason, ok := protoSkipList[basename]; ok {
				skipped++
				t.Skipf("skipped: %s", reason)
			}
			compiler := protocompile.Compiler{
				Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{ImportPaths: []string{protosDir}}),
			}
			files, err := compiler.Compile(context.Background(), basename)
			require.NoError(t, err, "protocompile failed for %s", basename)
			require.NotEmpty(t, files, "expected at least one compiled file")
			require.NotNil(t, files[0], "compiled file descriptor must not be nil")
			roundTripProtoDescriptor(t, files[0], basename)
			passed++
		})
	}
	t.Logf("proto parser sweep: %d/%d parsed cleanly, %d skipped", passed, len(topLevelProtos), skipped)
	assert.Equal(t, len(topLevelProtos), passed+skipped, "every fixture either parses or is on the skip list")
}

// roundTripProtoDescriptor marshals a FileDescriptor to binary, unmarshals it,
// re-parses via protodesc.NewFile, and asserts structural equality on message
// names and field counts.
func roundTripProtoDescriptor(t *testing.T, fd protoreflect.FileDescriptor, basename string) {
	t.Helper()

	fdProto := protodesc.ToFileDescriptorProto(fd)
	require.NotNil(t, fdProto, "ToFileDescriptorProto must not return nil")

	b, err := proto.Marshal(fdProto)
	require.NoError(t, err, "marshal FileDescriptorProto for %s", basename)

	var fdProto2 descriptorpb.FileDescriptorProto
	err = proto.Unmarshal(b, &fdProto2)
	require.NoError(t, err, "unmarshal FileDescriptorProto for %s", basename)

	depRegistry := buildDependencyRegistry(t, fd)
	reParsed, err := protodesc.NewFile(&fdProto2, depRegistry)
	require.NoError(t, err, "protodesc.NewFile for %s", basename)

	assertMessageStructure(t, fd, reParsed, basename)
}

// buildDependencyRegistry creates a protoregistry.Files containing all
// transitive imports of fd, so protodesc.NewFile can resolve them.
func buildDependencyRegistry(t *testing.T, fd protoreflect.FileDescriptor) *protoregistry.Files {
	t.Helper()
	reg := new(protoregistry.Files)
	seen := map[string]bool{}
	registerDeps(t, fd, reg, seen)
	return reg
}

func registerDeps(t *testing.T, fd protoreflect.FileDescriptor, reg *protoregistry.Files, seen map[string]bool) {
	t.Helper()
	imports := fd.Imports()
	for i := 0; i < imports.Len(); i++ {
		imp := imports.Get(i).FileDescriptor
		if imp == nil || imp.IsPlaceholder() {
			continue
		}
		path := string(imp.Path())
		if seen[path] {
			continue
		}
		seen[path] = true
		registerDeps(t, imp, reg, seen)
		_ = reg.RegisterFile(imp)
	}
}

// assertMessageStructure checks that two file descriptors have the same
// message type count, message names, and per-message field counts.
func assertMessageStructure(t *testing.T, original, reparsed protoreflect.FileDescriptor, basename string) {
	t.Helper()

	origMsgs := original.Messages()
	repMsgs := reparsed.Messages()
	require.Equal(t, origMsgs.Len(), repMsgs.Len(), "%s: message count mismatch", basename)

	for i := 0; i < origMsgs.Len(); i++ {
		origMsg := origMsgs.Get(i)
		repMsg := repMsgs.Get(i)
		assert.Equal(t, string(origMsg.Name()), string(repMsg.Name()), "%s: message[%d] name mismatch", basename, i)
		assert.Equal(t, origMsg.Fields().Len(), repMsg.Fields().Len(),
			"%s: message[%d] %s field count mismatch", basename, i, origMsg.Name())
	}
}

// The tests below parse every .avsc fixture.

func TestSharedFixtures_AvroParseSweep(t *testing.T) {
	avroDir, err := filepath.Abs(filepath.Join(".", "..", "..", "..", "shared", "test", "avro"))
	require.NoError(t, err, "resolving avro dir")
	_, err = os.Stat(avroDir)
	require.NoError(t, err, "avro directory must exist: %s", avroDir)

	var total, passed, expectedFailures int

	err = filepath.Walk(avroDir, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if info.IsDir() || !strings.HasSuffix(info.Name(), ".avsc") {
			return nil
		}

		rel, relErr := filepath.Rel(avroDir, path)
		if relErr != nil {
			return relErr
		}

		relName := filepath.ToSlash(rel)

		t.Run("avro/"+relName, func(t *testing.T) {
			total++
			data, readErr := os.ReadFile(path)
			require.NoError(t, readErr, "reading %s", relName)

			schemaStr := string(data)
			schema, parseErr := hambaavro.Parse(schemaStr)

			isMalformed := strings.Contains(relName, "negative/malformed/")

			if isMalformed {
				require.Error(t, parseErr, "%s: expected parse error for malformed schema", relName)
				expectedFailures++
				return
			}

			require.NoError(t, parseErr, "%s: schema must parse cleanly", relName)

			canonical := schema.String()
			schema2, parseErr2 := hambaavro.Parse(canonical)
			require.NoError(t, parseErr2, "%s: re-parse of canonical form failed", relName)

			fp1 := schema.Fingerprint()
			fp2 := schema2.Fingerprint()
			assert.Equal(t, fp1, fp2, "%s: fingerprint mismatch after round-trip", relName)
			passed++
		})

		return nil
	})
	require.NoError(t, err, "walking avro directory")

	t.Logf("avro parser sweep: %d/%d parsed cleanly, %d in negative/malformed/ failed as expected",
		passed, total, expectedFailures)
}

// The tests below run every fixture through the library and back.

// sampleValues holds a value for each scalar kind except enums.
var sampleValues = map[protoreflect.Kind]any{
	protoreflect.StringKind: "v", protoreflect.BytesKind: []byte{1, 2}, protoreflect.BoolKind: true,
	protoreflect.FloatKind: float32(1.5), protoreflect.DoubleKind: 1.5,
	protoreflect.Int32Kind: int32(-7), protoreflect.Sint32Kind: int32(-7), protoreflect.Sfixed32Kind: int32(-7),
	protoreflect.Int64Kind: int64(-7), protoreflect.Sint64Kind: int64(-7), protoreflect.Sfixed64Kind: int64(-7),
	protoreflect.Uint32Kind: uint32(7), protoreflect.Fixed32Kind: uint32(7),
	protoreflect.Uint64Kind: uint64(7), protoreflect.Fixed64Kind: uint64(7),
}

// fill sets every field that a fixture can reach. That covers scalars, enums,
// nested messages, one element of each list, one entry of each map and one
// member of each oneof. A oneof takes a message member while depth allows.
// Recursion stops at depth zero. Required messages are the exception, so
// recursive types still end.
func fill(msg protoreflect.Message, depth int) {
	for i := 0; i < msg.Descriptor().Fields().Len(); i++ {
		fd, elem := msg.Descriptor().Fields().Get(i), msg.Descriptor().Fields().Get(i)
		if o := fd.ContainingOneof(); o != nil && !o.IsSynthetic() && fd != oneofMember(o, depth) {
			continue
		}
		if fd.IsMap() {
			elem = fd.MapValue()
		}
		if elem.Message() != nil && depth <= 0 && fd.Cardinality() != protoreflect.Required {
			continue
		}
		switch {
		case fd.IsList():
			list := msg.Mutable(fd).List()
			list.Append(sample(list.NewElement(), fd, depth))
		case fd.IsMap():
			entries := msg.Mutable(fd).Map()
			entries.Set(sample(protoreflect.Value{}, fd.MapKey(), 0).MapKey(), sample(entries.NewValue(), elem, depth))
		default:
			msg.Set(fd, sample(msg.NewField(fd), fd, depth))
		}
	}
}

// oneofMember picks the member of o that fill sets.
func oneofMember(o protoreflect.OneofDescriptor, depth int) protoreflect.FieldDescriptor {
	for i := 0; i < o.Fields().Len(); i++ {
		if (o.Fields().Get(i).Message() != nil) == (depth > 0) {
			return o.Fields().Get(i)
		}
	}
	return o.Fields().Get(0)
}

// sample returns a value of fd. cur is a fresh message when fd is a message.
func sample(cur protoreflect.Value, fd protoreflect.FieldDescriptor, depth int) protoreflect.Value {
	switch {
	case fd.Message() != nil:
		fill(cur.Message(), depth-1)
		return cur
	case fd.Enum() != nil:
		return protoreflect.ValueOfEnum(fd.Enum().Values().Get(fd.Enum().Values().Len() - 1).Number())
	}
	return protoreflect.ValueOf(sampleValues[fd.Kind()])
}

// messageNames lists the full names of every message of a file, nested and
// map entry messages included, sorted as Java numbers them.
func messageNames(ms protoreflect.MessageDescriptors) (names []string) {
	for i := 0; i < ms.Len(); i++ {
		names = append(append(names, string(ms.Get(i).FullName())), messageNames(ms.Get(i).Messages())...)
	}
	sort.Strings(names)
	return names
}

// TestSharedFixtures_ProtoRoundTrip sends a message of each top-level type of
// each fixture through Serialize and Deserialize. A fresh fake serves the
// schema back in two encodings. One is the text that Serialize registered.
// The other is the base64 of a descriptor that protocompile builds.
// Deserialize builds its own descriptors, so the original is not proto.Equal
// to the result as it is. The oracle is the original written as text, which
// names fields and so does not depend on wire kinds. It is read into a
// message of the result's descriptor and compared with proto.Equal.
func TestSharedFixtures_ProtoRoundTrip(t *testing.T) {
	protosDir, err := filepath.Abs(filepath.Join(".", "..", "..", "..", "shared", "test", "protos"))
	require.NoError(t, err)
	paths, err := filepath.Glob(filepath.Join(protosDir, "*.proto"))
	require.NoError(t, err)
	require.NotEmpty(t, paths, "expected top-level .proto fixtures")
	compiler := protocompile.Compiler{Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{ImportPaths: []string{protosDir}})}

	for _, path := range paths {
		rel := filepath.Base(path)
		if reason, skip := protoSkipList[rel]; skip {
			t.Run(rel, func(t *testing.T) { t.Skipf("skipped: %s", reason) })
			continue
		}
		files, err := compiler.Compile(context.Background(), rel)
		require.NoError(t, err, rel)
		descriptor, err := proto.Marshal(protodesc.ToFileDescriptorProto(files[0]))
		require.NoError(t, err, rel)
		names := messageNames(files[0].Messages())

		for i := 0; i < files[0].Messages().Len(); i++ {
			md := files[0].Messages().Get(i)
			for _, encoding := range []string{"text", "base64"} {
				t.Run(rel+"/"+string(md.FullName())+"/"+encoding, func(t *testing.T) {
					msg := dynamicpb.NewMessage(md)
					fill(msg, 4)
					want, err := proto.Marshal(msg)
					require.NoError(t, err)

					var registered string
					register := &gluefake.Scripted{OnGetSchemaByDefinition: func(in *glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error) {
						registered = aws.ToString(in.SchemaDefinition)
						return gluefake.ServesVersion(contractVersionID)(in)
					}}
					out, err := newContractSerializer(t, common.DataFormatProtobuf, register).Serialize("topic", msg)
					require.NoError(t, err)
					body := wire.Parse(t, out).Body
					index, n := protowire.ConsumeVarint(body)
					require.GreaterOrEqual(t, n, 0, "frame body starts with the message index")
					assert.Equal(t, uint64(sort.SearchStrings(names, string(md.FullName()))), index, "message index")
					assert.Len(t, body[n:], len(want), "frame body ends with the message")

					served := registered
					if encoding == "base64" {
						served = base64.StdEncoding.EncodeToString(descriptor)
					}
					fetch := fetches(types.DataFormatProtobuf, served)
					got, err := newContractDeserializer(t, testkit.Config(common.DataFormatProtobuf, nil), fetch).Deserialize("topic", out)
					require.NoError(t, err)
					gotMsg, ok := got.(proto.Message)
					require.True(t, ok, "result is %T", got)
					assert.Equal(t, md.FullName(), gotMsg.ProtoReflect().Descriptor().FullName())

					text, err := prototext.Marshal(msg)
					require.NoError(t, err)
					original := dynamicpb.NewMessage(gotMsg.ProtoReflect().Descriptor())
					require.NoError(t, prototext.Unmarshal(text, original))
					assert.True(t, proto.Equal(original, gotMsg), "result:\n%s\noriginal:\n%s", prototext.Format(gotMsg), text)
					assert.Equal(t, 1, fetch.Count("GetSchemaVersion"), "one registry lookup per row")
				})
			}
		}
	}
}
