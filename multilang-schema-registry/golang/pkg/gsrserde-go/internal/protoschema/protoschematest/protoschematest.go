//lint:file-ignore SA1019 The fixtures parse proto text with jhump, as protoschema does.

// Package protoschematest holds protobuf schema fixtures for the tests of
// protoschema, core and the protobuf serde packages. It does not import
// protoschema, so the in-package tests of protoschema can use it.
package protoschematest

import (
	"encoding/base64"
	"fmt"
	"testing"

	"github.com/jhump/protoreflect/desc/protoparse"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

// NestedSchema is the example from the Java MessageIndexFinder
// documentation. Its sorted message names are NestedNames.
const NestedSchema = `syntax = "proto3";
message B {
  message C {}
  message A {
    message D {}
  }
}
`

// NestedNames are the full names of NestedSchema in index order.
var NestedNames = []string{"B", "B.A", "B.A.D", "B.C"}

// RichProto2 covers proto2 features, a map, a oneof, a nested message and an
// import of a well-known type.
const RichProto2 = `syntax = "proto2";
package rich;
import "google/protobuf/timestamp.proto";
enum Kind { UNKNOWN = 0; BIG = 1; }
message Outer {
  required int64 id = 1;
  optional string name = 2 [default = "anon"];
  repeated int32 values = 3 [packed = true];
  optional Kind kind = 4;
  optional google.protobuf.Timestamp at = 5;
  map<string, int32> counts = 6;
  oneof pick {
    string a = 7;
    bytes b = 8;
  }
  message Inner { optional bool flag = 1; }
  optional Inner inner = 9;
}
`

// RichProto3 covers proto3 optional, repeated and a recursive map.
const RichProto3 = `syntax = "proto3";
package rich3;
message Item {
  string id = 1;
  optional int32 qty = 2;
  repeated string tags = 3;
  map<int32, Item> children = 4;
}
`

// SchemaWithName returns a one-message schema in package p<n>. Different n
// give different texts with the same shape.
func SchemaWithName(n int) string {
	return fmt.Sprintf(`syntax = "proto3"; package p%d; message M { string v = 1; }`, n)
}

// SimpleMessage returns a one-line proto3 schema with one message that has
// one string field.
func SimpleMessage(name string) string {
	return fmt.Sprintf(`syntax = "proto3"; message %s { string v = 1; }`, name)
}

// ImportingFile returns a proto3 file uses_import.proto in package uses. Its
// message Holder has one message field of typeName, which needs a leading
// dot, and the file depends on importPath.
func ImportingFile(importPath, typeName string) *descriptorpb.FileDescriptorProto {
	return importingFile(importPath, typeName, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE)
}

func importingFile(importPath, typeName string, typ descriptorpb.FieldDescriptorProto_Type) *descriptorpb.FileDescriptorProto {
	field := &descriptorpb.FieldDescriptorProto{
		Name:     proto.String("value"),
		Number:   proto.Int32(1),
		Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
		Type:     typ.Enum(),
		JsonName: proto.String("value"),
	}
	if typeName != "" {
		field.TypeName = proto.String(typeName)
	}
	return &descriptorpb.FileDescriptorProto{
		Name:        proto.String("uses_import.proto"),
		Package:     proto.String("uses"),
		Syntax:      proto.String("proto3"),
		Dependency:  []string{importPath},
		MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("Holder"), Field: []*descriptorpb.FieldDescriptorProto{field}}},
	}
}

// EncodeFile returns the base64 text of a marshalled file descriptor, the
// form the Java client registers.
func EncodeFile(t testing.TB, fd *descriptorpb.FileDescriptorProto) string {
	t.Helper()
	data, err := proto.Marshal(fd)
	if err != nil {
		t.Fatalf("protoschematest.EncodeFile: %v", err)
	}
	return base64.StdEncoding.EncodeToString(data)
}

// Base64Of parses .proto text and returns EncodeFile of its descriptor. The
// text may import only the protobuf well-known types.
func Base64Of(t testing.TB, text string) string {
	t.Helper()
	parser := protoparse.Parser{Accessor: protoparse.FileContentsFromMap(map[string]string{"schema.proto": text})}
	files, err := parser.ParseFiles("schema.proto")
	if err != nil {
		t.Fatalf("protoschematest.Base64Of: %v", err)
	}
	return EncodeFile(t, files[0].AsFileDescriptorProto())
}
