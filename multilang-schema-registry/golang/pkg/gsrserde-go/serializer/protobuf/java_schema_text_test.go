package protobuf

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema"
)

func TestJavaDefaultJSONName(t *testing.T) {
	tests := map[string]string{
		"name":            "name",
		"snake_case_name": "snakeCaseName",
		"_leading":        "Leading",
		"trailing_":       "trailing",
		"double__under":   "doubleUnder",
		"x_1y":            "x1y",
	}
	for in, want := range tests {
		t.Run(in, func(t *testing.T) {
			assert.Equal(t, want, javaDefaultJSONName(in), in)
		})
	}
}

func TestWireEscape(t *testing.T) {
	assert.Equal(t, `a\"b\'c\\d\b\n\r\t\a\f\vé`, wireEscape("a\"b'c\\d\b\n\r\t\a\f\vé"))
}

// A file without options, json names or a package still prints.
func TestJavaSchemaText_BareFile(t *testing.T) {
	file := &descriptorpb.FileDescriptorProto{
		Name:       proto.String("bare.proto"),
		Dependency: []string{"acme/custom.proto"},
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("M"),
			Field: []*descriptorpb.FieldDescriptorProto{{
				Name:     proto.String("c"),
				Number:   proto.Int32(1),
				Label:    descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
				TypeName: proto.String(".acme.Custom"),
			}},
		}},
		EnumType: []*descriptorpb.EnumDescriptorProto{{Name: proto.String("E")}},
		Service:  []*descriptorpb.ServiceDescriptorProto{{Name: proto.String("S")}},
	}
	assert.Equal(t, "import \"acme/custom.proto\";\n\nmessage M {\n  optional .acme.Custom c = 1;\n}\n\n"+
		"enum E {}\n\nservice S {}\n", javaSchemaText(file))
}

// php_generic_services is unknown to the Go options type. Java prints it even
// when it is false.
func TestJavaSchemaText_PhpGenericServicesFromUnknownBytes(t *testing.T) {
	options := &descriptorpb.FileOptions{PhpClassPrefix: proto.String("P"), PhpNamespace: proto.String("N")}
	options.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, protoschema.PHPGenericServicesField, protowire.VarintType), 0))
	file := &descriptorpb.FileDescriptorProto{Name: proto.String("f.proto"), Options: options}
	assert.Equal(t, "option php_class_prefix = \"P\";\noption php_generic_services = false;\noption php_namespace = \"N\";\n",
		strings.TrimPrefix(javaSchemaText(file), "\n"))
}

// The Java text of the elements a file can hold besides plain messages: enums,
// services, field options, oneofs, reserved names and ranges, and extension
// ranges. Each row is a whole file and its expected text, written out by hand
// from the Wire 7 layout.
func TestJavaSchemaText_Elements(t *testing.T) {
	str := proto.String
	i32 := proto.Int32
	yes := proto.Bool(true)
	optional := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()
	repeated := descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
	stringType := descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
	int32Type := descriptorpb.FieldDescriptorProto_TYPE_INT32.Enum()

	// The two metadata options are extensions that the program does not link.
	// They arrive as unknown bytes of the options message.
	metadataOptions := func(key, value string) *descriptorpb.FieldOptions {
		o := &descriptorpb.FieldOptions{}
		var raw []byte
		raw = protowire.AppendTag(raw, metadataKeyField, protowire.BytesType)
		raw = protowire.AppendString(raw, key)
		raw = protowire.AppendTag(raw, metadataValueField, protowire.BytesType)
		raw = protowire.AppendString(raw, value)
		o.ProtoReflect().SetUnknown(raw)
		return o
	}
	file := func(syntax string, messages []*descriptorpb.DescriptorProto, enums []*descriptorpb.EnumDescriptorProto, services []*descriptorpb.ServiceDescriptorProto) *descriptorpb.FileDescriptorProto {
		return &descriptorpb.FileDescriptorProto{Name: str("f.proto"), Syntax: str(syntax), MessageType: messages, EnumType: enums, Service: services}
	}

	tests := []struct {
		name string
		in   *descriptorpb.FileDescriptorProto
		want string
	}{
		{
			"enum/alias-option-and-values",
			file("proto3", nil, []*descriptorpb.EnumDescriptorProto{{
				Name:    str("E"),
				Options: &descriptorpb.EnumOptions{AllowAlias: yes},
				Value: []*descriptorpb.EnumValueDescriptorProto{
					{Name: str("A"), Number: i32(0)},
					{Name: str("B"), Number: i32(1)},
				},
			}}, nil),
			"syntax = \"proto3\";\n\nenum E {\n  option allow_alias = true;\n  A = 0;\n  B = 1;\n}\n",
		},
		{
			"enum/reserved-name",
			file("proto3", nil, []*descriptorpb.EnumDescriptorProto{{
				Name:         str("E"),
				ReservedName: []string{"OLD"},
				Value:        []*descriptorpb.EnumValueDescriptorProto{{Name: str("A"), Number: i32(0)}},
			}}, nil),
			"syntax = \"proto3\";\n\nenum E {\n  reserved \"OLD\";\n  A = 0;\n}\n",
		},
		{
			"enum/nested-in-message",
			file("proto3", []*descriptorpb.DescriptorProto{{
				Name: str("M"),
				EnumType: []*descriptorpb.EnumDescriptorProto{{
					Name:  str("Kind"),
					Value: []*descriptorpb.EnumValueDescriptorProto{{Name: str("NONE"), Number: i32(0)}},
				}},
			}}, nil, nil),
			"syntax = \"proto3\";\n\nmessage M {\n  enum Kind {\n    NONE = 0;\n  }\n}\n",
		},
		{
			"service/deprecated-and-two-rpcs",
			file("proto3", nil, nil, []*descriptorpb.ServiceDescriptorProto{{
				Name:    str("S"),
				Options: &descriptorpb.ServiceOptions{Deprecated: yes},
				Method: []*descriptorpb.MethodDescriptorProto{
					{Name: str("Plain"), InputType: str(".a.Req"), OutputType: str(".a.Resp"), Options: &descriptorpb.MethodOptions{}},
					{
						Name: str("Both"), InputType: str(".a.Req"), OutputType: str(".a.Resp"),
						ClientStreaming: yes, ServerStreaming: yes,
						Options: &descriptorpb.MethodOptions{
							Deprecated:       yes,
							IdempotencyLevel: descriptorpb.MethodOptions_NO_SIDE_EFFECTS.Enum(),
						},
					},
				},
			}}),
			"syntax = \"proto3\";\n\nservice S {\n  option deprecated = true;\n\n" +
				"  rpc Plain (.a.Req) returns (.a.Resp);\n" +
				"  rpc Both (stream .a.Req) returns (stream .a.Resp) {\n" +
				"    option deprecated = true;\n" +
				"    option idempotency_level = NO_SIDE_EFFECTS;\n" +
				"  };\n}\n",
		},
		{
			"service/only-client-streaming",
			file("proto3", nil, nil, []*descriptorpb.ServiceDescriptorProto{{
				Name:   str("S"),
				Method: []*descriptorpb.MethodDescriptorProto{{Name: str("Up"), InputType: str(".a.Req"), OutputType: str(".a.Resp"), ClientStreaming: yes}},
			}}),
			"syntax = \"proto3\";\n\nservice S {\n  rpc Up (stream .a.Req) returns (.a.Resp);\n}\n",
		},
		{
			"field/json-name-default-and-metadata-options",
			file("proto2", []*descriptorpb.DescriptorProto{{
				Name: str("M"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{Name: str("a_b"), Number: i32(1), Label: optional, Type: stringType, JsonName: str("custom"), DefaultValue: str("x\"y")},
					{Name: str("n"), Number: i32(2), Label: optional, Type: int32Type, DefaultValue: str("7"), Options: metadataOptions("k", "v")},
				},
			}}, nil, nil),
			"syntax = \"proto2\";\n\nmessage M {\n" +
				"  optional string a_b = 1 [\n    json_name = \"custom\",\n    default = \"x\\\"y\"\n  ];\n\n" +
				"  optional int32 n = 2 [\n    metadata.metadata_key = \"k\",\n    metadata.metadata_value = \"v\",\n    default = 7\n  ];\n}\n",
		},
		{
			"message/reserved-extensions-oneof-and-proto3-optional",
			file("proto3", []*descriptorpb.DescriptorProto{{
				Name:          str("M"),
				ReservedName:  []string{"gone"},
				ReservedRange: []*descriptorpb.DescriptorProto_ReservedRange{{Start: i32(5), End: i32(6)}, {Start: i32(10), End: i32(536870912)}},
				Field: []*descriptorpb.FieldDescriptorProto{
					{Name: str("opt"), Number: i32(1), Label: optional, Type: int32Type, Proto3Optional: yes, OneofIndex: i32(1)},
					{Name: str("plain"), Number: i32(2), Label: repeated, Type: int32Type},
					{Name: str("left"), Number: i32(3), Label: optional, Type: int32Type, OneofIndex: i32(0)},
				},
				OneofDecl:      []*descriptorpb.OneofDescriptorProto{{Name: str("pick")}, {Name: str("_opt")}},
				ExtensionRange: []*descriptorpb.DescriptorProto_ExtensionRange{{Start: i32(100), End: i32(200)}},
			}}, nil, nil),
			"syntax = \"proto3\";\n\nmessage M {\n" +
				"  reserved \"gone\";\n  reserved 5 to 5;\n  reserved 10 to max;\n\n" +
				"  repeated int32 plain = 2;\n\n  optional int32 opt = 1;\n\n" +
				"  oneof pick {\n    int32 left = 3;\n  }\n\n" +
				"  extensions 100 to 199;\n}\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, javaSchemaText(tc.in))
		})
	}
}
