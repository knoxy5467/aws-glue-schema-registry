package protobuf

import (
	"strconv"
	"strings"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema"
)

// javaSchemaText prints a file as the Java serializer registers it. Java
// converts the descriptor with FileDescriptorUtils.fileDescriptorToProtoFile
// and prints it with Wire 7.0.1 ProtoFileElement.toSchema, minus the Wire
// header. Only the elements and options that conversion keeps are printed.
func javaSchemaText(file *descriptorpb.FileDescriptorProto) string {
	proto3 := file.GetSyntax() == "proto3"
	var b strings.Builder
	if file.GetSyntax() == "proto2" || proto3 {
		b.WriteString("\nsyntax = \"" + file.GetSyntax() + "\";\n")
	}
	if file.GetPackage() != "" {
		b.WriteString("\npackage " + file.GetPackage() + ";\n")
	}
	if len(file.GetDependency()) > 0 {
		public := map[int32]bool{}
		for _, i := range file.GetPublicDependency() {
			public[i] = true
		}
		b.WriteString("\n")
		for i, dep := range file.GetDependency() {
			if !public[int32(i)] {
				b.WriteString("import \"" + dep + "\";\n")
			}
		}
		for i, dep := range file.GetDependency() {
			if public[int32(i)] {
				b.WriteString("import public \"" + dep + "\";\n")
			}
		}
	}
	if options := javaFileOptions(file.GetOptions()); len(options) > 0 {
		b.WriteString("\n")
		for _, o := range options {
			b.WriteString(o.declaration())
		}
	}
	for _, m := range file.GetMessageType() {
		b.WriteString("\n" + javaMessage(proto3, m))
	}
	for _, e := range file.GetEnumType() {
		b.WriteString("\n" + javaEnum(e))
	}
	for _, s := range file.GetService() {
		b.WriteString("\n" + javaService(s))
	}
	// Java strips the Wire header together with the blank line after it.
	return strings.TrimPrefix(b.String(), "\n")
}

// wireOption is an option as Wire prints it. Java never sets the
// parenthesized flag, so extension names print bare.
type wireOption struct {
	name, value string
	quoted      bool
}

func (o wireOption) String() string {
	if o.quoted {
		return o.name + " = \"" + wireEscape(o.value) + "\""
	}
	return o.name + " = " + o.value
}

func (o wireOption) declaration() string { return "option " + o.String() + ";\n" }

// wireEscape escapes a quoted option value as Wire OptionElement does.
func wireEscape(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '"':
			b.WriteString(`\"`)
		case '\'':
			b.WriteString(`\'`)
		case '\\':
			b.WriteString(`\\`)
		case '\b':
			b.WriteString(`\b`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		case '\a':
			b.WriteString(`\a`)
		case '\f':
			b.WriteString(`\f`)
		case '\v':
			b.WriteString(`\v`)
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// indented prefixes every line of s with two spaces, as Wire appendIndented
// does. Blank lines get the prefix too.
func indented(s string) string {
	lines := strings.Split(s, "\n")
	if lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	var b strings.Builder
	for _, line := range lines {
		b.WriteString("  " + line + "\n")
	}
	return b.String()
}

func stringOption(name string, value *string) []wireOption {
	if value == nil {
		return nil
	}
	return []wireOption{{name: name, value: *value, quoted: true}}
}

func boolOption(name string, value *bool) []wireOption {
	if value == nil {
		return nil
	}
	return []wireOption{{name: name, value: strconv.FormatBool(*value)}}
}

// enumOption returns the option for an enum value that is set.
func enumOption[E interface{ String() string }](name string, value *E) []wireOption {
	if value == nil {
		return nil
	}
	return []wireOption{{name: name, value: (*value).String()}}
}

// javaFileOptions lists the file options Java keeps, in its order.
func javaFileOptions(o *descriptorpb.FileOptions) []wireOption {
	if o == nil {
		return nil
	}
	var options []wireOption
	options = append(options, stringOption("java_package", o.JavaPackage)...)
	options = append(options, stringOption("java_outer_classname", o.JavaOuterClassname)...)
	options = append(options, boolOption("java_multiple_files", o.JavaMultipleFiles)...)
	options = append(options, boolOption("java_generic_services", o.JavaGenericServices)...)
	options = append(options, boolOption("java_string_check_utf8", o.JavaStringCheckUtf8)...)
	options = append(options, boolOption("cc_generic_services", o.CcGenericServices)...)
	options = append(options, boolOption("cc_enable_arenas", o.CcEnableArenas)...)
	options = append(options, stringOption("csharp_namespace", o.CsharpNamespace)...)
	options = append(options, stringOption("go_package", o.GoPackage)...)
	options = append(options, stringOption("objc_class_prefix", o.ObjcClassPrefix)...)
	options = append(options, stringOption("php_class_prefix", o.PhpClassPrefix)...)
	options = append(options, boolOption("php_generic_services", optionBool(o, protoschema.PHPGenericServicesField))...)
	options = append(options, stringOption("php_metadata_namespace", o.PhpMetadataNamespace)...)
	options = append(options, stringOption("php_namespace", o.PhpNamespace)...)
	options = append(options, boolOption("py_generic_services", o.PyGenericServices)...)
	options = append(options, stringOption("ruby_package", o.RubyPackage)...)
	options = append(options, stringOption("swift_prefix", o.SwiftPrefix)...)
	options = append(options, enumOption("optimize_for", o.OptimizeFor)...)
	return options
}

// maxTag is the largest field number. Wire prints a range that reaches it
// as "max".
const maxTag = 536870911

func javaRange(start, end int32) string {
	last := end - 1
	if last >= maxTag {
		return strconv.Itoa(int(start)) + " to max"
	}
	return strconv.Itoa(int(start)) + " to " + strconv.Itoa(int(last))
}

func javaMessage(proto3 bool, m *descriptorpb.DescriptorProto) string {
	var b strings.Builder
	b.WriteString("message " + m.GetName() + " {")

	var reserved []string
	for _, name := range m.GetReservedName() {
		reserved = append(reserved, "reserved \""+name+"\";\n")
	}
	for _, r := range m.GetReservedRange() {
		reserved = append(reserved, "reserved "+javaRange(r.GetStart(), r.GetEnd())+";\n")
	}
	if len(reserved) > 0 {
		b.WriteString("\n")
		for _, r := range reserved {
			b.WriteString(indented(r))
		}
	}

	var options []wireOption
	if mo := m.GetOptions(); mo != nil {
		options = append(options, boolOption("map_entry", mo.MapEntry)...)
		options = append(options, boolOption("no_standard_descriptor_accessor", mo.NoStandardDescriptorAccessor)...)
	}
	if len(options) > 0 {
		b.WriteString("\n")
		for _, o := range options {
			b.WriteString(indented(o.declaration()))
		}
	}

	// Plain fields come first and proto3 optional fields after them. Fields
	// of a real oneof print inside it.
	oneofs := make([][]*descriptorpb.FieldDescriptorProto, len(m.GetOneofDecl()))
	var fields, optionals []*descriptorpb.FieldDescriptorProto
	for _, f := range m.GetField() {
		switch {
		case f.GetProto3Optional():
			optionals = append(optionals, f)
		case f.OneofIndex != nil && int(f.GetOneofIndex()) < len(oneofs):
			oneofs[f.GetOneofIndex()] = append(oneofs[f.GetOneofIndex()], f)
		default:
			fields = append(fields, f)
		}
	}
	for _, f := range append(fields, optionals...) {
		b.WriteString("\n" + indented(javaField(proto3, f, false)))
	}
	for i, members := range oneofs {
		if len(members) == 0 {
			continue
		}
		var oneof strings.Builder
		oneof.WriteString("oneof " + m.GetOneofDecl()[i].GetName() + " {\n")
		for _, f := range members {
			oneof.WriteString(indented(javaField(proto3, f, true)))
		}
		oneof.WriteString("}\n")
		b.WriteString("\n" + indented(oneof.String()))
	}

	if len(m.GetExtensionRange()) > 0 {
		b.WriteString("\n")
		for _, r := range m.GetExtensionRange() {
			b.WriteString(indented("extensions " + javaRange(r.GetStart(), r.GetEnd()) + ";\n"))
		}
	}
	for _, nested := range m.GetNestedType() {
		b.WriteString("\n" + indented(javaMessage(proto3, nested)))
	}
	for _, nested := range m.GetEnumType() {
		b.WriteString("\n" + indented(javaEnum(nested)))
	}
	b.WriteString("}\n")
	return b.String()
}

// Field numbers of metadata_key and metadata_value in metadata/metadata.proto.
const (
	metadataKeyField   = 50001
	metadataValueField = 50002
)

func javaField(proto3 bool, f *descriptorpb.FieldDescriptorProto, inOneof bool) string {
	var label string
	if !inOneof {
		switch f.GetLabel() {
		case descriptorpb.FieldDescriptorProto_LABEL_REQUIRED:
			if !proto3 {
				label = "required "
			}
		case descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL:
			if !proto3 || f.GetProto3Optional() {
				label = "optional "
			}
		case descriptorpb.FieldDescriptorProto_LABEL_REPEATED:
			label = "repeated "
		}
	}
	typ := f.GetTypeName()
	if f.TypeName == nil {
		typ = strings.ToLower(strings.TrimPrefix(f.GetType().String(), "TYPE_"))
	}

	o := f.GetOptions()
	var options []wireOption
	if o != nil {
		options = append(options, boolOption("packed", o.Packed)...)
	}
	if f.JsonName != nil && f.GetJsonName() != javaDefaultJSONName(f.GetName()) {
		options = append(options, stringOption("json_name", f.JsonName)...)
	}
	if o != nil {
		options = append(options, boolOption("deprecated", o.Deprecated)...)
		options = append(options, enumOption("ctype", o.Ctype)...)
		options = append(options, enumOption("jstype", o.Jstype)...)
		options = append(options, stringOption("metadata.metadata_key", optionString(o, metadataKeyField))...)
		options = append(options, stringOption("metadata.metadata_value", optionString(o, metadataValueField))...)
	}
	if f.DefaultValue != nil {
		options = append(options, wireOption{name: "default", value: f.GetDefaultValue(), quoted: defaultIsQuoted(typ)})
	}

	s := label + typ + " " + f.GetName() + " = " + strconv.Itoa(int(f.GetNumber()))
	switch len(options) {
	case 0:
	case 1:
		s += " [" + options[0].String() + "]"
	default:
		s += " [\n"
		for i, opt := range options {
			line := opt.String()
			if i < len(options)-1 {
				line += ","
			}
			s += indented(line)
		}
		s += "]"
	}
	return s + ";\n"
}

// defaultIsQuoted reports whether Wire quotes the default of a field type.
// Wire looks at the simple type name. Only string is quoted; bytes, bool,
// numbers and enums print bare.
func defaultIsQuoted(typ string) bool {
	return typ[strings.LastIndex(typ, ".")+1:] == "string"
}

// lastOptionField returns the value bytes of the last occurrence of a field in
// the options, whether or not the field is known to the program. The Go
// descriptor types do not model every field Java reads, and the ones they do
// not model stay in the message as unknown bytes.
func lastOptionField(o proto.Message, number protowire.Number, wireType protowire.Type) []byte {
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(o)
	if err != nil {
		return nil
	}
	var value []byte
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return value
		}
		data = data[n:]
		m := protowire.ConsumeFieldValue(num, typ, data)
		if m < 0 {
			return value
		}
		if num == number && typ == wireType {
			value = data[:m]
		}
		data = data[m:]
	}
	return value
}

// optionString returns the last string value of an extension field in the
// options, whether or not the extension type is linked into the program.
func optionString(o proto.Message, number protowire.Number) *string {
	raw := lastOptionField(o, number, protowire.BytesType)
	if raw == nil {
		return nil
	}
	v, n := protowire.ConsumeBytes(raw)
	if n < 0 {
		return nil
	}
	s := string(v)
	return &s
}

// optionBool returns the last value of a bool field in the options.
func optionBool(o proto.Message, number protowire.Number) *bool {
	raw := lastOptionField(o, number, protowire.VarintType)
	if raw == nil {
		return nil
	}
	v, n := protowire.ConsumeVarint(raw)
	if n < 0 {
		return nil
	}
	b := v != 0
	return &b
}

// javaDefaultJSONName is Java's camel-case JSON name for a field. Java throws on
// an empty part between two underscores, where Go skips the part.
func javaDefaultJSONName(name string) string {
	parts := strings.Split(name, "_")
	// String.split drops trailing empty parts.
	for len(parts) > 0 && parts[len(parts)-1] == "" {
		parts = parts[:len(parts)-1]
	}
	if len(parts) == 0 {
		return ""
	}
	out := parts[0]
	for _, part := range parts[1:] {
		if part != "" {
			out += strings.ToUpper(part[:1]) + part[1:]
		}
	}
	return out
}

func javaEnum(e *descriptorpb.EnumDescriptorProto) string {
	var b strings.Builder
	b.WriteString("enum " + e.GetName() + " {")
	var options []wireOption
	if eo := e.GetOptions(); eo != nil {
		options = boolOption("allow_alias", eo.AllowAlias)
	}
	if len(e.GetReservedName()) > 0 {
		b.WriteString("\n")
		for _, name := range e.GetReservedName() {
			b.WriteString(indented("reserved \"" + name + "\";\n"))
		}
	} else if len(options) > 0 || len(e.GetValue()) > 0 {
		b.WriteString("\n")
	}
	for _, o := range options {
		b.WriteString(indented(o.declaration()))
	}
	for _, v := range e.GetValue() {
		b.WriteString(indented(v.GetName() + " = " + strconv.Itoa(int(v.GetNumber())) + ";\n"))
	}
	b.WriteString("}\n")
	return b.String()
}

func javaService(s *descriptorpb.ServiceDescriptorProto) string {
	var b strings.Builder
	b.WriteString("service " + s.GetName() + " {")
	if so := s.GetOptions(); so != nil && so.Deprecated != nil {
		b.WriteString("\n" + indented(boolOption("deprecated", so.Deprecated)[0].declaration()))
	}
	if len(s.GetMethod()) > 0 {
		b.WriteString("\n")
		for _, m := range s.GetMethod() {
			b.WriteString(indented(javaRPC(m)))
		}
	}
	b.WriteString("}\n")
	return b.String()
}

func javaRPC(m *descriptorpb.MethodDescriptorProto) string {
	stream := func(on bool) string {
		if on {
			return "stream "
		}
		return ""
	}
	s := "rpc " + m.GetName() + " (" + stream(m.GetClientStreaming()) + m.GetInputType() +
		") returns (" + stream(m.GetServerStreaming()) + m.GetOutputType() + ")"
	var options []wireOption
	if mo := m.GetOptions(); mo != nil {
		options = append(options, boolOption("deprecated", mo.Deprecated)...)
		options = append(options, enumOption("idempotency_level", mo.IdempotencyLevel)...)
	}
	if len(options) > 0 {
		s += " {\n"
		for _, o := range options {
			s += indented(o.declaration())
		}
		s += "}"
	}
	return s + ";\n"
}
