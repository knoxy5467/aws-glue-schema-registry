package protoschematest

import (
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

// ImportCase is one file that a schema may import, with a type it defines.
type ImportCase struct {
	// Path is the import path.
	Path string
	// TypeName is the full name of a type in the file, without a leading
	// dot. It is empty for files that only add options.
	TypeName string
	// IsEnum says that TypeName is an enum.
	IsEnum bool
	// Option is the field option that a text schema uses for a file that only
	// adds options, such as `(metadata.metadata_key) = "k"`.
	Option string
}

// SupportedImports lists every import the library accepts. The first 27
// rows are the files the Java library links each schema against, in the
// Java order. The last row is the Wire extensions file.
var SupportedImports = []ImportCase{
	{Path: "google/protobuf/api.proto", TypeName: "google.protobuf.Api"},
	{Path: "google/protobuf/field_mask.proto", TypeName: "google.protobuf.FieldMask"},
	{Path: "google/protobuf/source_context.proto", TypeName: "google.protobuf.SourceContext"},
	{Path: "google/protobuf/struct.proto", TypeName: "google.protobuf.Struct"},
	{Path: "google/protobuf/type.proto", TypeName: "google.protobuf.Type"},
	{Path: "google/protobuf/timestamp.proto", TypeName: "google.protobuf.Timestamp"},
	{Path: "google/protobuf/wrappers.proto", TypeName: "google.protobuf.StringValue"},
	{Path: "google/protobuf/any.proto", TypeName: "google.protobuf.Any"},
	{Path: "google/protobuf/empty.proto", TypeName: "google.protobuf.Empty"},
	{Path: "google/protobuf/duration.proto", TypeName: "google.protobuf.Duration"},
	{Path: "google/type/timeofday.proto", TypeName: "google.type.TimeOfDay"},
	{Path: "google/type/date.proto", TypeName: "google.type.Date"},
	{Path: "google/type/calendar_period.proto", TypeName: "google.type.CalendarPeriod", IsEnum: true},
	{Path: "google/type/color.proto", TypeName: "google.type.Color"},
	{Path: "google/type/dayofweek.proto", TypeName: "google.type.DayOfWeek", IsEnum: true},
	{Path: "google/type/latlng.proto", TypeName: "google.type.LatLng"},
	{Path: "google/type/fraction.proto", TypeName: "google.type.Fraction"},
	{Path: "google/type/money.proto", TypeName: "google.type.Money"},
	{Path: "google/type/month.proto", TypeName: "google.type.Month", IsEnum: true},
	{Path: "google/type/phone_number.proto", TypeName: "google.type.PhoneNumber"},
	{Path: "google/type/postal_address.proto", TypeName: "google.type.PostalAddress"},
	{Path: "google/type/localized_text.proto", TypeName: "google.type.LocalizedText"},
	{Path: "google/type/interval.proto", TypeName: "google.type.Interval"},
	{Path: "google/type/expr.proto", TypeName: "google.type.Expr"},
	{Path: "google/type/quaternion.proto", TypeName: "google.type.Quaternion"},
	{Path: "metadata/metadata.proto", Option: `(metadata.metadata_key) = "k"`},
	{Path: "additionalTypes/decimal.proto", TypeName: "additionalTypes.Decimal"},
	{Path: "wire/extensions.proto", Option: `(wire.since) = "1.0"`},
}

// File returns the fixture in base64 form. A message type gives
// ImportingFile, and an enum type gives an enum field. A file that only adds
// options gives a bare import with a string field.
func (c ImportCase) File() *descriptorpb.FileDescriptorProto {
	switch {
	case c.TypeName == "":
		return importingFile(c.Path, "", descriptorpb.FieldDescriptorProto_TYPE_STRING)
	case c.IsEnum:
		return importingFile(c.Path, "."+c.TypeName, descriptorpb.FieldDescriptorProto_TYPE_ENUM)
	}
	return ImportingFile(c.Path, "."+c.TypeName)
}

// Text returns the fixture in text form: package uses, the import, and a
// message Holder with one field named value. A file that only adds options
// gives a string field that carries the option.
func (c ImportCase) Text() string {
	field := c.TypeName + " value = 1;"
	if c.TypeName == "" {
		field = fmt.Sprintf("string value = 1 [%s];", c.Option)
	}
	return fmt.Sprintf("syntax = \"proto3\";\npackage uses;\nimport %q;\nmessage Holder {\n  %s\n}\n", c.Path, field)
}

// ImportsText returns a schema whose message uses.Holder has a field f1, f2
// and so on for each row, with the type of the row. A row that only adds
// options gives a string field that carries the option.
func ImportsText(rows []ImportCase) string {
	var imports, fields strings.Builder
	for i, r := range rows {
		fmt.Fprintf(&imports, "import %q;\n", r.Path)
		if r.TypeName == "" {
			fmt.Fprintf(&fields, "  string f%d = %d [%s];\n", i+1, i+1, r.Option)
		} else {
			fmt.Fprintf(&fields, "  %s f%d = %d;\n", r.TypeName, i+1, i+1)
		}
	}
	return "syntax = \"proto3\";\npackage uses;\n" + imports.String() + "message Holder {\n" + fields.String() + "}\n"
}

// ImportsFile is ImportsText as a file descriptor, joined from the one-row
// fixtures.
func ImportsFile(rows []ImportCase) *descriptorpb.FileDescriptorProto {
	file := rows[0].File()
	holder := file.MessageType[0]
	file.Dependency, holder.Field = nil, nil
	for i, r := range rows {
		field, name := r.File().MessageType[0].Field[0], fmt.Sprintf("f%d", i+1)
		field.Name, field.JsonName, field.Number = proto.String(name), proto.String(name), proto.Int32(int32(i+1))
		file.Dependency = append(file.Dependency, r.Path)
		holder.Field = append(holder.Field, field)
	}
	return file
}

// importSets import several files. The first two pairs share a transitive import.
var importSets = [][]string{
	{"google/protobuf/timestamp.proto", "google/type/interval.proto"},
	{"google/protobuf/wrappers.proto", "google/type/color.proto"},
	{"google/type/interval.proto", "google/type/color.proto"},
	{"google/type/date.proto", "google/type/money.proto", "additionalTypes/decimal.proto"},
	{"google/protobuf/any.proto", "google/protobuf/struct.proto", "google/protobuf/duration.proto"},
}

// ImportCell is a named group of imports that one schema links together.
type ImportCell struct {
	Name string
	Rows []ImportCase
}

// ImportCells returns each supported import alone, named "import=<path>", and
// then the sets of imports, named "set=<path>+<path>".
func ImportCells() []ImportCell {
	var cells []ImportCell
	byPath := map[string]ImportCase{}
	for _, c := range SupportedImports {
		byPath[c.Path] = c
		cells = append(cells, ImportCell{"import=" + c.Path, []ImportCase{c}})
	}
	for _, paths := range importSets {
		var rows []ImportCase
		for _, path := range paths {
			if _, ok := byPath[path]; !ok {
				panic("protoschematest: import set names an unsupported import " + path)
			}
			rows = append(rows, byPath[path])
		}
		cells = append(cells, ImportCell{"set=" + strings.Join(paths, "+"), rows})
	}
	return cells
}

// WireOptionsText uses an option from each extend block of wire/extensions.proto.
const WireOptionsText = `syntax = "proto3";
package uses;
import "wire/extensions.proto";
option (wire.wire_package) = "com.example.uses";
message Holder {
  string name = 1 [(wire.since) = "1.0", (wire.until) = "2.0"];
  repeated float scores = 2 [(wire.use_array) = true];
  Kind kind = 3;
}
enum Kind {
  option (wire.enum_mode) = "enum_class";
  KIND_UNSPECIFIED = 0;
  KIND_NEW = 1 [(wire.constant_since) = "1.0"];
}
`
