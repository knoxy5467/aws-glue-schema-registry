package protoschema

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	pst "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema/protoschematest"
)

// checkImports links the schema in one form. The dependencies must be the
// imported paths in order, and each field must have the row's type. The native
// conversion of the entry must have worked, not fallen back to the parser.
func checkImports(t *testing.T, rows []pst.ImportCase, form string) {
	t.Helper()
	text := pst.ImportsText(rows)
	if form == "base64" {
		text = pst.EncodeFile(t, pst.ImportsFile(rows))
	}
	file, err := Parse(text)
	require.NoError(t, err, t.Name())

	var deps, paths []string
	for _, d := range file.GetDependencies() {
		deps = append(deps, d.GetName())
	}
	holder := file.FindMessage("uses.Holder")
	require.NotNil(t, holder, t.Name())
	for i, r := range rows {
		paths = append(paths, r.Path)
		field := holder.FindFieldByName(fmt.Sprintf("f%d", i+1))
		require.NotNil(t, field, t.Name())
		switch {
		case r.TypeName == "":
			assert.Nil(t, field.GetMessageType(), t.Name())
			if form == "text" {
				options, err := proto.Marshal(field.GetFieldOptions())
				require.NoError(t, err, t.Name())
				assert.NotEmpty(t, options, "%s: the option stays on the field", t.Name())
			}
		case r.IsEnum:
			assert.Equal(t, r.TypeName, field.GetEnumType().GetFullyQualifiedName(), t.Name())
		default:
			assert.Equal(t, r.TypeName, field.GetMessageType().GetFullyQualifiedName(), t.Name())
		}
	}
	assert.Equal(t, paths, deps, "%s: dependencies", t.Name())
	entry, err := NewCache(2).Get(text)
	require.NoError(t, err, t.Name())
	assert.Equal(t, []string{"uses.Holder"}, entry.Names(), t.Name())
	native, ok := entry.MessageDescriptor("uses.Holder")
	require.True(t, ok, t.Name())
	assert.Equal(t, len(rows), native.Fields().Len(), "%s: native field count", t.Name())
	assert.NotNil(t, entry.nativeFiles, "%s: the protodesc conversion must not fall back", t.Name())
}

// Each supported import links alone and in sets, as text and as base64.
func TestParse_Imports(t *testing.T) {
	require.Len(t, pst.SupportedImports, 28)
	for _, c := range pst.ImportCells() {
		for _, form := range []string{"text", "base64"} {
			t.Run(c.Name+"/form="+form, func(t *testing.T) { checkImports(t, c.Rows, form) })
		}
	}
}

// The options link against the bundled file, keep their values and survive a base64 round trip.
func TestParse_WireExtensionsOptions(t *testing.T) {
	file, err := Parse(pst.WireOptionsText)
	require.NoError(t, err)
	assert.Equal(t, "wire/extensions.proto", file.GetDependencies()[0].GetName())
	require.NotNil(t, file.GetDependencies()[0].FindSymbol("wire.since"))

	data, err := proto.Marshal(file.FindMessage("uses.Holder").FindFieldByName("name").GetFieldOptions())
	require.NoError(t, err)
	// Field 1076 (since) holds "1.0" and field 1077 (until) holds "2.0".
	since := protowire.AppendString(protowire.AppendTag(nil, 1076, protowire.BytesType), "1.0")
	until := protowire.AppendString(protowire.AppendTag(nil, 1077, protowire.BytesType), "2.0")
	assert.Equal(t, append(since, until...), data)

	entry, err := NewCache(2).Get(pst.EncodeFile(t, file.AsFileDescriptorProto()))
	require.NoError(t, err)
	native, ok := entry.MessageDescriptor("uses.Holder")
	require.True(t, ok)
	assert.Equal(t, 3, native.Fields().Len())
}

// The bundled file must stay the text Java loads from the Wire 7.0.1 jar.
func TestWireExtensions_IsTheWireJarText(t *testing.T) {
	data, err := depsFS.ReadFile("deps/wire/extensions.proto")
	require.NoError(t, err)
	sum := sha256.Sum256(data)
	assert.Equal(t, "9c85e63757e1a4fd1e0ea96b4c6637d3389e69bcbad7943586ccd7033528fb95", hex.EncodeToString(sum[:]))
	assert.True(t, strings.HasPrefix(string(data), "/*\n * Copyright 2019 Square Inc."))
}

// The reasons of knownDeviation. Both are differences kept on purpose.
const (
	devEmpty    = "Java rejects the empty import too. Only the text form matches ErrUnsupportedImport here."
	devContract = "Java copies map_entry from the option and checks nothing else, so it accepts the row. Go refuses it, because a flagged message that breaks the map contract has no valid descriptor."
)

// knownDeviation holds the cells whose Java outcome fails here today. Each key
// is a leaf name, and the cell asserts what Go does today. A fix removes the entry.
var knownDeviation = map[string]string{
	"TestParse_UnsupportedImports/import=empty/form=base64": devEmpty,
	"TestParse_MapEntryContract/unattached-nested-entry":    devContract, "TestParse_MapEntryContract/top-level-entry": devContract,
	"TestParse_MapEntryContract/top-level-message-without-fields": devContract, "TestParse_MapEntryContract/field-is-not-repeated": devContract,
	"TestParse_MapEntryContract/key-cannot-be-a-map-key": devContract, "TestParse_MapEntryContract/value-is-repeated": devContract,
	"TestParse_MapEntryContract/entry-has-a-nested-message": devContract, "TestParse_MapEntryContract/other-field-names": devContract,
	"TestParse_MapEntryContract/key-and-value-numbers-swapped": devContract, "TestParse_MapEntryContract/three-fields": devContract,
	"TestParse_MapEntryContract/two-entries-one-unattached": devContract,
}

// An import outside the supported set, and the empty import, are rejected in both
// forms, as in Java. The error matches ErrUnsupportedImport and names the import.
// The base64 empty import fails earlier, in the descriptor library, and is pinned.
func TestParse_UnsupportedImports(t *testing.T) {
	for _, path := range []string{"acme/custom.proto", "google/api/annotations.proto", "Google/protobuf/timestamp.proto", "../escape.proto", "google/type/nothing.proto", ""} {
		name := cmp.Or(path, "empty")
		t.Run("import="+name+"/form=text", func(t *testing.T) {
			_, err := Parse("syntax = \"proto3\";\nimport \"" + path + "\";\nmessage M { string c = 1; }\n")
			require.Error(t, err, t.Name())
			assert.ErrorIs(t, err, ErrUnsupportedImport, t.Name())
			assert.Contains(t, err.Error(), path, t.Name())
		})
		t.Run("import="+name+"/form=base64", func(t *testing.T) {
			_, err := Parse(pst.EncodeFile(t, pst.ImportingFile(path, ".acme.Custom")))
			require.Error(t, err, t.Name())
			if _, pinned := knownDeviation[t.Name()]; pinned {
				assert.NotErrorIs(t, err, ErrUnsupportedImport, t.Name())
				assert.Contains(t, err.Error(), "file path must be populated", t.Name())
				return
			}
			assert.ErrorIs(t, err, ErrUnsupportedImport, t.Name())
			assert.Contains(t, err.Error(), strconv.Quote(path), t.Name())
		})
	}
}

// descriptor.proto may be imported to extend an options message. Java leaves it
// out of the files it links against, so a field of its types is undefined there,
// and Go refuses it too.
func TestParse_DescriptorProto(t *testing.T) {
	const head = "import \"google/protobuf/descriptor.proto\";\n"
	cells := []struct{ name, text, field string }{
		{"use=extend-options/form=text", "syntax = \"proto2\";\npackage uses;\n" + head +
			"extend google.protobuf.FieldOptions { optional string tag = 60001; }\nmessage Holder { optional string v = 1 [(tag) = \"x\"]; }\n", ""},
		{"use=message-field/form=text", "syntax = \"proto3\";\n" + head + "message M { google.protobuf.DescriptorProto d = 1; }\n", "M.d"},
		{"use=enum-field/form=text", "syntax = \"proto2\";\n" + head + "message M { optional google.protobuf.FieldDescriptorProto.Type t = 1; }\n", "M.t"},
		{"use=nested-message-field/form=text", "syntax = \"proto3\";\n" + head + "message M { message N { google.protobuf.FieldOptions o = 1; } }\n", "M.N.o"},
		{"use=map-value/form=text", "syntax = \"proto3\";\n" + head + "message M { map<string, google.protobuf.FileOptions> m = 1; }\n", "M.MEntry.value"},
		{"use=message-field/form=base64", pst.EncodeFile(t, pst.ImportingFile("google/protobuf/descriptor.proto", ".google.protobuf.DescriptorProto")), "uses.Holder.value"},
		{"use=extension-value/form=text", "syntax = \"proto2\";\n" + head + "extend google.protobuf.FieldOptions { optional google.protobuf.FileOptions f = 60002; }\n", "-"},
	}
	for _, c := range cells {
		t.Run(c.name, func(t *testing.T) {
			_, err := Parse(c.text)
			requireJava(t, err, c.field != "")
			if err != nil {
				assert.ErrorIs(t, err, ErrUnsupportedImport, t.Name())
				if c.field != "-" && c.field != "" {
					assert.Contains(t, err.Error(), c.field+`: ".google.protobuf.`, t.Name())
				}
			}
		})
	}
}

// Java writes an imported message type in a map value with the same entry.
func TestParse_ImportWithJavaStyleMapEntry(t *testing.T) {
	file, err := Parse(pst.JavaMapText(pst.MapLayout{Package: "maps.demo", Value: pst.ValueTimestamp}))
	require.NoError(t, err)
	assert.True(t, file.FindMessage("maps.demo.Holder").FindFieldByName("labels").IsMap())
}
