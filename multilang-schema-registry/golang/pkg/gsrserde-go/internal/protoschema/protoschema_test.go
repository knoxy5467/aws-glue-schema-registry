package protoschema

import (
	"encoding/base64"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	pst "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema/protoschematest"
)

// indexShape is a schema with its message names in wire index order, by hand.
type indexShape struct {
	name  string
	text  string
	names []string
}

var indexShapes = []indexShape{
	{"java-example", pst.NestedSchema, []string{"B", "B.A", "B.A.D", "B.C"}},
	{"siblings-out-of-order", `syntax = "proto3"; message Z {} message A {} message M {}`, []string{"A", "M", "Z"}},
	{"prefixes", `syntax = "proto3"; message B { message A { message D {} } } message BA {} message B_A {} message Ba {}`, []string{"B", "B.A", "B.A.D", "BA", "B_A", "Ba"}},
	{"package", `syntax = "proto3"; package p.q; message B { message C {} } message A {}`, []string{"p.q.A", "p.q.B", "p.q.B.C"}},
	{"four-levels", `syntax = "proto3"; message A { message B { message C { message D {} } } }`, []string{"A", "A.B", "A.B.C", "A.B.C.D"}},
	{"maps", `syntax = "proto3"; message H { map<string, int32> m = 1; map<int32, string> n = 2; }`, []string{"H", "H.MEntry", "H.NEntry"}},
	{"no-messages", `syntax = "proto3"; enum E { Z = 0; } service S {}`, []string{}},
}

// indexEntry returns an entry of a fresh cache for the shape. The form is the
// text, the base64 of its descriptor, or the index that AddIndex takes.
func indexEntry(t *testing.T, shape indexShape, form string) *Entry {
	t.Helper()
	c := NewCache(4)
	get := map[string]func() (*Entry, error){
		"text":   func() (*Entry, error) { return c.Get(shape.text) },
		"base64": func() (*Entry, error) { return c.Get(pst.Base64Of(t, shape.text)) },
		"index": func() (*Entry, error) {
			file, err := pst.ParseNative(shape.text)
			require.NoError(t, err, t.Name())
			c.AddIndex(shape.text, file.AsFileDescriptorProto())
			return c.GetIndex(shape.text)
		},
	}[form]
	entry, err := get()
	require.NoError(t, err, t.Name())
	return entry
}

// checkIndex checks one accessor against the names. The misses are an unknown
// name, the length, and the largest indexes.
func checkIndex(t *testing.T, entry *Entry, names []string, accessor string) {
	t.Helper()
	switch accessor {
	case "Names":
		assert.Equal(t, names, entry.Names(), t.Name())
		assert.Equal(t, len(names), entry.Len(), t.Name())
	case "IndexOf":
		for want, name := range names {
			got, ok := entry.IndexOf(name)
			require.True(t, ok, "%s: %s", t.Name(), name)
			assert.Equal(t, uint32(want), got, "%s: %s", t.Name(), name)
		}
		_, ok := entry.IndexOf("Missing")
		assert.False(t, ok, t.Name())
	case "ByIndex":
		for want, name := range names {
			md, ok := entry.ByIndex(uint32(want))
			require.True(t, ok, "%s: %d", t.Name(), want)
			assert.Equal(t, name, md.GetFullyQualifiedName(), t.Name())
		}
		for _, miss := range []uint32{uint32(len(names)), 1 << 31, math.MaxUint32} {
			_, ok := entry.ByIndex(miss)
			assert.False(t, ok, "%s: index %d", t.Name(), miss)
		}
	case "ByName":
		for want, name := range names {
			md, ok := entry.ByName(name)
			require.True(t, ok, "%s: %s", t.Name(), name)
			byIndex, ok := entry.ByIndex(uint32(want))
			require.True(t, ok, t.Name())
			assert.Same(t, byIndex, md, "%s: %s", t.Name(), name)
		}
		_, ok := entry.ByName("Missing")
		assert.False(t, ok, t.Name())
	}
}

// The message index follows the sorted full names in every form and accessor.
func TestEntry_Index(t *testing.T) {
	for _, shape := range indexShapes {
		for _, form := range []string{"text", "base64", "index"} {
			for _, accessor := range []string{"Names", "IndexOf", "ByIndex", "ByName"} {
				t.Run("shape="+shape.name+"/form="+form+"/accessor="+accessor, func(t *testing.T) {
					checkIndex(t, indexEntry(t, shape, form), shape.names, accessor)
				})
			}
		}
	}
}

// useFreshCache swaps the package cache for a new one until the test ends.
func useFreshCache(t *testing.T) *Cache {
	t.Helper()
	old := shared
	shared = NewCache(4)
	t.Cleanup(func() { shared = old })
	return shared
}

// Equal text gives one entry, also from other memory, and other text gives its
// own. The last row goes through Lookup on a fresh package cache.
func TestCache_Identity(t *testing.T) {
	cells := []struct {
		name, a, b string
		wantSame   bool
		wantLen    int
	}{
		{"cache/same-text", pst.NestedSchema, pst.NestedSchema, true, 1},
		{"cache/equal-text-in-other-memory", pst.NestedSchema, string(append([]byte(nil), pst.NestedSchema...)), true, 1},
		{"cache/other-text", pst.NestedSchema, pst.SchemaWithName(1), false, 2},
		{"shared/same-text", pst.NestedSchema, pst.NestedSchema, true, 1},
	}
	for _, cell := range cells {
		t.Run(cell.name, func(t *testing.T) {
			c := NewCache(4)
			get := c.Get
			if strings.HasPrefix(cell.name, "shared/") {
				c, get = useFreshCache(t), Lookup
			}
			first, err := get(cell.a)
			require.NoError(t, err, t.Name())
			second, err := get(cell.b)
			require.NoError(t, err, t.Name())
			if cell.wantSame {
				assert.Same(t, first, second, t.Name())
			} else {
				assert.NotSame(t, first, second, t.Name())
			}
			assert.Equal(t, cell.wantLen, c.Len(), t.Name())
		})
	}
}

// A failure is not cached, so the same text fails again. An unsupported import
// leaves the message index in the cache, which the Go encoder needs.
func TestCache_FailuresAreNotCached(t *testing.T) {
	cells := []struct {
		name, text string
		wantLen    int
	}{
		{"syntax-error", "message {", 0},
		{"base64-of-a-non-descriptor", base64.StdEncoding.EncodeToString([]byte{0x0a, 0xff}), 0},
		{"text-with-an-unsupported-import", "syntax = \"proto3\";\nimport \"acme/custom.proto\";\nmessage M { acme.Custom c = 1; }\n", 1},
		{"base64-with-an-unsupported-import", pst.EncodeFile(t, pst.ImportingFile("acme/custom.proto", ".acme.Custom")), 1},
	}
	for _, cell := range cells {
		t.Run(cell.name, func(t *testing.T) {
			c := NewCache(4)
			for attempt := 1; attempt <= 2; attempt++ {
				_, err := c.Get(cell.text)
				require.Error(t, err, "%s: attempt %d", t.Name(), attempt)
				assert.Equal(t, cell.wantLen, c.Len(), "%s: attempt %d", t.Name(), attempt)
			}
		})
	}
}

// The cache holds the newest Cap schemas, and a size below 1 means the default.
// The model says which texts stay. A text that left is parsed again.
func TestCache_Size(t *testing.T) {
	require.Equal(t, 200, DefaultCacheSize)
	for _, size := range []int{-1, 0, 1, 2, 3, 8} {
		capacity := size
		if size < 1 {
			capacity = DefaultCacheSize
		}
		for _, inserts := range []int{capacity - 1, capacity, capacity + 1, 3 * capacity} {
			t.Run(fmt.Sprintf("size=%d/inserts=%d", size, inserts), func(t *testing.T) {
				c, model := NewCache(size), &pst.LRUModel{Cap: capacity}
				entries := make([]*Entry, inserts)
				for i := range entries {
					e, err := c.Get(pst.SchemaWithName(i))
					require.NoError(t, err, t.Name())
					entries[i] = e
					model.Access(pst.SchemaWithName(i))
				}
				assert.Equal(t, len(model.Keys()), c.Len(), t.Name())
				assert.True(t, slices.Equal(model.Keys(), c.entries.Keys()), "%s: resident texts", t.Name())
				if inserts == 0 {
					return
				}
				again, err := c.Get(pst.SchemaWithName(inserts - 1))
				require.NoError(t, err, t.Name())
				assert.Same(t, entries[inserts-1], again, "%s: the newest text stays", t.Name())
				if inserts > capacity {
					reparsed, err := c.Get(pst.SchemaWithName(0))
					require.NoError(t, err, t.Name())
					assert.NotSame(t, entries[0], reparsed, "%s: the oldest text is parsed again", t.Name())
					assert.Equal(t, capacity, c.Len(), t.Name())
				}
			})
		}
	}
}

// Parse takes base64 as a descriptor and anything else as text. Each failure names its stage.
func TestParse_Input(t *testing.T) {
	cells := []struct{ name, input, wantErr string }{
		{"base64-descriptor", pst.Base64Of(t, `syntax = "proto3"; package enc; message One {}`), ""},
		{"base64-of-a-non-descriptor", base64.StdEncoding.EncodeToString([]byte{0x0a, 0xff}), "unmarshal FileDescriptorProto"},
		{"empty", "", "create file descriptor"},
		{"base64-by-accident-abcd", "abcd", "cannot parse invalid wire-format data"},
		{"base64-by-accident-AAAA", "AAAA", "cannot parse invalid wire-format data"},
		{"text-syntax-error", "syntax = proto3 {", "parse .proto text"},
		{"text-ends-early", "syntax", "parse .proto text: schema.proto:1:7: syntax error"},
	}
	for _, cell := range cells {
		t.Run(cell.name, func(t *testing.T) {
			file, err := Parse(cell.input)
			if cell.wantErr != "" {
				require.Error(t, err, t.Name())
				assert.Contains(t, err.Error(), cell.wantErr, t.Name())
				return
			}
			require.NoError(t, err, t.Name())
			assert.Equal(t, "enc.One", file.GetMessageTypes()[0].GetFullyQualifiedName(), t.Name())
		})
	}
}

// Java writes a map field as a nested entry message with a map_entry option.
func TestParse_JavaStyleMapEntry(t *testing.T) {
	text := pst.JavaMapText(pst.MapLayout{Package: "maps.demo", Before: pst.PrecedingEmptyMessage})
	file, err := Parse(text)
	require.NoError(t, err)
	holder := file.FindMessage("maps.demo.Holder")
	require.NotNil(t, holder)
	assert.True(t, holder.FindFieldByName("labels").IsMap(), "the field must be a map again")
	assert.True(t, file.FindMessage("maps.demo.Holder.LabelsEntry").IsMapEntry())
	assert.False(t, file.FindMessage("maps.demo.Holder.Plain").IsMapEntry())
	useFreshCache(t)
	entry, err := Lookup(text)
	require.NoError(t, err)
	assert.Equal(t, []string{"maps.demo.Holder", "maps.demo.Holder.LabelsEntry", "maps.demo.Holder.Plain"}, entry.Names())
}

// checkMapLayout parses the layout in the Java and the native form. They must give one descriptor.
func checkMapLayout(t *testing.T, l pst.MapLayout) {
	t.Helper()
	java, err := Parse(pst.JavaMapText(l))
	require.NoError(t, err, "%s\n%s", t.Name(), pst.JavaMapText(l))
	native, err := pst.ParseNative(pst.NativeMapText(l))
	require.NoError(t, err, "%s\n%s", t.Name(), pst.NativeMapText(l))
	holder := []string{"Holder", "Outer.Holder", "Outer.Mid.Holder"}[l.Depth]
	if l.Package != "" {
		holder = l.Package + "." + holder
	}
	assert.True(t, java.FindMessage(holder).FindFieldByName("labels").IsMap(), "%s: labels is a map", t.Name())
	assert.True(t, proto.Equal(pst.Canonical(native), pst.Canonical(java)), "%s: the descriptors differ\njava:   %v\nnative: %v", t.Name(), pst.Canonical(java), pst.Canonical(native))
}

// Each key type gives the descriptor that the native syntax gives. The five
// illegal key types are refused by the native parser and by the rewrite.
func TestParse_MapEntryKeys(t *testing.T) {
	for _, key := range []string{"string", "int32", "int64", "uint32", "uint64", "sint32", "sint64", "fixed32", "fixed64", "sfixed32", "sfixed64", "bool"} {
		t.Run("legal/key="+key, func(t *testing.T) { checkMapLayout(t, pst.MapLayout{Package: "maps.demo", Key: key}) })
	}
	for _, key := range []string{"double", "float", "bytes", "enum", "message"} {
		t.Run("illegal/key="+key, func(t *testing.T) {
			l := pst.MapLayout{Package: "maps.demo", Key: key}
			_, err := pst.ParseNative(pst.NativeMapText(l))
			require.Error(t, err, "%s: the native parser accepts the key", t.Name())
			_, err = Parse(pst.JavaMapText(l))
			require.Error(t, err, t.Name())
			assert.Contains(t, err.Error(), explicitMapEntryError, t.Name())
			assert.Contains(t, err.Error(), "cannot be a map key", t.Name())
		})
	}
}

// The full product of five layout dimensions: value kind, package, depth, the
// block before the entry and the reference style. The names follow the order of
// the pst constants. Each cell is checked against the native syntax.
func TestParse_MapEntryLayouts(t *testing.T) {
	for _, cell := range pst.LayoutCells() {
		t.Run(cell.Name, func(t *testing.T) { checkMapLayout(t, cell.Layout) })
	}
}

// requireJava checks the outcome of Parse against Java. A cell with a
// knownDeviation entry has the opposite outcome, so a stale or missing entry fails.
func requireJava(t *testing.T, err error, javaRejects bool) {
	t.Helper()
	if _, pinned := knownDeviation[t.Name()]; javaRejects != pinned {
		require.Error(t, err, t.Name())
	} else {
		require.NoError(t, err, t.Name())
	}
}

// holderWithEntry is a schema whose Holder uses its map entry. It has no closing brace.
const holderWithEntry = `syntax = "proto3";
message Holder {
  repeated Holder.LabelsEntry labels = 1;
  message LabelsEntry {
    option map_entry = true;
    string key = 1;
    int64 value = 2;
  }
`

// A message with map_entry must be the entry of a map field. Go refuses the
// schema otherwise and names the reason. Java accepts every row, so every row is
// pinned. Each row edits a valid holder with pairs of old and new text.
func TestParse_MapEntryContract(t *testing.T) {
	edit := func(pairs ...string) string {
		text := holderWithEntry + "}\n"
		for i := 0; i < len(pairs); i += 2 {
			require.Contains(t, text, pairs[i])
			text = strings.Replace(text, pairs[i], pairs[i+1], 1)
		}
		return text
	}
	const loose = "  message LooseEntry {\n    option map_entry = true;\n    string key = 1;\n    int64 value = 2;\n  }\n"
	cells := []struct{ name, text, reason string }{
		{"unattached-nested-entry", edit("  repeated Holder.LabelsEntry labels = 1;\n", "  string name = 1;\n"), "no repeated field of Holder uses Holder.LabelsEntry"},
		{"top-level-entry", "syntax = \"proto3\";\nmessage LooseEntry {\n  option map_entry = true;\n  string key = 1;\n  int64 value = 2;\n}\n", "LooseEntry is not nested in a message"},
		{"top-level-message-without-fields", "syntax = \"proto3\";\nmessage Odd {\n  string name = 1;\n  option map_entry = true;\n}\n", "Odd is not nested in a message"},
		{"field-is-not-repeated", edit("repeated Holder.LabelsEntry", "Holder.LabelsEntry"), "no repeated field of Holder uses Holder.LabelsEntry"},
		{"key-cannot-be-a-map-key", edit("string key", "double key"), "has a key that cannot be a map key"},
		{"value-is-repeated", edit("int64 value", "repeated int64 value"), "has a value that cannot be a map value"},
		{"entry-has-a-nested-message", edit("int64 value = 2;", "int64 value = 2;\n    message Extra {}"), "has members besides key and value"},
		{"other-field-names", edit("string key", "string k", "int64 value", "int64 v"), "is not a key and value pair"},
		{"key-and-value-numbers-swapped", edit("string key = 1", "string key = 2", "int64 value = 2", "int64 value = 1"), "is not a key and value pair"},
		{"three-fields", edit("int64 value = 2;", "int64 value = 2;\n    int64 extra = 3;"), "is not a key and value pair"},
		{"two-entries-one-unattached", edit("    int64 value = 2;\n  }\n", "    int64 value = 2;\n  }\n"+loose), "no repeated field of Holder uses Holder.LooseEntry"},
	}
	for _, cell := range cells {
		t.Run(cell.name, func(t *testing.T) {
			_, err := Parse(cell.text)
			requireJava(t, err, false)
			if err != nil {
				assert.Contains(t, err.Error(), explicitMapEntryError, t.Name())
				assert.Contains(t, err.Error(), cell.reason, t.Name())
			}
		})
	}
}

// The option is not valid in an enum, a oneof, a service or at file level.
// Java refuses every row, and so does Go.
func TestParse_MapEntryOptionOutsideAMessage(t *testing.T) {
	cells := map[string]string{
		"in-an-enum":     holderWithEntry + "  enum Kind {\n    option map_entry = true;\n    K0 = 0;\n  }\n}\n",
		"in-a-oneof":     holderWithEntry + "  oneof pick {\n    option map_entry = true;\n    string a = 3;\n  }\n}\n",
		"at-file-level":  strings.Replace(holderWithEntry, "message Holder", "option map_entry = true;\nmessage Holder", 1) + "}\n",
		"in-a-service":   holderWithEntry + "}\nservice S {\n  option map_entry = true;\n}\n",
		"in-a-lone-enum": "syntax = \"proto3\";\nenum Kind {\n  option map_entry = true;\n  K0 = 0;\n}\n",
	}
	for name, text := range cells {
		t.Run(name, func(t *testing.T) {
			_, err := Parse(text)
			requireJava(t, err, true)
			if err != nil {
				assert.Contains(t, err.Error(), "map_entry", t.Name())
			}
		})
	}
}

// A brace in a comment or a string, or a block on one line, does not hide the
// entry in Java. The rewrite here reads tokens, so it does not hide it either.
func TestParse_MapEntryLayoutLimits(t *testing.T) {
	const head = "syntax = \"proto3\";\npackage p;\nmessage Holder {\n"
	const field = "  repeated .p.Holder.MEntry m = 1;\n"
	const entry = "  message MEntry {\n    option map_entry = true;\n    string key = 1;\n    int64 value = 2;\n  }\n"
	plain := []string{"p.Holder", "p.Holder.MEntry"}
	cells := []struct {
		name, text string
		names      []string
	}{
		{"line-comment-with-a-brace", head + "  // a } in a comment\n" + field + entry + "}\n", plain},
		{"block-comment-with-braces", head + "  /* a { and } in a\n     block comment */\n" + field + entry + "}\n", plain},
		{"string-with-a-brace", head + "  string s = 2 [json_name = \"}\"];\n" + field + entry + "}\n", plain},
		{"one-line-empty-message-before", head + "  message Plain {}\n" + field + entry + "}\n", []string{"p.Holder", "p.Holder.MEntry", "p.Holder.Plain"}},
		{"one-line-message-with-a-field-before", head + "  message V { string s = 1; }\n" + field + entry + "}\n", []string{"p.Holder", "p.Holder.MEntry", "p.Holder.V"}},
		{"entry-on-one-line", head + field + "  message MEntry { option map_entry = true; string key = 1; int64 value = 2; }\n}\n", plain},
		{"one-line-message-before-a-service", head + field + entry + "}\nmessage Req {}\nservice S { rpc F(Req) returns (Req); }\n", []string{"p.Holder", "p.Holder.MEntry", "p.Req"}},
		{"option-without-spaces", head + field + strings.Replace(entry, "map_entry = true", "map_entry=true ", 1) + "}\n", plain},
		{"two-entries", head + field + "  repeated .p.Holder.NEntry n = 2;\n" + entry + strings.ReplaceAll(entry, "MEntry", "NEntry") + "}\n", []string{"p.Holder", "p.Holder.MEntry", "p.Holder.NEntry"}},
	}
	for _, cell := range cells {
		t.Run(cell.name, func(t *testing.T) {
			file, err := Parse(cell.text)
			requireJava(t, err, false)
			if err != nil {
				return
			}
			assert.True(t, file.FindMessage("p.Holder").FindFieldByName("m").IsMap(), t.Name())
			assert.True(t, file.FindMessage("p.Holder.MEntry").IsMapEntry(), t.Name())
			entry, err := NewCache(2).Get(cell.text)
			require.NoError(t, err, t.Name())
			assert.True(t, slices.Equal(cell.names, entry.Names()), "%s: %v", t.Name(), entry.Names())
		})
	}
}

// An explicit false leaves an ordinary message, in Java and here.
func TestParse_MapEntryOptionFalse(t *testing.T) {
	file, err := Parse(strings.Replace(holderWithEntry, "map_entry = true", "map_entry = false", 1) + "}\n")
	requireJava(t, err, false)
	if err != nil {
		return
	}
	assert.False(t, file.FindMessage("Holder").FindFieldByName("labels").IsMap())
	require.NotNil(t, file.FindMessage("Holder.LabelsEntry"))
	assert.False(t, file.FindMessage("Holder.LabelsEntry").IsMapEntry())
}
