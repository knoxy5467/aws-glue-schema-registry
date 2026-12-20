package protoschematest

import (
	"fmt"
	"strings"
)

// ValueKind is the value type of a generated map field.
type ValueKind int

// The value kinds of MapLayout.
const (
	ValueInt64 ValueKind = iota
	ValueString
	ValueMessage   // a message V declared inside Holder
	ValueEnum      // an enum E declared inside Holder
	ValueTimestamp // the imported google.protobuf.Timestamp
)

// Preceding is a block that comes before the map entry inside Holder.
type Preceding int

// The preceding blocks of MapLayout.
const (
	PrecedingNone Preceding = iota
	PrecedingEnum
	PrecedingOneof
	PrecedingEmptyMessage // "message Plain {" and "}" on two lines
)

// RefStyle is how the repeated field names its entry message in the Java
// text.
type RefStyle int

// The reference styles of MapLayout.
const (
	RefQualified RefStyle = iota // .pkg.Outer.Holder.LabelsEntry
	RefHolder                    // Holder.LabelsEntry
	RefBare                      // LabelsEntry
)

// MapLayout describes a schema with one map field, labels, in a message
// Holder.
type MapLayout struct {
	// Package is the proto package, or "" for none.
	Package string
	// Key is the key type text, "string" when empty. "enum" and "message",
	// which protobuf forbids as keys, declare KeyEnum or KeyMsg in Holder.
	Key string
	// Value is the value kind.
	Value ValueKind
	// Depth is the nesting of Holder. At 0 it is top level. At 1 it sits in
	// Outer, and at 2 in Outer.Mid.
	Depth int
	// Before is the block placed before the entry inside Holder.
	Before Preceding
	// Ref is how the Java text names the entry message.
	Ref RefStyle
}

func (l MapLayout) holderName() string {
	parts := []string{"Outer", "Mid"}[:l.Depth]
	parts = append(parts, "Holder")
	name := strings.Join(parts, ".")
	if l.Package != "" {
		name = l.Package + "." + name
	}
	return name
}

func (l MapLayout) keyType() (text, decl string) {
	switch l.Key {
	case "":
		return "string", ""
	case "enum":
		return "." + l.holderName() + ".KeyEnum", "enum KeyEnum {\n  KEY_ZERO = 0;\n}"
	case "message":
		return "." + l.holderName() + ".KeyMsg", "message KeyMsg {\n  string s = 1;\n}"
	}
	return l.Key, ""
}

func (l MapLayout) valueType() (text, decl string) {
	switch l.Value {
	case ValueString:
		return "string", ""
	case ValueMessage:
		return "." + l.holderName() + ".V", "message V {\n  string s = 1;\n}"
	case ValueEnum:
		return "." + l.holderName() + ".E", "enum E {\n  E_ZERO = 0;\n}"
	case ValueTimestamp:
		return ".google.protobuf.Timestamp", ""
	}
	return "int64", ""
}

func (l MapLayout) precedingBlock() string {
	switch l.Before {
	case PrecedingEnum:
		return "enum Kind {\n  KIND_ZERO = 0;\n}"
	case PrecedingOneof:
		return "oneof pick {\n  string a = 7;\n}"
	case PrecedingEmptyMessage:
		return "message Plain {\n}"
	}
	return ""
}

func (l MapLayout) entryRef() string {
	switch l.Ref {
	case RefHolder:
		return "Holder.LabelsEntry"
	case RefBare:
		return "LabelsEntry"
	}
	return "." + l.holderName() + ".LabelsEntry"
}

// JavaMapText returns the layout in the form the Java library writes. The
// map field becomes a repeated entry message with option map_entry. Blank
// lines separate the declarations, and the entry comes after the field.
func JavaMapText(l MapLayout) string {
	key, keyDecl := l.keyType()
	value, valueDecl := l.valueType()
	entry := fmt.Sprintf("message LabelsEntry {\n  option map_entry = true;\n\n  %s key = 1;\n\n  %s value = 2;\n}", key, value)
	return l.render(fmt.Sprintf("repeated %s labels = 1;", l.entryRef()), keyDecl, valueDecl, entry)
}

// NativeMapText returns the same layout with map<K, V> syntax.
func NativeMapText(l MapLayout) string {
	key, keyDecl := l.keyType()
	value, valueDecl := l.valueType()
	return l.render(fmt.Sprintf("map<%s, %s> labels = 1;", key, value), keyDecl, valueDecl, "")
}

// render writes the file. Holder holds the field, then the preceding block,
// the key and value declarations and the entry, each followed by a blank
// line. Outer and Mid wrap Holder by Depth.
func (l MapLayout) render(field string, decls ...string) string {
	body := []string{field}
	if b := l.precedingBlock(); b != "" {
		body = append(body, b)
	}
	for _, d := range decls {
		if d != "" {
			body = append(body, d)
		}
	}
	block := "message Holder {\n" + indent(strings.Join(body, "\n\n")) + "\n}"
	for _, name := range []string{"Mid", "Outer"}[2-l.Depth:] {
		block = "message " + name + " {\n" + indent(block) + "\n}"
	}
	var b strings.Builder
	b.WriteString("syntax = \"proto3\";\n\n")
	if l.Package != "" {
		fmt.Fprintf(&b, "package %s;\n\n", l.Package)
	}
	if l.Value == ValueTimestamp {
		b.WriteString("import \"google/protobuf/timestamp.proto\";\n\n")
	}
	b.WriteString(block)
	b.WriteString("\n")
	return b.String()
}

func indent(s string) string {
	lines := strings.Split(s, "\n")
	for i, line := range lines {
		if line != "" {
			lines[i] = "  " + line
		}
	}
	return strings.Join(lines, "\n")
}

// LRUModel is a reference model of a least-recently-used cache of Cap
// keys. On a hit, Access makes the key the most recent. On a miss, it
// inserts the key and evicts the least recent key when the cache is full.
type LRUModel struct {
	Cap  int
	keys []string // least recent first
}

// Access returns whether k was present and the key that the access evicted.
func (m *LRUModel) Access(k string) (hit bool, evicted string) {
	for i, key := range m.keys {
		if key == k {
			m.keys = append(append(m.keys[:i:i], m.keys[i+1:]...), k)
			return true, ""
		}
	}
	if len(m.keys) == m.Cap {
		evicted, m.keys = m.keys[0], m.keys[1:]
	}
	m.keys = append(m.keys, k)
	return false, evicted
}

// Keys returns the cached keys, least recent first.
func (m *LRUModel) Keys() []string { return append([]string(nil), m.keys...) }

// LayoutCell is one cell of the layout product, with a name that holds every dimension.
type LayoutCell struct {
	Name   string
	Layout MapLayout
}

// LayoutCells returns the product of value kind, package, depth, preceding
// block and reference style, in the order of the constants.
func LayoutCells() []LayoutCell {
	var cells []LayoutCell
	values := []string{"int64", "string", "message", "enum", "timestamp"}
	befores := []string{"none", "enum", "oneof", "empty-message"}
	refs := []string{"qualified", "holder", "bare"}
	for v, value := range values {
		for _, pkg := range []string{"maps.demo", "none"} {
			for depth := 0; depth < 3; depth++ {
				for b, before := range befores {
					for r, ref := range refs {
						l := MapLayout{Value: ValueKind(v), Depth: depth, Before: Preceding(b), Ref: RefStyle(r)}
						if pkg != "none" {
							l.Package = pkg
						}
						name := fmt.Sprintf("value=%s/package=%s/depth=%d/before=%s/ref=%s", value, pkg, depth, before, ref)
						cells = append(cells, LayoutCell{name, l})
					}
				}
			}
		}
	}
	return cells
}
