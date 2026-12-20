package avro

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/javajson"
)

// javaAvroSchemaText returns Avro 1.11.4 Schema.toString() of the text. It reads
// with javajson, as hamba/avro drops docs, aliases, defaults and props.
func javaAvroSchemaText(text string) (string, error) {
	// Avro fails on text after the schema. javajson does not read it.
	if !json.Valid([]byte(text)) {
		return "", errors.New("schema is not one JSON value")
	}
	v, err := javajson.Parse(text)
	if err != nil {
		return "", err
	}
	p := avroPrinter{defined: map[string]bool{}}
	if _, err := p.schema(v, ""); err != nil {
		return "", err
	}
	return string(p.out), nil
}

// avroPrinter writes a schema as Avro's Schema.toJson writes it. A namespace of
// "" is Avro's null namespace.
type avroPrinter struct {
	out []byte
	// defined holds the full names of the named types printed so far.
	defined map[string]bool
}

// Keys that Avro reads itself. The other keys of a schema or a field are props.
var (
	schemaReserved = keySet("doc", "fields", "items", "name", "namespace", "size", "symbols", "values", "type", "aliases")
	enumReserved   = keySet("doc", "fields", "items", "name", "namespace", "size", "symbols", "values", "type", "aliases", "default")
	fieldReserved  = keySet("default", "doc", "name", "order", "type", "aliases")
	primitives     = keySet("string", "bytes", "int", "long", "float", "double", "boolean", "null")
	// typeNames are names that Avro prints with their namespace in all cases.
	typeNames = keySet("record", "enum", "array", "map", "union", "fixed", "string", "bytes", "int", "long", "float", "double", "boolean", "null")
)

func keySet(keys ...string) map[string]bool {
	set := make(map[string]bool, len(keys))
	for _, k := range keys {
		set[k] = true
	}
	return set
}

func member(v javajson.Value, key string) (javajson.Value, bool) {
	for _, m := range v.Members {
		if m.Key == key {
			return m.Value, true
		}
	}
	return javajson.Value{}, false
}

// text returns the string at key. Avro reads any other value there as absent.
func text(v javajson.Value, key string) (string, bool) {
	m, ok := member(v, key)
	return m.Text, ok && m.Kind == javajson.String
}

func hasProps(v javajson.Value, reserved map[string]bool) bool {
	for _, m := range v.Members {
		if !reserved[m.Key] {
			return true
		}
	}
	return false
}

func (p *avroPrinter) raw(s string) { p.out = append(p.out, s...) }

func (p *avroPrinter) str(s string) { p.out = javajson.AppendString(p.out, s) }

// key writes the comma and the key of the next member of an object.
func (p *avroPrinter) key(k string) {
	p.raw(",")
	p.str(k)
	p.raw(":")
}

func (p *avroPrinter) props(v javajson.Value, reserved map[string]bool) {
	for _, m := range v.Members {
		if !reserved[m.Key] {
			p.key(m.Key)
			p.out = javajson.AppendValue(p.out, m.Value)
		}
	}
}

// schema prints v, read in namespace space. For a primitive it returns the
// type name, which decides how a field default is read.
func (p *avroPrinter) schema(v javajson.Value, space string) (string, error) {
	switch v.Kind {
	case javajson.String:
		if primitives[v.Text] {
			p.str(v.Text)
			return v.Text, nil
		}
		full, ok := p.lookup(v.Text, space)
		if !ok {
			full, ok = p.lookup(v.Text, "")
		}
		if !ok {
			return "", fmt.Errorf("undefined name: %q", v.Text)
		}
		p.str(qualified(full, space))
		return "", nil
	case javajson.Array:
		p.raw("[")
		for i, item := range v.Items {
			if i > 0 {
				p.raw(",")
			}
			if _, err := p.schema(item, space); err != nil {
				return "", err
			}
		}
		p.raw("]")
		return "", nil
	case javajson.Object:
		return p.object(v, space)
	}
	return "", fmt.Errorf("schema not supported: %s", javajson.AppendValue(nil, v))
}

func (p *avroPrinter) object(v javajson.Value, space string) (string, error) {
	typ, ok := text(v, "type")
	if !ok {
		return "", errors.New("schema has no type")
	}
	switch {
	case typ == "record" || typ == "error" || typ == "enum" || typ == "fixed":
		return "", p.named(v, typ, space)
	case typ == "array" || typ == "map":
		child := "items"
		if typ == "map" {
			child = "values"
		}
		items, ok := member(v, child)
		if !ok {
			return "", fmt.Errorf("%s has no %s", typ, child)
		}
		p.raw(`{"type":`)
		p.str(typ)
		p.key(child)
		if _, err := p.schema(items, space); err != nil {
			return "", err
		}
		p.props(v, schemaReserved)
		p.raw("}")
		return "", nil
	case primitives[typ] && !hasProps(v, schemaReserved):
		p.str(typ)
		return typ, nil
	case primitives[typ]:
		p.raw(`{"type":`)
		p.str(typ)
		p.props(v, schemaReserved)
		p.raw("}")
		return typ, nil
	}
	// The type is a named type defined before. Avro ignores the other keys.
	if full, ok := p.lookup(typ, space); ok {
		p.str(qualified(full, space))
		return "", nil
	}
	return "", fmt.Errorf("type not supported: %q", typ)
}

// named prints a record, error, enum or fixed schema.
func (p *avroPrinter) named(v javajson.Value, typ, space string) error {
	name, ok := text(v, "name")
	if !ok {
		return fmt.Errorf("%s has no name", typ)
	}
	ns, ok := text(v, "namespace")
	if !ok {
		ns = space
	}
	full := fullName(name, ns)
	if p.defined[full] {
		return fmt.Errorf("can't redefine: %s", full)
	}
	p.defined[full] = true
	ns, name = splitName(full)

	p.raw(`{"type":`)
	p.str(typ)
	p.key("name")
	p.str(name)
	if ns != space {
		p.key("namespace")
		p.str(ns)
	}
	if doc, ok := text(v, "doc"); ok {
		p.key("doc")
		p.str(doc)
	}
	reserved := schemaReserved
	switch typ {
	case "enum":
		reserved = enumReserved
		symbols, ok := member(v, "symbols")
		if !ok || symbols.Kind != javajson.Array {
			return errors.New("enum has no symbols")
		}
		p.key("symbols")
		p.out = javajson.AppendValue(p.out, symbols)
		if def, ok := text(v, "default"); ok {
			p.key("default")
			p.str(def)
		}
	case "fixed":
		size, ok := member(v, "size")
		if _, err := strconv.ParseInt(size.Text, 10, 32); !ok || size.Kind != javajson.Number || err != nil {
			return errors.New("fixed has no int size")
		}
		p.key("size")
		p.out = javajson.AppendNumber(p.out, size.Text)
	default:
		if err := p.fields(v, ns); err != nil {
			return err
		}
	}
	p.props(v, reserved)
	// Avro keeps the aliases of a named type as names in its namespace.
	aliases, err := aliasList(v, func(alias string) string { return fullName(alias, ns) })
	if err != nil {
		return err
	}
	for i, alias := range aliases {
		aliases[i] = qualified(alias, ns)
	}
	p.aliases(aliases)
	p.raw("}")
	return nil
}

func (p *avroPrinter) fields(v javajson.Value, space string) error {
	fields, ok := member(v, "fields")
	if !ok || fields.Kind != javajson.Array {
		return errors.New("record has no fields")
	}
	p.key("fields")
	p.raw("[")
	for i, f := range fields.Items {
		if i > 0 {
			p.raw(",")
		}
		if err := p.field(f, space); err != nil {
			return err
		}
	}
	p.raw("]")
	return nil
}

func (p *avroPrinter) field(f javajson.Value, space string) error {
	name, ok := text(f, "name")
	if !ok {
		return errors.New("field has no name")
	}
	typ, ok := member(f, "type")
	if !ok {
		return fmt.Errorf("field %s has no type", name)
	}
	p.raw(`{"name":`)
	p.str(name)
	p.key("type")
	primitive, err := p.schema(typ, space)
	if err != nil {
		return err
	}
	if doc, ok := text(f, "doc"); ok {
		p.key("doc")
		p.str(doc)
	}
	if def, ok := member(f, "default"); ok {
		p.key("default")
		// Avro reads a string default of a float or double field as a double.
		if def.Kind == javajson.String && (primitive == "float" || primitive == "double") {
			d, ok := javaDouble(def.Text)
			if !ok {
				return fmt.Errorf("default of field %s is not a number: %q", name, def.Text)
			}
			p.out = javajson.AppendDouble(p.out, d)
		} else {
			p.out = javajson.AppendValue(p.out, def)
		}
	}
	if order, ok := member(f, "order"); ok {
		// Avro reads the value in upper case, and prints it in lower case.
		o := strings.ToUpper(order.Text)
		if order.Kind != javajson.String || (o != "ASCENDING" && o != "DESCENDING" && o != "IGNORE") {
			return fmt.Errorf("order of field %s is not ascending, descending or ignore", name)
		}
		if o != "ASCENDING" {
			p.key("order")
			p.str(strings.ToLower(o))
		}
	}
	aliases, err := aliasList(f, func(alias string) string { return alias })
	if err != nil {
		return err
	}
	p.aliases(aliases)
	p.props(f, fieldReserved)
	p.raw("}")
	return nil
}

// aliasList returns the aliases of v, each mapped by name, without repeats.
func aliasList(v javajson.Value, name func(string) string) ([]string, error) {
	aliases, ok := member(v, "aliases")
	if !ok {
		return nil, nil
	}
	if aliases.Kind != javajson.Array {
		return nil, errors.New("aliases is not an array")
	}
	var list []string
	seen := map[string]bool{}
	for _, a := range aliases.Items {
		if a.Kind != javajson.String {
			return nil, errors.New("alias is not a string")
		}
		if s := name(a.Text); !seen[s] {
			seen[s] = true
			list = append(list, s)
		}
	}
	return list, nil
}

func (p *avroPrinter) aliases(list []string) {
	if len(list) == 0 {
		return
	}
	p.key("aliases")
	p.raw("[")
	for i, a := range list {
		if i > 0 {
			p.raw(",")
		}
		p.str(a)
	}
	p.raw("]")
}

// lookup returns the full name of name, read in namespace space, and whether
// a type of that name is defined.
func (p *avroPrinter) lookup(name, space string) (string, bool) {
	full := fullName(name, space)
	return full, p.defined[full]
}

// fullName returns the full name of name in namespace space. A dotted name
// carries its own namespace.
func fullName(name, space string) string {
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		space, name = name[:i], name[i+1:]
	}
	if space == "" {
		return name
	}
	return space + "." + name
}

func splitName(full string) (space, name string) {
	if i := strings.LastIndexByte(full, '.'); i >= 0 {
		return full[:i], full[i+1:]
	}
	return "", full
}

// qualified returns full as Avro prints it in namespace space. The namespace
// is left out where it is space, unless the name is the name of a type.
func qualified(full, space string) string {
	ns, name := splitName(full)
	if ns != "" && ns == space && !typeNames[name] {
		return name
	}
	return full
}

// javaDouble reads s as Java's Double.valueOf does. It reports false where
// Java throws.
func javaDouble(s string) (float64, bool) {
	s = strings.TrimFunc(s, func(r rune) bool { return r <= ' ' })
	sign := ""
	if strings.HasPrefix(s, "+") || strings.HasPrefix(s, "-") {
		sign, s = s[:1], s[1:]
	}
	switch s {
	case "NaN":
		return math.NaN(), true
	case "Infinity":
		if sign == "-" {
			return math.Inf(-1), true
		}
		return math.Inf(1), true
	}
	// Go also reads inf, nan and underscores, which Java does not. Java
	// allows one type suffix.
	if strings.ContainsAny(s, "iInN_") {
		return 0, false
	}
	if n := len(s); n > 0 && strings.IndexByte("fFdD", s[n-1]) >= 0 {
		s = s[:n-1]
	}
	f, err := strconv.ParseFloat(sign+s, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return 0, false
	}
	return f, true
}
