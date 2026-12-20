// Package avrotest builds Avro schemas and encoded bodies for test oracles.
// It encodes through hamba/avro and the zigzag rule written here. It never
// calls the library's Avro code.
package avrotest

import (
	"encoding/binary"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/hamba/avro/v2"
)

// AppendZigzag appends the Avro encoding of a long: zigzag, then a varint.
func AppendZigzag(buf []byte, n int64) []byte {
	return binary.AppendUvarint(buf, uint64(n<<1)^uint64(n>>63))
}

// Encode marshals v with the schema through hamba/avro.
func Encode(t testing.TB, schema string, v any) []byte {
	t.Helper()
	s, err := avro.Parse(schema)
	if err != nil {
		t.Fatalf("avrotest.Encode: parse schema: %v", err)
	}
	out, err := avro.Marshal(s, v)
	if err != nil {
		t.Fatalf("avrotest.Encode: %v", err)
	}
	return out
}

// Prim returns the schema text of a primitive type, such as Prim("long").
func Prim(name string) string { return strconv.Quote(name) }

// Field returns the text of one record field.
func Field(name, typ string) string {
	return fmt.Sprintf(`{"name":%q,"type":%s}`, name, typ)
}

// Rec returns the text of a record schema with the given fields.
func Rec(name string, fields ...string) string {
	return fmt.Sprintf(`{"type":"record","name":%q,"fields":[%s]}`, name, strings.Join(fields, ","))
}

// Array returns the text of an array schema.
func Array(items string) string { return fmt.Sprintf(`{"type":"array","items":%s}`, items) }

// Map returns the text of a map schema.
func Map(values string) string { return fmt.Sprintf(`{"type":"map","values":%s}`, values) }

// Union returns the text of a union schema.
func Union(types ...string) string { return "[" + strings.Join(types, ",") + "]" }

// Sample returns a value that hamba/avro marshals under the schema. Each
// type gets a fixed, non-zero value where it has one. An array or a map
// holds one item. A union takes its first branch that is not null. A union
// with more than one non-null branch wraps the value in a map keyed by the
// branch name, as hamba/avro wants.
func Sample(t testing.TB, schema string) any {
	t.Helper()
	s, err := avro.Parse(schema)
	if err != nil {
		t.Fatalf("avrotest.Sample: parse schema: %v", err)
	}
	return sample(s)
}

func sample(s avro.Schema) any {
	switch s.Type() {
	case avro.Null:
		return nil
	case avro.Boolean:
		return true
	case avro.Int:
		return 7
	case avro.Long:
		return int64(7)
	case avro.Float:
		return float32(1.5)
	case avro.Double:
		return 2.5
	case avro.String:
		return "s"
	case avro.Bytes:
		return []byte{1, 2}
	case avro.Enum:
		return s.(*avro.EnumSchema).Symbols()[0]
	case avro.Fixed:
		// hamba/avro wants a byte array of the fixed size, not a slice.
		return reflect.New(reflect.ArrayOf(s.(*avro.FixedSchema).Size(), reflect.TypeOf(byte(0)))).Elem().Interface()
	case avro.Array:
		return []any{sample(s.(*avro.ArraySchema).Items())}
	case avro.Map:
		return map[string]any{"k": sample(s.(*avro.MapSchema).Values())}
	case avro.Record, avro.Error:
		out := map[string]any{}
		for _, f := range s.(*avro.RecordSchema).Fields() {
			out[f.Name()] = sample(f.Type())
		}
		return out
	case avro.Ref:
		return sample(s.(*avro.RefSchema).Schema())
	case avro.Union:
		u := s.(*avro.UnionSchema)
		var branches []avro.Schema
		for _, b := range u.Types() {
			if b.Type() != avro.Null {
				branches = append(branches, b)
			}
		}
		if len(branches) == 0 {
			return nil
		}
		v := sample(branches[0])
		if len(branches) == 1 {
			return v
		}
		return map[string]any{branchName(branches[0]): v}
	}
	panic(fmt.Sprintf("avrotest: no sample for type %s", s.Type()))
}

func branchName(s avro.Schema) string {
	if n, ok := s.(avro.NamedSchema); ok {
		return n.FullName()
	}
	return string(s.Type())
}
