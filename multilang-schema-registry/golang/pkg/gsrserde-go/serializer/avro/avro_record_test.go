package avro

import (
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	// recordSchema is 68 bytes long.
	recordSchema = `{"type":"record","name":"R","fields":[{"name":"a","type":"string"}]}`
	secret       = "secret-value"
)

type (
	ptrField  struct{ R *AvroRecord }
	valField  struct{ R AvroRecord }
	privPtr   struct{ r *AvroRecord }
	privVal   struct{ r AvroRecord }
	privSlice struct{ r []AvroRecord }
	privMap   struct{ r map[string]AvroRecord }
	nested    struct{ In privVal }
)

// allVerbs covers the verbs that print, the ones that reject a struct, and %w.
// Rejected verbs and unexported fields print raw, with no method run.
var allVerbs = []string{"%v", "%+v", "%s", "%#v", "%p", "%w", "%d", "%x", "%q", "%t", "%T"}

// No holder and no verb may write the data or the schema text, whether the
// holder field is exported or not. Java has no AvroRecord, so the rule is the
// one the Go type sets in String.
func TestAvroRecord_LeakMatrix(t *testing.T) {
	holders := []struct {
		name  string
		build func(r *AvroRecord) any
		// redacted is true when fmt calls Format, which names the schema length.
		redacted bool
	}{
		{"pointer", func(r *AvroRecord) any { return r }, true},
		{"value", func(r *AvroRecord) any { return *r }, true},
		{"slice-of-pointers", func(r *AvroRecord) any { return []*AvroRecord{r} }, true},
		{"slice-of-values", func(r *AvroRecord) any { return []AvroRecord{*r} }, true},
		{"field-pointer", func(r *AvroRecord) any { return ptrField{r} }, true},
		{"field-value", func(r *AvroRecord) any { return valField{*r} }, true},
		{"pointer-to-field-value", func(r *AvroRecord) any { return &valField{*r} }, true},
		{"map-of-pointers", func(r *AvroRecord) any { return map[string]*AvroRecord{"k": r} }, true},
		{"map-of-values", func(r *AvroRecord) any { return map[string]AvroRecord{"k": *r} }, true},
		{"error-from-pointer", func(r *AvroRecord) any { return fmt.Errorf("failed on %v", r) }, false},
		{"error-from-value", func(r *AvroRecord) any { return fmt.Errorf("failed on %v", *r) }, false},
		{"unexported-pointer", func(r *AvroRecord) any { return privPtr{r} }, false},
		{"unexported-value", func(r *AvroRecord) any { return privVal{*r} }, false},
		{"pointer-to-unexported-value", func(r *AvroRecord) any { return &privVal{*r} }, false},
		{"unexported-slice", func(r *AvroRecord) any { return privSlice{[]AvroRecord{*r}} }, false},
		{"unexported-map", func(r *AvroRecord) any { return privMap{map[string]AvroRecord{"k": *r}} }, false},
		{"nested-unexported", func(r *AvroRecord) any { return nested{privVal{*r}} }, false},
		{"zero-value-copy", func(r *AvroRecord) any { c := *r; return &c }, true},
	}
	leaks := []string{secret, "fields", hex.EncodeToString([]byte(secret)), strings.ToUpper(hex.EncodeToString([]byte(secret)))}
	for _, h := range holders {
		for _, verb := range allVerbs {
			t.Run(h.name+"/"+verb, func(t *testing.T) {
				holder := h.build(NewAvroRecord(recordSchema, map[string]any{"a": secret}))
				outs := []string{fmt.Sprintf(verb, holder), fmt.Errorf(verb, holder).Error()}
				for _, out := range outs {
					require.NotContains(t, out, "record")
					for _, leak := range leaks {
						require.NotContains(t, out, leak)
					}
				}
				if h.redacted && strings.Contains("%v%+v%s%#v", verb) {
					require.Contains(t, outs[0], "schemaLength: 68")
					require.Contains(t, outs[0], "dataType: map[string]interface {}")
				}
			})
		}
	}
	// A nil pointer holds neither data nor schema.
	for _, verb := range allVerbs {
		t.Run("nil-pointer/"+verb, func(t *testing.T) {
			out := fmt.Sprintf(verb, (*AvroRecord)(nil))
			require.NotContains(t, out, "record")
			for _, leak := range leaks {
				require.NotContains(t, out, leak)
			}
		})
	}
}

// The parts are read through Schema and Data. A nil record and a zero value
// have neither, and neither panics.
func TestAvroRecord_Accessors(t *testing.T) {
	data := map[string]any{"a": secret}
	r := NewAvroRecord(recordSchema, data)
	require.Equal(t, recordSchema, r.Schema())
	require.Equal(t, data, r.Data())
	for name, empty := range map[string]*AvroRecord{"nil": nil, "zero": {}} {
		t.Run(name, func(t *testing.T) {
			require.Empty(t, empty.Schema())
			require.Nil(t, empty.Data())
		})
	}
}

// Each row is a data kind and a schema length, with the exact text.
func TestAvroRecord_String(t *testing.T) {
	type s struct{ A string }
	data := []struct {
		name string
		data any
		typ  string
	}{
		{"nil", nil, "<nil>"}, {"string", "s", "string"}, {"bytes", []byte{1}, "[]uint8"}, {"int", 3, "int"},
		{"struct", s{}, "avro.s"}, {"pointer", &s{}, "*avro.s"}, {"map", map[string]any{}, "map[string]interface {}"},
	}
	for _, d := range data {
		for _, schema := range []string{"", recordSchema} {
			t.Run(fmt.Sprintf("%s/schema-%d", d.name, len(schema)), func(t *testing.T) {
				want := fmt.Sprintf("AvroRecord{schemaLength: %d, dataType: %s}", len(schema), d.typ)
				require.Equal(t, want, NewAvroRecord(schema, d.data).String())
			})
		}
	}
	t.Run("nil-receiver", func(t *testing.T) {
		require.Equal(t, "AvroRecord(nil)", (*AvroRecord)(nil).String())
	})
}

// NewAvroRecord keeps the schema and the data as given.
func TestAvroRecord_Fields(t *testing.T) {
	type s struct{ A string }
	ptr := &s{"x"}
	rows := []struct {
		name, schema string
		data         any
	}{
		{"map", recordSchema, map[string]any{"a": "x"}}, {"struct", recordSchema, s{"x"}},
		{"pointer", recordSchema, ptr}, {"nil-data", `"null"`, nil}, {"empty-schema", "", map[string]any{}},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			r := NewAvroRecord(tc.schema, tc.data)
			require.NotNil(t, r)
			require.Equal(t, tc.schema, r.Schema())
			require.Equal(t, tc.data, r.Data())
			if tc.data == ptr {
				require.Same(t, ptr, r.Data())
			}
			require.NotSame(t, r, NewAvroRecord(tc.schema, tc.data), "each call returns a new record")
		})
	}
}
