package avrotest

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/hamba/avro/v2"
	"github.com/stretchr/testify/require"
)

func TestAppendZigzag(t *testing.T) {
	tests := []struct {
		n    int64
		want []byte
	}{
		{0, []byte{0x00}}, {-1, []byte{0x01}}, {1, []byte{0x02}}, {-2, []byte{0x03}},
		{63, []byte{0x7e}}, {-64, []byte{0x7f}}, {64, []byte{0x80, 0x01}},
		{-9223372036854775808, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}},
	}
	for _, tc := range tests {
		t.Run(fmt.Sprintf("n=%d", tc.n), func(t *testing.T) {
			require.Equal(t, tc.want, AppendZigzag(nil, tc.n))
		})
	}
	t.Run("buffer=prefilled", func(t *testing.T) {
		require.Equal(t, []byte{0xaa, 0x02}, AppendZigzag([]byte{0xaa}, 1), "appends to the buffer")
	})
}

func TestBuilders_WriteValidSchemas(t *testing.T) {
	rec := Rec("R", Field("a", Prim("long")), Field("b", Array(Prim("string"))), Field("c", Map(Union(Prim("null"), Prim("int")))))
	require.Equal(t, `{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"b","type":{"type":"array","items":"string"}},`+
		`{"name":"c","type":{"type":"map","values":["null","int"]}}]}`, rec)
	_, err := avro.Parse(rec)
	require.NoError(t, err)
}

// Every sample must encode under its schema and decode back to the same
// value through hamba/avro.
func TestSample_RoundTrips(t *testing.T) {
	enum := `{"type":"enum","name":"E","symbols":["A","B"]}`
	fixed := `{"type":"fixed","name":"F","size":4}`
	tests := map[string]string{
		"null": Prim("null"), "boolean": Prim("boolean"), "int": Prim("int"), "long": Prim("long"),
		"float": Prim("float"), "double": Prim("double"), "string": Prim("string"), "bytes": Prim("bytes"),
		"enum": enum, "fixed": fixed,
		"array": Array(Prim("int")), "map": Map(Prim("long")),
		"nullable union":   Union(Prim("null"), Prim("string")),
		"two-branch union": Union(Prim("null"), Prim("int"), Prim("string")),
		"record":           Rec("R", Field("a", Prim("long")), Field("b", Prim("string"))),
		"nested":           Rec("Outer", Field("in", Rec("Inner", Field("x", Prim("int")))), Field("xs", Array(Rec("Item", Field("y", Prim("double")))))),
		"zero-width items": Array(Prim("null")),
	}
	for name, schema := range tests {
		t.Run(name, func(t *testing.T) {
			v := Sample(t, schema)
			body := Encode(t, schema, v)
			var got any
			require.NoError(t, avro.Unmarshal(avro.MustParse(schema), body, &got))
			want := normalize(v)
			if name == "two-branch union" {
				// Decoding drops the branch name.
				want = v.(map[string]any)["int"]
			}
			require.Equal(t, want, normalize(got))
		})
	}
}

// normalize maps the value types hamba/avro decodes into the ones Sample
// writes, so the comparison checks values and not Go types.
func normalize(v any) any {
	switch x := v.(type) {
	case []any:
		out := make([]any, len(x))
		for i := range x {
			out[i] = normalize(x[i])
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = normalize(e)
		}
		return out
	}
	if rv := reflect.ValueOf(v); rv.Kind() == reflect.Array {
		out := make([]byte, rv.Len())
		reflect.Copy(reflect.ValueOf(out), rv)
		return out
	}
	return v
}
