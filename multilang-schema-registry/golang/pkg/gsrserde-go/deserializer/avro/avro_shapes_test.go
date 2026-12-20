package avro

import (
	"fmt"
	"math/big"
	"reflect"
	"strings"
	"testing"
	"time"

	hambaavro "github.com/hamba/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/avrotest"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

type m = map[string]interface{}

// TestAvroDeserializer_GoShapes pins the Go value that the generic decoder
// returns for each kind of schema. Each row encodes its input with hamba and
// compares the whole value and its type.
func TestAvroDeserializer_GoShapes(t *testing.T) {
	const (
		user   = `{"type":"record","name":"User","fields":[{"name":"name","type":"string"},{"name":"age","type":"int"}]}`
		order  = `{"type":"record","name":"Order","fields":[{"name":"id","type":"string"},{"name":"customer","type":{"type":"record","name":"Customer","fields":[{"name":"name","type":"string"},{"name":"email","type":"string"}]}},{"name":"items","type":{"type":"array","items":{"type":"record","name":"Item","fields":[{"name":"product","type":"string"},{"name":"quantity","type":"int"},{"name":"price","type":"double"}]}}}]}`
		msg    = `{"type":"record","name":"Message","fields":[{"name":"content","type":["null","string"]},{"name":"priority","type":["string","int"]}]}`
		unions = `{"type":"record","name":"Unions","fields":[{"name":"nullable","type":["null","string"]},{"name":"multi","type":["null","int","string"]},{"name":"rec","type":["null",{"type":"record","name":"Inner","fields":[{"name":"x","type":"int"}]}]}]}`
	)
	day := time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		name   string
		schema string
		in     interface{}
		want   interface{}
		// same replaces the equality check when set.
		same func(t *testing.T, got interface{})
	}{
		{"boolean", `"boolean"`, true, true, nil},
		{"int", `"int"`, 42, 42, nil},
		{"long", `"long"`, int64(1234567890), int64(1234567890), nil},
		{"float", `"float"`, float32(3.14), float32(3.14), nil},
		{"double", `"double"`, 3.14159, 3.14159, nil},
		{"string", `"string"`, "hello world", "hello world", nil},
		{"bytes", `"bytes"`, []byte("binary data"), []byte("binary data"), nil},
		{"null", `"null"`, nil, nil, nil},
		{"enum", `{"type":"enum","name":"E","symbols":["A","B"]}`, "B", "B", nil},
		{"fixed", `{"type":"fixed","name":"F","size":4}`, [4]byte{1, 2, 3, 4}, [4]byte{1, 2, 3, 4}, nil},
		{"array", `{"type":"array","items":"int"}`, []int{1, 2}, []interface{}{1, 2}, nil},
		{"map", `{"type":"map","values":"string"}`, m{"k": "v"}, m{"k": "v"}, nil},
		{"record", user, m{"name": "John Doe", "age": 30}, m{"name": "John Doe", "age": 30}, nil},
		{"nested-record", order, m{
			"id":       "order-123",
			"customer": m{"name": "John Doe", "email": "john@example.com"},
			"items": []interface{}{
				m{"product": "Widget A", "quantity": int32(2), "price": 19.99},
				m{"product": "Widget B", "quantity": int32(1), "price": 29.99},
			},
		}, m{
			"id":       "order-123",
			"customer": m{"name": "John Doe", "email": "john@example.com"},
			"items": []interface{}{
				m{"product": "Widget A", "quantity": 2, "price": 19.99},
				m{"product": "Widget B", "quantity": 1, "price": 29.99},
			},
		}, nil},
		{"record-with-union-fields", msg,
			m{"content": m{"string": "Hello World"}, "priority": m{"int": int32(1)}},
			m{"content": "Hello World", "priority": 1}, nil},
		{"record-with-map-field", `{"type":"record","name":"Config","fields":[{"name":"settings","type":{"type":"map","values":"string"}}]}`,
			m{"settings": m{"theme": "dark", "language": "en", "timezone": "UTC"}},
			m{"settings": m{"theme": "dark", "language": "en", "timezone": "UTC"}}, nil},
		{"logical-date", `{"type":"int","logicalType":"date"}`, day, day, nil},
		{"logical-time-millis", `{"type":"int","logicalType":"time-millis"}`, 3 * time.Second, 3 * time.Second, nil},
		{"logical-timestamp-millis", `{"type":"long","logicalType":"timestamp-millis"}`,
			time.UnixMilli(1700000000123), time.UnixMilli(1700000000123).UTC(), nil},
		{"logical-timestamp-micros", `{"type":"long","logicalType":"timestamp-micros"}`,
			time.UnixMicro(1700000000123456), time.UnixMicro(1700000000123456).UTC(), nil},
		{"logical-uuid", `{"type":"string","logicalType":"uuid"}`,
			"123e4567-e89b-12d3-a456-426614174000", "123e4567-e89b-12d3-a456-426614174000", nil},
		{"logical-decimal", `{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}`,
			big.NewRat(12345, 100), big.NewRat(12345, 100), func(t *testing.T, got interface{}) {
				rat, ok := got.(*big.Rat)
				require.True(t, ok, "decimal decodes to *big.Rat, got %T", got)
				assert.Zero(t, rat.Cmp(big.NewRat(12345, 100)))
			}},
		{"union-null-branch", unions, m{"nullable": nil, "multi": nil, "rec": nil},
			m{"nullable": nil, "multi": nil, "rec": nil}, nil},
		{"union-bare-branch", unions,
			m{"nullable": "text", "multi": 5, "rec": m{"Inner": m{"x": 7}}},
			m{"nullable": "text", "multi": 5, "rec": m{"Inner": m{"x": 7}}}, nil},
		{"union-named-branch", unions,
			m{"nullable": m{"string": "text"}, "multi": m{"string": "s"}, "rec": nil},
			m{"nullable": "text", "multi": "s", "rec": nil}, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			body, err := hambaavro.Marshal(hambaavro.MustParse(tc.schema), tc.in)
			require.NoError(t, err)
			got, err := newDeserializer(t, nil).Deserialize(body, schemaOf(tc.schema))
			require.NoError(t, err)
			if tc.same != nil {
				tc.same(t, got)
				return
			}
			assert.Equal(t, tc.want, got)
			assert.IsType(t, tc.want, got)
			have := flatten("", got, map[string]interface{}{})
			for path, want := range flatten("", tc.want, map[string]interface{}{}) {
				t.Run("field="+path, func(t *testing.T) {
					assert.Contains(t, have, path)
					assert.Equal(t, want, have[path])
				})
			}
		})
	}
}

// flatten maps each leaf of nested maps and slices to its dotted path. A
// slice also gets a "len" path. A value that is no container has no path.
func flatten(path string, v interface{}, out map[string]interface{}) map[string]interface{} {
	switch c := v.(type) {
	case map[string]interface{}:
		for k, e := range c {
			flatten(strings.TrimPrefix(path+"."+k, "."), e, out)
		}
	case []interface{}:
		out[strings.TrimPrefix(path+".len", ".")] = len(c)
		for i, e := range c {
			flatten(strings.TrimPrefix(fmt.Sprintf("%s.%d", path, i), "."), e, out)
		}
	default:
		if path != "" {
			out[path] = v
		}
	}
	return out
}

// TestAvroDeserializer_ReaderSchemaEvolution decodes one writer value
// through a reader schema into the generic and the typed target.
func TestAvroDeserializer_ReaderSchemaEvolution(t *testing.T) {
	const (
		idName = `{"type":"record","name":"User","fields":[{"name":"id","type":"int"},{"name":"name","type":"string"}]}`
		ab     = `{"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}`
	)
	type withEmail struct {
		ID    int     `avro:"id"`
		Name  string  `avro:"name"`
		Email *string `avro:"email"`
	}
	type idNameRec struct {
		ID   int    `avro:"id"`
		Name string `avro:"name"`
	}
	type promoted struct {
		A int64  `avro:"a"`
		C string `avro:"c"`
	}
	type reordered struct {
		A int    `avro:"a"`
		B string `avro:"b"`
	}
	type renamed struct {
		New int `avro:"new"`
	}
	type widened struct {
		F string `avro:"f"`
	}
	// absent lists the keys that a reader schema drops from the result.
	absent := map[string][]string{"removed-field": {"email"}}
	tests := []struct {
		name, writer, reader string
		in                   m
		want                 m
		typ                  reflect.Type
		wantTyped            interface{}
	}{
		{"added-field-with-default", idName,
			`{"type":"record","name":"User","fields":[{"name":"id","type":"int"},{"name":"name","type":"string"},{"name":"email","type":["null","string"],"default":null}]}`,
			m{"id": 42, "name": "Alice"}, m{"id": 42, "name": "Alice", "email": nil}, reflect.TypeOf(withEmail{}), &withEmail{ID: 42, Name: "Alice"}},
		{"removed-field",
			`{"type":"record","name":"User","fields":[{"name":"id","type":"int"},{"name":"name","type":"string"},{"name":"email","type":"string"}]}`, idName,
			m{"id": 7, "name": "Bob", "email": "bob@example.com"}, m{"id": 7, "name": "Bob"}, reflect.TypeOf(idNameRec{}), &idNameRec{ID: 7, Name: "Bob"}},
		{"no-reader-schema", idName, "",
			m{"id": 99, "name": "Carol"}, m{"id": 99, "name": "Carol"}, reflect.TypeOf(idNameRec{}), &idNameRec{ID: 99, Name: "Carol"}},
		{"promotion-and-added-default", ab,
			`{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"c","type":"string","default":"x"}]}`,
			m{"a": 7, "b": "z"}, m{"a": int64(7), "c": "x"}, reflect.TypeOf(promoted{}), &promoted{A: 7, C: "x"}},
		{"reordered-fields", ab,
			`{"type":"record","name":"R","fields":[{"name":"b","type":"string"},{"name":"a","type":"int"}]}`,
			m{"a": 1, "b": "s"}, m{"a": 1, "b": "s"}, reflect.TypeOf(reordered{}), &reordered{A: 1, B: "s"}},
		{"alias-rename",
			`{"type":"record","name":"R","fields":[{"name":"old","type":"int"}]}`,
			`{"type":"record","name":"R","fields":[{"name":"new","type":"int","aliases":["old"]}]}`,
			m{"old": 1}, m{"new": 1}, reflect.TypeOf(renamed{}), &renamed{New: 1}},
		{"union-widening",
			`{"type":"record","name":"R","fields":[{"name":"f","type":"string"}]}`,
			`{"type":"record","name":"R","fields":[{"name":"f","type":["null","string"]}]}`,
			m{"f": "s"}, m{"f": "s"}, reflect.TypeOf(widened{}), &widened{F: "s"}},
	}
	for _, tc := range tests {
		for _, target := range []string{"generic", "typed"} {
			t.Run(fmt.Sprintf("evolution=%s/target=%s", tc.name, target), func(t *testing.T) {
				cfg := &common.Configuration{AvroReaderSchema: tc.reader}
				want := interface{}(tc.want)
				if target == "typed" {
					cfg.AvroRecordType = common.AvroRecordTypeSpecific
					cfg.AvroSpecificType = tc.typ
					want = tc.wantTyped
				}
				got, err := newDeserializer(t, cfg).Deserialize(avrotest.Encode(t, tc.writer, tc.in), schemaOf(tc.writer))
				require.NoError(t, err)
				assert.Equal(t, want, got)
				if target != "generic" {
					return
				}
				have := got.(map[string]interface{})
				for key, w := range tc.want {
					t.Run("field="+key, func(t *testing.T) {
						assert.Contains(t, have, key, "the result has the key")
						assert.Equal(t, w, have[key])
					})
				}
				for _, key := range absent[tc.name] {
					assert.NotContains(t, have, key)
				}
			})
		}
	}
	for _, target := range []string{"generic", "typed"} {
		t.Run("evolution=incompatible-reader/target="+target, func(t *testing.T) {
			cfg := &common.Configuration{AvroReaderSchema: `"int"`}
			if target == "typed" {
				cfg.AvroRecordType = common.AvroRecordTypeSpecific
				cfg.AvroSpecificType = reflect.TypeOf(idNameRec{})
			}
			d := newDeserializer(t, cfg)
			for attempt := 0; attempt < 2; attempt++ {
				got, err := d.Deserialize([]byte{0x02, 'x'}, schemaOf(`"string"`))
				assertErr(t, err, errWant{is: []error{ErrDeserialization}, gsr: true, text: "reader schema is incompatible with writer schema"})
				assert.Nil(t, got)
			}
			assert.Zero(t, d.schemas.Len(), "a failed resolution is not cached")
		})
	}
}
