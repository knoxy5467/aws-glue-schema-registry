package avro

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/avrotest"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// entrySchemas are two schemas whose Java text differs from the input.
var entrySchemas = []string{
	`{ "type": "record", "name": "A", "namespace": "ns", "fields": [ {"name": "x", "type": "string"} ] }`,
	`{ "name": "B", "type": "record", "fields": [ {"type": "int", "name": "y"} ] }`,
}

// entryValues are values that the schemas of entrySchemas accept.
var entryValues = []map[string]any{{"x": "v"}, {"y": 7}}

// javaOf is the oracle for the registered text of a schema.
func javaOf(t testing.TB, text string) string {
	t.Helper()
	java, err := javaAvroSchemaText(text)
	require.NoError(t, err)
	require.NotEqual(t, text, java, "the input must differ from its Java text")
	return java
}

// call runs one method of the serializer on schema i of entrySchemas and
// checks its result. The schema text is copied, so equal text in a new
// string must find the entry too.
type call struct {
	method string
	i      int
}

func runCall(t *testing.T, s *AvroSerializer, c call) {
	t.Helper()
	text := strings.Clone(entrySchemas[c.i])
	record := NewAvroRecord(text, entryValues[c.i])
	switch c.method {
	case "GetSchemaDefinition":
		got, err := s.GetSchemaDefinition(record)
		require.NoError(t, err)
		assert.Equal(t, javaOf(t, text), got)
	case "SetAdditionalSchemaInfo":
		schema := &gsrcore.Schema{}
		require.NoError(t, s.SetAdditionalSchemaInfo(record, schema))
		assert.Equal(t, javaOf(t, text), schema.SchemaDefinition)
	case "Serialize":
		got, err := s.Serialize(record)
		require.NoError(t, err)
		assert.Equal(t, avrotest.Encode(t, text, entryValues[c.i]), got)
	case "Validate":
		require.NoError(t, s.Validate(text, avrotest.Encode(t, text, entryValues[c.i])))
	default:
		t.Fatalf("unknown method %q", c.method)
	}
}

// One cache entry keeps both the parsed schema and the Java text, whatever
// the order of the calls. Alternating schemas never get each other's text.
func TestAvroSerializer_SchemaEntry(t *testing.T) {
	rows := []struct {
		name  string
		calls []call
		// entries is the number of cached schema texts at the end.
		entries int
	}{
		{"text-then-parse", []call{{"GetSchemaDefinition", 0}, {"Serialize", 0}}, 1},
		{"parse-then-text", []call{{"Serialize", 0}, {"GetSchemaDefinition", 0}}, 1},
		{"validate-then-text", []call{{"Validate", 0}, {"SetAdditionalSchemaInfo", 0}}, 1},
		{"serializer-order", []call{{"GetSchemaDefinition", 0}, {"SetAdditionalSchemaInfo", 0}, {"Serialize", 0}}, 1},
		{"alternating-text", []call{{"GetSchemaDefinition", 0}, {"GetSchemaDefinition", 1}, {"GetSchemaDefinition", 0}, {"GetSchemaDefinition", 1}}, 2},
		{"alternating-mixed", []call{{"Serialize", 0}, {"GetSchemaDefinition", 1}, {"SetAdditionalSchemaInfo", 0}, {"Serialize", 1}, {"GetSchemaDefinition", 0}}, 2},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			s := newSerializer(t)
			for _, c := range tc.calls {
				runCall(t, s, c)
			}
			require.Equal(t, tc.entries, s.schemas.Len())
			for _, c := range tc.calls {
				e, ok := s.schemas.Peek(entrySchemas[c.i])
				require.True(t, ok)
				parsed := c.method == "Serialize" || c.method == "Validate"
				if parsed {
					assert.NotNil(t, e.schema, "%s keeps the parsed schema", c.method)
				} else {
					assert.True(t, e.hasJava, "%s keeps the Java text", c.method)
				}
			}
		})
	}
}

// A failed call caches nothing, and the next call on the same serializer
// returns its own result.
func TestAvroSerializer_SchemaEntryErrorDoesNotCarry(t *testing.T) {
	const bad = `{"type":"record","name":"R","fields":[{"name":"a","type":"nope"}]}`
	type step struct {
		method string
		text   string
		ok     bool
	}
	good := entrySchemas[0]
	rows := []struct {
		name  string
		steps []step
	}{
		{"text-bad-then-good", []step{{"GetSchemaDefinition", bad, false}, {"GetSchemaDefinition", good, true}}},
		{"text-good-then-bad", []step{{"GetSchemaDefinition", good, true}, {"GetSchemaDefinition", bad, false}}},
		{"serialize-bad-then-good", []step{{"Serialize", bad, false}, {"Serialize", good, true}}},
		{"serialize-good-then-bad", []step{{"Serialize", good, true}, {"Serialize", bad, false}}},
		{"bad-twice-then-good", []step{{"Serialize", bad, false}, {"GetSchemaDefinition", bad, false}, {"SetAdditionalSchemaInfo", good, true}}},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			s := newSerializer(t)
			for i, st := range tc.steps {
				record := NewAvroRecord(st.text, entryValues[0])
				var err error
				var text string
				switch st.method {
				case "GetSchemaDefinition":
					text, err = s.GetSchemaDefinition(record)
				case "SetAdditionalSchemaInfo":
					schema := &gsrcore.Schema{}
					err = s.SetAdditionalSchemaInfo(record, schema)
					text = schema.SchemaDefinition
				case "Serialize":
					var out []byte
					out, err = s.Serialize(record)
					if err == nil {
						assert.Equal(t, avrotest.Encode(t, st.text, entryValues[0]), out, "step %d", i)
					}
				}
				if !st.ok {
					require.Error(t, err, "step %d", i)
					assert.ErrorIs(t, err, gsrcore.ErrGSR, "step %d", i)
					assert.ErrorIs(t, err, ErrSerialization, "step %d", i)
					continue
				}
				require.NoError(t, err, "step %d", i)
				if st.method != "Serialize" {
					assert.Equal(t, javaOf(t, st.text), text, "step %d", i)
				}
			}
			_, cached := s.schemas.Peek(bad)
			assert.False(t, cached, "a failed schema is not cached")
		})
	}
}

// An entry that the cache evicted can still be the last entry. It is still
// right for its text, and other texts do not match it.
func TestAvroSerializer_SchemaEntryAfterEviction(t *testing.T) {
	s := newSerializer(t)
	runCall(t, s, call{"GetSchemaDefinition", 0})
	for i := 0; i < writerSchemaCacheSize; i++ {
		text := fmt.Sprintf(`{"type":"record","name":"E%d","fields":[]}`, i)
		_, err := s.parseSchema(text)
		require.NoError(t, err)
	}
	_, cached := s.schemas.Peek(entrySchemas[0])
	require.False(t, cached, "the first schema was evicted")
	runCall(t, s, call{"GetSchemaDefinition", 0})
	runCall(t, s, call{"Serialize", 0})
	runCall(t, s, call{"GetSchemaDefinition", 1})
}

// Workers share one serializer and run the methods of the GSR serializer on
// two schemas in turn. Run with -race.
func TestAvroSerializer_SchemaEntryConcurrent(t *testing.T) {
	s := newSerializer(t)
	want := make([]string, len(entrySchemas))
	bytes := make([][]byte, len(entrySchemas))
	for i, text := range entrySchemas {
		want[i] = javaOf(t, text)
		bytes[i] = avrotest.Encode(t, text, entryValues[i])
	}
	const workers, iterations = 16, 50
	failures := make([]string, workers)
	testkit.RunConcurrently(t, workers, func(w int) {
		for n := 0; n < iterations; n++ {
			i := (w + n) % len(entrySchemas)
			record := NewAvroRecord(strings.Clone(entrySchemas[i]), entryValues[i])
			def, err := s.GetSchemaDefinition(record)
			if err != nil || def != want[i] {
				failures[w] = fmt.Sprintf("iteration %d: GetSchemaDefinition gave %q, %v", n, def, err)
				return
			}
			schema := &gsrcore.Schema{}
			if err := s.SetAdditionalSchemaInfo(record, schema); err != nil || schema.SchemaDefinition != want[i] {
				failures[w] = fmt.Sprintf("iteration %d: SetAdditionalSchemaInfo gave %q, %v", n, schema.SchemaDefinition, err)
				return
			}
			out, err := s.Serialize(record)
			if err != nil || string(out) != string(bytes[i]) {
				failures[w] = fmt.Sprintf("iteration %d: Serialize gave %x, %v", n, out, err)
				return
			}
		}
	})
	for w, f := range failures {
		assert.Empty(t, f, "worker %d", w)
	}
	assert.Equal(t, len(entrySchemas), s.schemas.Len())
}
