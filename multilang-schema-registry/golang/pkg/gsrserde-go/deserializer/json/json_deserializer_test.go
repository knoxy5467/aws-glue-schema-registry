package json

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// knownDeviation lists the cells whose outcome differs from Java at upstream
// HEAD. Each cell asserts what Go does today. A fix that changes the outcome
// fails the cell, and the fix removes the entry.
var knownDeviation = map[string]string{
	"data=empty/schema=valid":      "Java accepts empty data. readTree gives a missing node and the payload is empty (JsonDeserializer.java:138-139). Go rejects it.",
	"data=whitespace/schema=valid": "Java accepts whitespace-only data like empty data (JsonDeserializer.java:138-139). Go rejects it.",
	"data=trailing/schema=valid":   "Java reads the first value and ignores the text after it (JsonDeserializer.java:138-139). Go rejects the data.",
}

func noteDeviation(t *testing.T, cell string) {
	t.Helper()
	if why, ok := knownDeviation[cell]; ok {
		t.Logf("known deviation: %s", why)
	}
}

func schemaOf(definition string) *gsrcore.Schema {
	return &gsrcore.Schema{SchemaDefinition: definition, DataFormat: "JSON"}
}

// newDeser builds a deserializer over a configuration that no other cell shares.
func newDeser(t *testing.T, cfg *common.Configuration) *JsonDeserializer {
	t.Helper()
	d, err := NewJsonDeserializer(cfg)
	require.NoError(t, err)
	require.NotNil(t, d)
	return d
}

// outcome describes a failing call. The zero value means the call succeeds.
type outcome struct {
	text        string // Part of Error().
	is          error  // The sentinel of the row, if it has one.
	malformed   bool   // Wraps ErrMalformedJSON and ErrDeserializationFailed.
	invalidData bool   // Wraps ErrInvalidJsonData.
	syntax      bool   // The cause is a *json.SyntaxError.
}

var (
	errNilData     = outcome{text: "cannot deserialize nil data", is: ErrNilData}
	errNilSchema   = outcome{text: "schema cannot be nil", is: ErrInvalidSchema}
	errBlankSchema = outcome{text: "schema definition is empty", is: ErrInvalidSchema}
	errEmpty       = outcome{text: "empty payload", malformed: true, invalidData: true}
	errNonUTF8     = outcome{text: "non-UTF-8 bytes", malformed: true, invalidData: true}
	errSyntax      = outcome{text: "data is not valid JSON", malformed: true, syntax: true}
	errSchemaText  = outcome{text: "schema definition is not valid JSON", is: ErrInvalidSchema}
)

// assertFailure checks what every failing call shares, then the row's own chain.
func assertFailure(t *testing.T, got any, err error, o outcome) {
	t.Helper()
	require.Error(t, err)
	assert.Nil(t, got)
	var typed *JsonDeserializationError
	require.ErrorAs(t, err, &typed)
	assert.True(t, strings.HasPrefix(typed.Error(), "JSON deserialization error"))
	assert.NotNil(t, typed.Unwrap())
	assert.ErrorIs(t, err, gsrcore.ErrGSR)
	assert.ErrorIs(t, err, ErrDeserialization)
	assert.NotErrorIs(t, err, gsrcore.ErrMalformedAvro)
	assert.NotErrorIs(t, err, gsrcore.ErrMalformedProtobuf)
	assert.Contains(t, err.Error(), o.text)
	if o.is != nil {
		assert.ErrorIs(t, err, o.is)
	}
	if o.malformed {
		assert.ErrorIs(t, err, gsrcore.ErrMalformedJSON)
		assert.ErrorIs(t, err, ErrDeserializationFailed)
	} else {
		assert.NotErrorIs(t, err, gsrcore.ErrMalformedJSON)
	}
	if o.invalidData {
		assert.ErrorIs(t, err, ErrInvalidJsonData)
	} else {
		assert.NotErrorIs(t, err, ErrInvalidJsonData)
	}
	if o.syntax {
		var cause *json.SyntaxError
		assert.ErrorAs(t, err, &cause)
	}
}

// assertAccepted checks that the call returned the input bytes as a string.
func assertAccepted(t *testing.T, got any, err error, input string) {
	t.Helper()
	require.NoError(t, err)
	require.NotNil(t, got)
	text, ok := got.(string)
	require.True(t, ok, "got %T, want a string", got)
	assert.Equal(t, input, text)
	assert.JSONEq(t, input, text)
}

func TestNewJsonDeserializer(t *testing.T) {
	keyed := &common.Configuration{GsrConfig: map[string]string{"jsonClassNameAllowlist": "com.example.*"}}
	for name, cfg := range map[string]*common.Configuration{"config=empty": {}, "config=with-keys": keyed} {
		t.Run(name, func(t *testing.T) {
			d, err := NewJsonDeserializer(cfg)
			require.Nil(t, err)
			assert.NotNil(t, d)
			assert.Equal(t, cfg, d.config)
		})
	}
	t.Run("config=nil", func(t *testing.T) {
		d, err := NewJsonDeserializer(nil)
		assert.Nil(t, d)
		assert.ErrorIs(t, err, common.ErrNilConfig)
	})
}

// TestJsonDeserializer_DataBySchemaGrid is the full product of eight data
// classes and four schema classes. The grid holds the outcome of each cell as
// a literal, so it also pins the order of the checks.
func TestJsonDeserializer_DataBySchemaGrid(t *testing.T) {
	schemas := []struct {
		name   string
		schema *gsrcore.Schema
	}{
		{"nil", nil},
		{"empty", schemaOf("")},
		{"blank", schemaOf("   \t\n  ")},
		{"valid", schemaOf(`{"type":"object"}`)},
	}
	// The columns of want follow schemas.
	rows := []struct {
		name string
		data []byte
		want [4]outcome
	}{
		{"nil", nil, [4]outcome{errNilData, errNilData, errNilData, errNilData}},
		{"empty", []byte{}, [4]outcome{errNilSchema, errEmpty, errEmpty, errEmpty}},
		{"whitespace", []byte("  \n\t "), [4]outcome{errNilSchema, errSyntax, errSyntax, errSyntax}},
		{"non-utf8", []byte{'{', '"', 'n', '"', ':', '"', 0xFF, '"', '}'}, [4]outcome{errNilSchema, errNonUTF8, errNonUTF8, errNonUTF8}},
		{"truncated", []byte(`{"x":}`), [4]outcome{errNilSchema, errSyntax, errSyntax, errSyntax}},
		{"trailing", []byte(`{} x`), [4]outcome{errNilSchema, errSyntax, errSyntax, errSyntax}},
		{"object", []byte(`{"name": "John", "age": 30}`), [4]outcome{errNilSchema, errBlankSchema, errBlankSchema, {}}},
		{"null", []byte(`null`), [4]outcome{errNilSchema, errBlankSchema, errBlankSchema, {}}},
	}
	for _, r := range rows {
		for i, s := range schemas {
			cell := "data=" + r.name + "/schema=" + s.name
			t.Run(cell, func(t *testing.T) {
				noteDeviation(t, cell)
				got, err := newDeser(t, &common.Configuration{}).Deserialize(r.data, s.schema)
				if want := r.want[i]; want == (outcome{}) {
					assertAccepted(t, got, err, string(r.data))
				} else {
					assertFailure(t, got, err, want)
				}
			})
		}
	}
}

// TestJsonDeserializer_PassesPayloadThrough names the cases that show no schema,
// className or setting changes the payload. The reader only checks that the
// bytes are well-formed JSON.
func TestJsonDeserializer_PassesPayloadThrough(t *testing.T) {
	const (
		object   = `{"id": "x", "n": 5}`
		draft07  = `{"$schema":"http://json-schema.org/draft-07/schema#","type":"object","properties":{"id":{"type":"string"},"n":{"type":"integer","minimum":0}},"required":["id"]}`
		draft202 = `{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"array","prefixItems":[{"type":"string"},{"type":"integer"}],"items":false}`
		nested   = `{"type":"object","properties":{"user":{"type":"object","properties":{"email":{"type":"string","format":"email"},"zip":{"type":"string","pattern":"^[0-9]{5}$"}},"required":["email"]}},"required":["user"]}`
		runtime  = `{"type":"object","className":"java.lang.Runtime"}`
	)
	rows := []struct {
		name, schema, payload string
		optIn                 bool // Resolution on, allowlist "com.example.*", Car registered.
	}{
		{"draft-07/conforming", draft07, object, false},
		{"draft-07/wrong-type", draft07, `{"id": 7}`, false},
		{"draft-07/violates-minimum", draft07, `{"id": "x", "n": -1}`, false},
		{"draft-07/missing-required", draft07, `{"n": 5}`, false},
		{"draft-07/array-for-object", draft07, `[1, 2, 3]`, false},
		{"draft-2020-12/prefixItems", draft202, `["x", 5]`, false},
		{"array-schema/conforming", `{"type":"array","items":{"type":"object","required":["id"]}}`, "[\n {\"id\": 1, \"name\": \"a\"},\n {\"id\": 2}\n]", false},
		{"nested/pattern-violated", nested, `{"user": {"email": "a@b.c", "zip": "12"}}`, false},
		{"className/runtime-default-config", runtime, object, false},
		{"className/runtime-opt-in", runtime, object, true},
		{"className/does-not-exist-opt-in", `{"className":"does.not.Exist"}`, object, true},
		{"payload/layout-is-kept", `{"type":"object"}`, " {\n\t\"id\" :  \"é✓\" }\n", false},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			cfg := &common.Configuration{}
			if r.optIn {
				cfg = carConfig("com.example.*")
			}
			got, err := deserializerFor(t, cfg).Deserialize([]byte(r.payload), schemaOf(r.schema))
			assertAccepted(t, got, err, r.payload)
		})
	}
}

// TestJsonDeserializer_MalformedSchemaText gives a schema definition that is
// not JSON. Java parses the schema text on every call and fails
// (JsonDeserializer.java:121), so every cell fails, whatever the settings.
func TestJsonDeserializer_MalformedSchemaText(t *testing.T) {
	rows := []struct {
		name       string
		resolution bool // Resolution on, allowlist "com.example.Car", Car registered.
		schema     string
	}{
		{"schema=malformed/resolution=off", false, `not json`},
		{"schema=malformed/resolution=on/registered", true, `not json`},
		{"schema=truncated-className/resolution=on", true, `{"className":"com.example.Car"`},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			noteDeviation(t, r.name)
			cfg := &common.Configuration{}
			if r.resolution {
				cfg = carConfig("com.example.Car")
			}
			got, err := deserializerFor(t, cfg).Deserialize([]byte(carPayload), schemaOf(r.schema))
			assertFailure(t, got, err, errSchemaText)
		})
	}
}

// TestJsonDeserializer_ConcurrentAccess shares one deserializer between
// goroutines. Half of them name a registered class and half do not, so the
// className cache sees reads and writes together.
func TestJsonDeserializer_ConcurrentAccess(t *testing.T) {
	d := deserializerFor(t, carConfig("com.example.Car"))
	testkit.RunConcurrently(t, 16, func(i int) {
		className := "com.example.Car"
		if i%2 == 1 {
			className = fmt.Sprintf("other.Class%d", i)
		}
		payload := fmt.Sprintf(`{"make":"m%d","wheels":%d}`, i, i)
		got, err := d.Deserialize([]byte(payload), schemaWithClassName(className))
		if err != nil {
			t.Errorf("worker %d: %v", i, err)
			return
		}
		if i%2 == 0 {
			assert.Equal(t, &car{Make: fmt.Sprintf("m%d", i), Wheels: i}, got, "worker %d", i)
			return
		}
		text, ok := got.(string)
		if !ok {
			t.Errorf("worker %d: got %T, want a string", i, got)
			return
		}
		assert.JSONEq(t, payload, text, "worker %d", i)
	})
}
