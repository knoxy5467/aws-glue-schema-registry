package json

import (
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewJsonDataWithSchema(t *testing.T) {
	tests := []struct {
		name        string
		schema      string
		payload     string
		expectError bool
	}{
		{"schema=object/payload=object", nameSchema, `{"name": "test"}`, false},
		{"schema=object/payload=empty", `{"type": "object"}`, "", false},
		{"schema=nested/payload=multiline", "{\n\t\"type\": \"object\",\n\t\"required\": [\"name\"]\n}", "{\n  \"name\": \"John Doe\"\n}", false},
		{"schema=empty", "", `{"name": "test"}`, true},
		{"schema=whitespace", "   \t\n  ", `{"name": "test"}`, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := NewJsonDataWithSchema(tt.schema, tt.payload)

			if tt.expectError {
				assert.Error(t, err)
				assert.Nil(t, result)
				assert.Contains(t, err.Error(), "schema cannot be blank/empty/null")
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, result)
				assert.Equal(t, tt.schema, result.Schema())
				assert.Equal(t, tt.payload, result.Payload())
			}
		})
	}
}

func TestJsonDataWithSchema_String(t *testing.T) {
	tests := []struct {
		name    string
		w       *JsonDataWithSchema
		want    string
		secrets []string
	}{
		{"value=normal", wrap(`{"type": "object"}`, `{"name": "test"}`),
			"JsonDataWithSchema{schemaLength: 18, payloadLength: 16}", []string{"object", "test"}},
		{"value=empty-fields", wrap("", ""), "JsonDataWithSchema{schemaLength: 0, payloadLength: 0}", nil},
		// The lengths count bytes: 7 for the quotes and the characters é and 世.
		{"value=multibyte-payload", wrap(`{"type":"string"}`, `"é世"`),
			"JsonDataWithSchema{schemaLength: 17, payloadLength: 7}", []string{"é世", "string"}},
		{"value=nil-receiver", nil, "JsonDataWithSchema(nil)", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.w.String()
			assert.Equal(t, tt.want, got)
			assert.Contains(t, got, "JsonDataWithSchema", "the type name is printed")
			for _, secret := range tt.secrets {
				assert.NotContains(t, got, secret, "the schema and the payload must not be printed")
			}
			if tt.w != nil {
				assert.Contains(t, got, fmt.Sprintf("schemaLength: %d", len(tt.w.Schema())), "the schema length is printed")
				assert.Contains(t, got, fmt.Sprintf("payloadLength: %d", len(tt.w.Payload())), "the payload length is printed")
			}
		})
	}
}

type (
	privPtr   struct{ w *JsonDataWithSchema }
	privVal   struct{ w JsonDataWithSchema }
	privSlice struct{ w []JsonDataWithSchema }
	privMap   struct{ w map[string]JsonDataWithSchema }
	nested    struct{ In privVal }
	field     struct{ W JsonDataWithSchema }
)

// allVerbs covers the verbs that print, the ones that reject a struct, and %w.
// Rejected verbs and unexported fields print raw, with no method run.
var allVerbs = []string{"%v", "%+v", "%s", "%#v", "%p", "%w", "%d", "%x", "%q", "%t", "%T"}

// No verb may print the schema or the payload. That holds for a value and a
// pointer, alone or in a slice, a map or a struct field, exported or not. A log
// line must not carry customer data. JsonDataWithSchema.java:30 prints both
// fields, but the Go type redacts them.
func TestJsonDataWithSchema_FormatKeepsDataOut(t *testing.T) {
	const secretSchema, secretPayload = "SECRET-SCHEMA", "SECRET-PAYLOAD"
	const redacted = "JsonDataWithSchema{schemaLength: 13, payloadLength: 14}"
	w := wrap(secretSchema, secretPayload)
	holders := []struct {
		name string
		v    any
		// want is the exact text under %v and %s, empty where fmt skips Format.
		want string
	}{
		{"holder=pointer", w, redacted},
		{"holder=value", *w, redacted},
		{"holder=slice-of-values", []JsonDataWithSchema{*w}, "[" + redacted + "]"},
		{"holder=slice-of-pointers", []*JsonDataWithSchema{w}, "[" + redacted + "]"},
		{"holder=map-of-values", map[string]JsonDataWithSchema{"k": *w}, "map[k:" + redacted + "]"},
		{"holder=map-of-pointers", map[string]*JsonDataWithSchema{"k": w}, "map[k:" + redacted + "]"},
		{"holder=field-value", field{*w}, "{" + redacted + "}"},
		{"holder=pointer-to-field-value", &field{*w}, "&{" + redacted + "}"},
		{"holder=error-from-value", fmt.Errorf("failed on %v", *w), ""},
		{"holder=unexported-pointer", privPtr{w}, ""},
		{"holder=unexported-value", privVal{*w}, ""},
		{"holder=pointer-to-unexported-value", &privVal{*w}, ""},
		{"holder=unexported-slice", privSlice{[]JsonDataWithSchema{*w}}, ""},
		{"holder=unexported-map", privMap{map[string]JsonDataWithSchema{"k": *w}}, ""},
		{"holder=nested-unexported", nested{privVal{*w}}, ""},
	}
	hexSchema := hex.EncodeToString([]byte(secretSchema))
	hexPayload := hex.EncodeToString([]byte(secretPayload))
	for _, h := range holders {
		for _, verb := range allVerbs {
			t.Run(h.name+"/verb="+verb, func(t *testing.T) {
				for _, got := range []string{fmt.Sprintf(verb, h.v), fmt.Errorf(verb, h.v).Error()} {
					assert.NotContains(t, got, secretSchema, "the schema must not be printed")
					assert.NotContains(t, got, secretPayload, "the payload must not be printed")
					assert.NotContains(t, strings.ToLower(got), hexSchema, "the schema must not be printed as hex")
					assert.NotContains(t, strings.ToLower(got), hexPayload, "the payload must not be printed as hex")
				}
				if h.want == "" || !strings.Contains("%v%+v%s%#v", verb) {
					return
				}
				got := fmt.Sprintf(verb, h.v)
				assert.Contains(t, got, redacted)
				if verb == "%v" || verb == "%s" {
					assert.Equal(t, h.want, got)
				}
			})
		}
	}
	requirePinned(t, 0)
}

// A nil pointer does not panic under any verb, and what it prints says nil.
func TestJsonDataWithSchema_FormatOfNilPointer(t *testing.T) {
	for _, verb := range []string{"%v", "%+v", "%s", "%#v"} {
		t.Run("verb="+verb, func(t *testing.T) {
			var w *JsonDataWithSchema

			require.NotPanics(t, func() { assert.Contains(t, fmt.Sprintf(verb, w), "nil") })
		})
	}
	for _, verb := range allVerbs {
		t.Run("any-verb="+verb, func(t *testing.T) {
			var w *JsonDataWithSchema

			require.NotPanics(t, func() { _ = fmt.Sprintf(verb, w) })
		})
	}
}

// The parts are read through Schema and Payload. A nil value and a zero value
// have neither, and neither panics.
func TestJsonDataWithSchema_Accessors(t *testing.T) {
	w, err := NewJsonDataWithSchema(`{"type":"object"}`, `{"a":1}`)
	require.NoError(t, err)
	assert.Equal(t, `{"type":"object"}`, w.Schema())
	assert.Equal(t, `{"a":1}`, w.Payload())
	for name, empty := range map[string]*JsonDataWithSchema{"nil": nil, "zero": {}} {
		t.Run(name, func(t *testing.T) {
			assert.Empty(t, empty.Schema())
			assert.Empty(t, empty.Payload())
		})
	}
}
