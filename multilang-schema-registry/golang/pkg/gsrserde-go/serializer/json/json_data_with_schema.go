package json

import (
	"fmt"
	"strings"
)

// JsonDataWithSchema wraps a JSON schema and a payload for serialization. Read
// them with Schema and Payload. A closure holds both, because fmt prints a func
// as an address under every verb. A string or pointer field would leak.
type JsonDataWithSchema struct {
	read func() (schema, payload string)
}

// NewJsonDataWithSchema returns an error for a blank schema, as Java does. The
// payload may be empty.
func NewJsonDataWithSchema(schema, payload string) (*JsonDataWithSchema, error) {
	if strings.TrimSpace(schema) == "" {
		return nil, fmt.Errorf("schema cannot be blank/empty/null")
	}

	return newJsonDataWithSchema(schema, payload), nil
}

// newJsonDataWithSchema builds a value without the blank-schema check, so that
// the serializer's own checks of an empty schema stay reachable from tests.
func newJsonDataWithSchema(schema, payload string) *JsonDataWithSchema {
	return &JsonDataWithSchema{read: func() (string, string) { return schema, payload }}
}

// Schema returns the JSON Schema text. A nil or zero value returns "".
func (j *JsonDataWithSchema) Schema() string {
	if j == nil || j.read == nil {
		return ""
	}
	schema, _ := j.read()
	return schema
}

// Payload returns the JSON document. A nil or zero value returns "".
func (j *JsonDataWithSchema) Payload() string {
	if j == nil || j.read == nil {
		return ""
	}
	_, payload := j.read()
	return payload
}

// String describes the value without its schema or payload, so that logging a
// value does not write customer data to a log. It reports only the lengths.
func (j *JsonDataWithSchema) String() string {
	if j == nil {
		return "JsonDataWithSchema(nil)"
	}
	return fmt.Sprintf("JsonDataWithSchema{schemaLength: %d, payloadLength: %d}",
		len(j.Schema()), len(j.Payload()))
}

// Format writes the String form for every verb, %#v included. It covers a
// value held directly, through a pointer, or in a slice, a map or a struct
// field. None of them prints the schema or the payload.
func (j JsonDataWithSchema) Format(f fmt.State, _ rune) {
	fmt.Fprint(f, (&j).String())
}
