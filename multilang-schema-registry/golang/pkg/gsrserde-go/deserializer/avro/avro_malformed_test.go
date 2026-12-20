package avro

import (
	"testing"

	"github.com/stretchr/testify/assert"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// Every body below is corrupt under its schema, and each ends in the same
// error chain. A body that ends early fails too, as the Java reader fails
// with an end of stream error (AvroDeserializer.java:96).
func TestAvroDeserializer_MalformedBodies(t *testing.T) {
	const rec = `{"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}`
	rows := []struct {
		name, schema string
		body         []byte
	}{
		{"string-length-beyond-limit", malformedSchema, malformedBody},
		{"union-index-out-of-range", `["null","int"]`, []byte{0x06}},
		{"enum-index-out-of-range", `{"type":"enum","name":"E","symbols":["A"]}`, []byte{0x06}},
		{"boolean-out-of-range", `"boolean"`, []byte{0x02}},
		{"record-second-field-missing", rec, []byte{0x02}},
		{"record-string-cut-short", rec, []byte{0x02, 0x04, 'x'}},
		{"int-varint-cut", `"int"`, []byte{0x80}},
		{"long-varint-cut", `"long"`, []byte{0x80}},
		{"string-length-without-bytes", `"string"`, []byte{0x02}},
		{"array-count-without-items", `{"type":"array","items":"int"}`, []byte{0x04, 0x02}},
		{"map-key-without-value", `{"type":"map","values":"int"}`, []byte{0x02, 0x02, 'k'}},
		{"union-index-without-value", `["null","int"]`, []byte{0x02}},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			got, err := newDeserializer(t, nil).Deserialize(tc.body, schemaOf(tc.schema))
			assertErr(t, err, errWant{
				is:  []error{gsrcore.ErrMalformedAvro, ErrDeserializationFailed, ErrInvalidAvroData, ErrDeserialization},
				gsr: true,
				as:  true,
			})
			assert.Nil(t, got)
		})
	}
}
