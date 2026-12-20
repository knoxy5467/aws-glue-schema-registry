package avro

import (
	"fmt"
	"reflect"
	"testing"

	hambaavro "github.com/hamba/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/avrotest"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

type orderRecord struct {
	ID int64 `avro:"id"`
}

type customerRecord struct {
	Name string `avro:"name"`
}

const (
	orderSchema    = `{"type":"record","name":"Order","namespace":"com.example","fields":[{"name":"id","type":"long"}]}`
	customerSchema = `{"type":"record","name":"Customer","namespace":"com.example","fields":[{"name":"name","type":"string"}]}`
	otherSchema    = `{"type":"record","name":"Other","namespace":"com.example","fields":[{"name":"name","type":"string"}]}`
)

// recordTarget is the Go struct of the record writer in the type grid.
type recordTarget struct {
	Name string `avro:"name"`
}

// Each writer pairs a schema with the Go type that decodes it.
var typeGridWriters = []struct {
	name, def string
	in        interface{}
	typ       reflect.Type
}{
	{"record", `{"type":"record","name":"TestRecord","fields":[{"name":"name","type":"string"}]}`, m{"name": "alice"}, reflect.TypeOf(recordTarget{})},
	{"string", `"string"`, "alice", reflect.TypeOf("")},
}

// The record type decides the result. Unset and generic ignore the
// configured type. Specific needs one, and strips every pointer level.
func TestAvroDeserializer_RecordTypeGrid(t *testing.T) {
	modes := []struct {
		name string
		kind common.AvroRecordType
		// depth is the pointer depth of the configured type, or -1 for none.
		depth int
	}{
		{"unset/none", common.AvroRecordTypeUnknown, -1},
		{"unset/T", common.AvroRecordTypeUnknown, 0},
		{"generic/T", common.AvroRecordTypeGeneric, 0},
		{"specific/none", common.AvroRecordTypeSpecific, -1},
		{"specific/T", common.AvroRecordTypeSpecific, 0},
		{"specific/*T", common.AvroRecordTypeSpecific, 1},
		{"specific/**T", common.AvroRecordTypeSpecific, 2},
	}
	for _, w := range typeGridWriters {
		body := avrotest.Encode(t, w.def, w.in)
		for _, mode := range modes {
			for _, reader := range []string{"none", "identical"} {
				t.Run(fmt.Sprintf("mode=%s/writer=%s/reader=%s", mode.name, w.name, reader), func(t *testing.T) {
					cfg := readerFor(reader, w.def)
					cfg.AvroRecordType = mode.kind
					configured := w.typ
					for i := 0; i < mode.depth; i++ {
						configured = reflect.PointerTo(configured)
					}
					if mode.depth >= 0 {
						cfg.AvroSpecificType = configured
					}
					got, err := newDeserializer(t, cfg).Deserialize(body, schemaOf(w.def))
					switch {
					case mode.kind == common.AvroRecordTypeSpecific && mode.depth < 0:
						assertErr(t, err, errWant{
							is:    []error{ErrMissingAvroSpecificType},
							isNot: []error{ErrAvroSpecificTypeNotRegistered},
							gsr:   true,
							text:  "SPECIFIC_RECORD requires AvroSpecificType",
						})
						assert.Nil(t, got)
					case mode.kind == common.AvroRecordTypeSpecific:
						want := reflect.New(w.typ)
						require.NoError(t, err)
						require.NoError(t, hambaUnmarshal(w.def, body, want.Interface()))
						assert.Equal(t, want.Interface(), got)
					default:
						require.NoError(t, err)
						assert.Equal(t, refDecode(t, w.def, body), got)
					}
				})
			}
		}
	}
}

func TestAvroDeserializer_SpecificTypesMap(t *testing.T) {
	order := m{"id": int64(7)}
	customer := m{"name": "ada"}
	rows := []struct {
		name     string
		kind     common.AvroRecordType
		types    map[string]reflect.Type
		fallback reflect.Type
		schema   string
		in       m
		want     interface{}
		wantErr  *errWant
	}{
		{"entry-value-type", common.AvroRecordTypeSpecific, map[string]reflect.Type{"com.example.Order": reflect.TypeOf(orderRecord{})},
			nil, orderSchema, order, &orderRecord{ID: 7}, nil},
		{"entry-pointer-type", common.AvroRecordTypeSpecific, map[string]reflect.Type{"com.example.Customer": reflect.TypeOf(&customerRecord{})},
			nil, customerSchema, customer, &customerRecord{Name: "ada"}, nil},
		{"entry-wins-over-fallback", common.AvroRecordTypeSpecific, map[string]reflect.Type{"com.example.Order": reflect.TypeOf(orderRecord{})},
			reflect.TypeOf(customerRecord{}), orderSchema, order, &orderRecord{ID: 7}, nil},
		{"unlisted-uses-fallback", common.AvroRecordTypeSpecific, map[string]reflect.Type{"com.example.Order": reflect.TypeOf(orderRecord{})},
			reflect.TypeOf(customerRecord{}), otherSchema, customer, &customerRecord{Name: "ada"}, nil},
		{"unregistered-name", common.AvroRecordTypeSpecific, map[string]reflect.Type{"com.example.Order": reflect.TypeOf(orderRecord{})},
			nil, otherSchema, customer, nil, &errWant{
				is: []error{ErrAvroSpecificTypeNotRegistered, ErrMissingAvroSpecificType}, text: "com.example.Other"}},
		{"no-map-keeps-missing-type-error", common.AvroRecordTypeSpecific, nil,
			nil, orderSchema, order, nil, &errWant{
				is: []error{ErrMissingAvroSpecificType}, isNot: []error{ErrAvroSpecificTypeNotRegistered}}},
		{"generic-ignores-map", common.AvroRecordTypeGeneric, map[string]reflect.Type{"com.example.Order": reflect.TypeOf(orderRecord{})},
			nil, orderSchema, order, order, nil},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &common.Configuration{AvroRecordType: tc.kind, AvroSpecificTypes: tc.types, AvroSpecificType: tc.fallback}
			body, err := hambaavro.Marshal(hambaavro.MustParse(tc.schema), tc.in)
			require.NoError(t, err)
			got, err := newDeserializer(t, cfg).Deserialize(body, schemaOf(tc.schema))
			if tc.wantErr != nil {
				assertErr(t, err, *tc.wantErr)
				assert.Nil(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}
