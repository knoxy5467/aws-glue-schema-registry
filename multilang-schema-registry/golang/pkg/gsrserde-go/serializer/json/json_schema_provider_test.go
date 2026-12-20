package json

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

const providedCarSchema = `{"type":"object","properties":{"make":{"type":"string"},"wheels":{"type":"integer","minimum":1}},"required":["make"],"additionalProperties":false}`

type providedCar struct {
	Make   string `json:"make"`
	Wheels int    `json:"wheels"`
}

func (providedCar) JsonSchema() string { return providedCarSchema }

type pointerCar struct {
	Make string `json:"make"`
}

func (*pointerCar) JsonSchema() string { return providedCarSchema }

type blankSchemaCar struct{}

func (blankSchemaCar) JsonSchema() string { return "  " }

type notJSONSchemaCar struct{}

func (notJSONSchemaCar) JsonSchema() string { return "{not json" }

type unmarshalableCar struct{ Ch chan int }

func (unmarshalableCar) JsonSchema() string { return providedCarSchema }

// providerMethods are the methods that take a value that supplies its schema.
var providerMethods = []struct {
	name string
	call func(s *JsonSerializer, v any) error
}{
	{"Serialize", func(s *JsonSerializer, v any) error { _, err := s.Serialize(v); return err }},
	{"GetSchemaDefinition", func(s *JsonSerializer, v any) error { _, err := s.GetSchemaDefinition(v); return err }},
	{"ValidateObject", func(s *JsonSerializer, v any) error { return s.ValidateObject(v) }},
	{"SetAdditionalSchemaInfo", func(s *JsonSerializer, v any) error { return s.SetAdditionalSchemaInfo(v, &gsrcore.Schema{}) }},
}

func TestJsonSerializer_SchemaProviderValueIsMarshalled(t *testing.T) {
	t.Run("method=Serialize/value=value-receiver", func(t *testing.T) {
		s := mustNewJsonSerializer(t, &common.Configuration{})

		out, err := s.Serialize(providedCar{Make: "x", Wheels: 4})

		require.NoError(t, err)
		assert.JSONEq(t, `{"make":"x","wheels":4}`, string(out))
	})
	t.Run("method=Serialize/value=pointer-receiver", func(t *testing.T) {
		s := mustNewJsonSerializer(t, &common.Configuration{})

		out, err := s.Serialize(&pointerCar{Make: "y"})

		require.NoError(t, err)
		assert.Equal(t, `{"make":"y"}`, string(out))
	})
	t.Run("method=GetSchemaDefinition", func(t *testing.T) {
		s := mustNewJsonSerializer(t, &common.Configuration{})

		schema, err := s.GetSchemaDefinition(providedCar{})

		require.NoError(t, err)
		assert.Equal(t, providedCarSchema, schema)
	})
	t.Run("method=ValidateObject", func(t *testing.T) {
		s := mustNewJsonSerializer(t, &common.Configuration{})

		require.NoError(t, s.ValidateObject(providedCar{Make: "x", Wheels: 4}))
	})
	t.Run("method=SetAdditionalSchemaInfo", func(t *testing.T) {
		s := mustNewJsonSerializer(t, &common.Configuration{})
		info := &gsrcore.Schema{}

		require.NoError(t, s.SetAdditionalSchemaInfo(providedCar{}, info))

		assert.Equal(t, "JSON", info.DataFormat)
		assert.Equal(t, "JsonSchemaProvider", info.AdditionalInfo)
	})
}

// Each method refuses a value that breaks the schema, a blank schema, a schema
// that is not JSON and a value that cannot be marshalled. An empty is means
// any error.
func TestJsonSerializer_SchemaProviderInvalidValueRejected(t *testing.T) {
	serialize, schemaOf, validateObject := providerMethods[0].call, providerMethods[1].call, providerMethods[2].call
	tests := []struct {
		name  string
		call  func(s *JsonSerializer, v any) error
		value any
		is    []error
	}{
		{"method=Serialize/value=below-minimum", serialize, providedCar{Make: "x", Wheels: 0}, []error{ErrValidation}},
		{"method=Serialize/value=blank-schema", serialize, blankSchemaCar{}, []error{ErrInvalidSchema}},
		{"method=GetSchemaDefinition/value=blank-schema", schemaOf, blankSchemaCar{}, []error{ErrInvalidSchema}},
		{"method=ValidateObject/value=blank-schema", validateObject, blankSchemaCar{}, []error{ErrInvalidSchema}},
		{"method=Serialize/value=schema-not-json", serialize, notJSONSchemaCar{}, nil},
		{"method=ValidateObject/value=schema-not-json", validateObject, notJSONSchemaCar{}, nil},
		{"method=Serialize/value=unmarshalable", serialize, unmarshalableCar{}, []error{ErrSerialization}},
		{"method=ValidateObject/value=unmarshalable", validateObject, unmarshalableCar{}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := mustNewJsonSerializer(t, &common.Configuration{})

			err := tt.call(s, tt.value)

			require.Error(t, err)
			assert.ErrorIs(t, err, gsrcore.ErrGSR)
			for _, target := range tt.is {
				assert.ErrorIs(t, err, target)
			}
		})
	}
}

func TestJsonSerializer_SchemaProviderNilPointerIsNilData(t *testing.T) {
	for _, m := range providerMethods {
		t.Run("method="+m.name, func(t *testing.T) {
			s := mustNewJsonSerializer(t, &common.Configuration{})
			var nilCar *pointerCar

			assert.ErrorIs(t, m.call(s, nilCar), ErrNilData)
		})
	}
}

// A value that is neither a JsonDataWithSchema nor a provider has no schema
// to check against, so it is still rejected.
func TestJsonSerializer_PlainValueWithoutSchemaRejected(t *testing.T) {
	plains := []struct {
		name  string
		value any
	}{
		{"value=map", map[string]interface{}{"make": "x"}},
		{"value=struct", struct{ Make string }{"x"}},
		{"value=string", "text"},
		{"value=int", 7},
	}
	for _, plain := range plains {
		for _, m := range providerMethods {
			t.Run(plain.name+"/method="+m.name, func(t *testing.T) {
				s := mustNewJsonSerializer(t, &common.Configuration{})

				assert.ErrorIs(t, m.call(s, plain.value), ErrInvalidJsonData)
			})
		}
	}
}

// ValidateObject should check the marshalled value against the schema of the
// provider, as Serialize does and as Java does. Today it does not.
func TestJsonSerializer_ValidateObjectChecksProviderValue(t *testing.T) {
	tests := []struct {
		name  string
		value providedCar
		valid bool
	}{
		{"value=valid", providedCar{Make: "x", Wheels: 4}, true},
		{"value=wheels-below-minimum", providedCar{Make: "x", Wheels: 0}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := mustNewJsonSerializer(t, &common.Configuration{})

			err := s.ValidateObject(tt.value)

			if tt.valid {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.ErrorIs(t, err, ErrValidation, "wheels is below the minimum")
		})
	}
	requirePinned(t, 0)
}
