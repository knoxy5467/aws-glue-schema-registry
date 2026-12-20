package serializer

import (
	"reflect"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer"
)

type orderedCar struct {
	Make   string `json:"make"`
	Wheels int    `json:"wheels"`
}

const orderedCarSchema = `{"type":"object","className":"com.example.Car","properties":{"make":{"type":"string"},"wheels":{"type":"integer"}},"required":["make"]}`

func (orderedCar) JsonSchema() string { return orderedCarSchema }

// A Go value that supplies its schema goes through the serializer, and the
// frame reads back into the same type through the className registration.
func TestSerialize_JsonSchemaProviderRoundTripIntoClassType(t *testing.T) {
	const versionID = "99999999-9999-9999-9999-999999999999"
	id := versionID
	definition := orderedCarSchema
	fake := &fakeGlueClient{}
	fake.On("GetSchemaByDefinition", mock.Anything, mock.MatchedBy(func(in *glue.GetSchemaByDefinitionInput) bool {
		return *in.SchemaDefinition == orderedCarSchema
	})).Return(&glue.GetSchemaByDefinitionOutput{SchemaVersionId: &id, Status: types.SchemaVersionStatusAvailable}, nil)
	fake.On("GetSchemaVersion", mock.Anything, mock.Anything).Return(&glue.GetSchemaVersionOutput{
		SchemaDefinition: &definition,
		DataFormat:       types.DataFormatJson,
	}, nil)

	enc, err := gsrcore.NewGsrEncoderForTest(fake, gsrcore.GsrEncoderOptions{RegistryName: "r"})
	require.NoError(t, err)
	s, err := NewSerializerWithEncoder(common.NewConfiguration(map[string]any{common.DataFormatTypeKey: common.DataFormatJSON}), enc)
	require.NoError(t, err)

	frame, err := s.Serialize("cars", orderedCar{Make: "x", Wheels: 4})
	require.NoError(t, err)

	dec, err := gsrcore.NewGsrDecoderForTest(fake, gsrcore.GsrDecoderOptions{RegistryName: "r"})
	require.NoError(t, err)
	d, err := deserializer.NewDeserializerWithDecoder(common.NewConfiguration(map[string]any{
		common.GSRConfigPathKey: map[string]string{
			"jsonClassNameResolutionEnabled": "true",
			"jsonClassNameAllowlist":         "com.example.Car",
		},
		common.JsonClassTypesKey: map[string]reflect.Type{"com.example.Car": reflect.TypeOf(orderedCar{})},
	}), dec)
	require.NoError(t, err)

	got, err := d.Deserialize("cars", frame)
	require.NoError(t, err)
	assert.Equal(t, &orderedCar{Make: "x", Wheels: 4}, got)
}
