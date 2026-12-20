package deserializer

import (
	"reflect"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

type facadeCar struct {
	Make   string `json:"make"`
	Wheels int    `json:"wheels"`
}

const facadeCarSchema = `{"type":"object","className":"com.example.Car","properties":{"make":{"type":"string"}}}`

func facadeJSONDeserializer(t *testing.T, gsr map[string]string, fake *fakeGlueClient) *Deserializer {
	t.Helper()
	definition := facadeCarSchema
	fake.On("GetSchemaVersion", mock.Anything, mock.Anything).Return(&glue.GetSchemaVersionOutput{
		SchemaDefinition: &definition,
		DataFormat:       types.DataFormatJson,
		SchemaArn:        ptr("arn:aws:glue:us-east-1:123456789012:schema/registry/cars"),
	}, nil)
	cfg := common.NewConfiguration(map[string]any{
		common.DataFormatTypeKey: common.DataFormatJSON,
		common.GSRConfigPathKey:  gsr,
		common.JsonClassTypesKey: map[string]reflect.Type{"com.example.Car": reflect.TypeOf(facadeCar{})},
	})
	d, err := NewDeserializerWithDecoder(cfg, newCoreDecoder(t, fake, nil))
	require.NoError(t, err)
	return d
}

func ptr(s string) *string { return &s }

// The registered type comes back through the facade only when the opt-in and
// the allowlist both allow the schema className.
func TestDeserialize_JSONClassNameDecodesIntoRegisteredType(t *testing.T) {
	frame := framePayload(t, knownJSONVersionID, []byte(`{"make":"x","wheels":4}`))

	on := facadeJSONDeserializer(t, map[string]string{
		"jsonClassNameResolutionEnabled": "true",
		"jsonClassNameAllowlist":         "com.example.*",
	}, &fakeGlueClient{})
	got, err := on.Deserialize("cars", frame)
	require.NoError(t, err)
	assert.Equal(t, &facadeCar{Make: "x", Wheels: 4}, got)

	off := facadeJSONDeserializer(t, map[string]string{}, &fakeGlueClient{})
	got, err = off.Deserialize("cars", frame)
	require.NoError(t, err)
	assert.Equal(t, `{"make":"x","wheels":4}`, got)
}

// Deserialize gives the payload and GetSchema gives the writer schema for one
// frame. Both read the schema through the same cache, so Glue is asked once.
func TestDeserializer_JSONDeserializeAndGetSchemaOnSameFrame(t *testing.T) {
	fake := &fakeGlueClient{}
	d := facadeJSONDeserializer(t, map[string]string{}, fake)
	payload := `{"make":"x","wheels":4}`
	frame := framePayload(t, knownJSONVersionID, []byte(payload))

	got, err := d.Deserialize("cars", frame)
	require.NoError(t, err)
	assert.Equal(t, payload, got)

	schema, err := d.GetSchema(frame)
	require.NoError(t, err)
	assert.Equal(t, facadeCarSchema, schema.SchemaDefinition)
	assert.Equal(t, "JSON", schema.DataFormat)
	assert.Equal(t, "cars", schema.SchemaName)
	assert.Equal(t, knownJSONVersionID, schema.SchemaVersionID)

	fake.AssertNumberOfCalls(t, "GetSchemaVersion", 1)
}
