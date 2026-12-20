package deserializer

import (
	"reflect"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	hambaavro "github.com/hamba/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

type specificOrder struct {
	ID int64 `avro:"id"`
}

type specificCustomer struct {
	Name string `avro:"name"`
}

// One deserializer reads two record types from one topic. Each message picks
// its Go type through the full name of its writer schema.
func TestDeserialize_SpecificRecordTwoTypesOneDeserializer(t *testing.T) {
	const (
		orderVersion    = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
		customerVersion = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
		orderSchema     = `{"type":"record","name":"Order","namespace":"com.example","fields":[{"name":"id","type":"long"}]}`
		customerSchema  = `{"type":"record","name":"Customer","namespace":"com.example","fields":[{"name":"name","type":"string"}]}`
	)
	fake := &fakeGlueClient{}
	serve := func(versionID, definition string) {
		fake.On("GetSchemaVersion", mock.Anything, mock.MatchedBy(func(in *glue.GetSchemaVersionInput) bool {
			return *in.SchemaVersionId == versionID
		})).Return(&glue.GetSchemaVersionOutput{SchemaDefinition: &definition, DataFormat: types.DataFormatAvro}, nil)
	}
	serve(orderVersion, orderSchema)
	serve(customerVersion, customerSchema)

	cfg := common.NewConfiguration(map[string]any{
		common.AvroRecordTypeKey: common.AvroRecordTypeSpecific,
		common.AvroSpecificTypesKey: map[string]reflect.Type{
			"com.example.Order":    reflect.TypeOf(specificOrder{}),
			"com.example.Customer": reflect.TypeOf(specificCustomer{}),
		},
	})
	d, err := NewDeserializerWithDecoder(cfg, newCoreDecoder(t, fake, nil))
	require.NoError(t, err)

	encode := func(schema string, value any) []byte {
		parsed, err := hambaavro.Parse(schema)
		require.NoError(t, err)
		out, err := hambaavro.Marshal(parsed, value)
		require.NoError(t, err)
		return out
	}

	order, err := d.Deserialize("orders", framePayload(t, orderVersion, encode(orderSchema, map[string]any{"id": int64(42)})))
	require.NoError(t, err)
	assert.Equal(t, &specificOrder{ID: 42}, order)

	customer, err := d.Deserialize("orders", framePayload(t, customerVersion, encode(customerSchema, map[string]any{"name": "ada"})))
	require.NoError(t, err)
	assert.Equal(t, &specificCustomer{Name: "ada"}, customer)
}
