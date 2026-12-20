package serializer

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/avro"
	gsrjson "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/json"
)

// A typed nil wrapper passes the type assertion in the format layer. It must
// come back as the nil-data error, not as a nil dereference.
func TestSerializer_TypedNilWrappersAreRejected(t *testing.T) {
	tests := map[string]struct {
		config *common.Configuration
		data   interface{}
	}{
		"avro": {avroConfig(), (*avro.AvroRecord)(nil)},
		"json": {jsonConfig(), (*gsrjson.JsonDataWithSchema)(nil)},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			s, err := NewSerializerWithEncoder(tc.config, newCoreEncoder(t, &fakeGlueClient{}))
			require.NoError(t, err)

			require.NotPanics(t, func() {
				require.ErrorIs(t, s.ValidateData(tc.data), ErrNilData)

				_, err := s.Serialize("topic", tc.data)
				require.Error(t, err)

				_, err = s.formatSerializer.GetSchemaDefinition(tc.data)
				require.Error(t, err)
				require.Error(t, s.formatSerializer.ValidateObject(tc.data))
				require.Error(t, s.formatSerializer.SetAdditionalSchemaInfo(tc.data, nil))
			})
		})
	}
}

// ValidateData runs the serialization the format layer runs, so data that
// cannot be serialized does not pass.
func TestValidateData_RunsFormatSerialization(t *testing.T) {
	t.Run("avro record that does not match its schema", func(t *testing.T) {
		s, err := NewSerializerWithEncoder(avroConfig(), newCoreEncoder(t, &fakeGlueClient{}))
		require.NoError(t, err)
		record, _ := avroTestRecord()
		require.NoError(t, s.ValidateData(record))

		wrong := avro.NewAvroRecord(record.Schema(), map[string]any{"message": 42})
		require.NoError(t, s.formatSerializer.ValidateObject(wrong), "the object check alone accepts it")
		require.Error(t, s.ValidateData(wrong))
	})

	t.Run("json payload that does not match its schema", func(t *testing.T) {
		s, err := NewSerializerWithEncoder(jsonConfig(), newCoreEncoder(t, &fakeGlueClient{}))
		require.NoError(t, err)
		schema := `{"type":"object","properties":{"name":{"type":"string"}},"required":["name"]}`

		ok, err := gsrjson.NewJsonDataWithSchema(schema, `{"name":"bob"}`)
		require.NoError(t, err)
		require.NoError(t, s.ValidateData(ok))

		for name, payload := range map[string]string{"empty": "", "missing field": `{}`, "wrong type": `{"name":1}`} {
			bad, err := gsrjson.NewJsonDataWithSchema(schema, payload)
			require.NoError(t, err)
			require.Error(t, s.ValidateData(bad), name)
		}
	})
}
