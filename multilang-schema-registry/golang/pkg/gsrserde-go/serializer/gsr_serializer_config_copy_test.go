package serializer

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

// The serializer keeps its own copy of the configuration. A change to the
// caller's value, or to the copy it returns, must not reach it.
func TestSerializer_ConfigurationIsCopied(t *testing.T) {
	cfg := configFor(common.DataFormatAvro, map[string]string{"schemaName": "fixed"})
	s, err := NewSerializerWithEncoder(cfg, newCoreEncoder(t, &fakeGlueClient{}))
	require.NoError(t, err)

	cfg.DataFormat = common.DataFormatJSON
	cfg.GsrConfig["schemaName"] = "changed"
	require.Equal(t, common.DataFormatAvro, s.GetConfiguration().DataFormat)
	require.Equal(t, "fixed", s.GetConfiguration().GsrConfig["schemaName"])

	got := s.GetConfiguration()
	got.DataFormat = common.DataFormatProtobuf
	got.GsrConfig["schemaName"] = "other"
	require.Equal(t, common.DataFormatAvro, s.GetConfiguration().DataFormat)
	require.Equal(t, "fixed", s.GetConfiguration().GsrConfig["schemaName"])

	record, _ := avroTestRecord()
	schema, err := s.schemaFromData(record, "topic")
	require.NoError(t, err)
	require.Equal(t, "AVRO", schema.DataFormat)
	require.Equal(t, "fixed", schema.SchemaName)
}
