package deserializer

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

func TestDeserializer_ConfigurationIsCopied(t *testing.T) {
	cfg := jsonConfig()
	cfg.GsrConfig = map[string]string{"region": "us-east-1"}
	d, err := NewDeserializerWithDecoder(cfg, primedJSONDecoder(t))
	require.NoError(t, err)

	cfg.DataFormat = common.DataFormatAvro
	cfg.GsrConfig["region"] = "changed"
	require.Equal(t, common.DataFormatJSON, d.GetConfiguration().DataFormat)
	require.Equal(t, "us-east-1", d.GetConfiguration().GsrConfig["region"])

	got := d.GetConfiguration()
	got.DataFormat = common.DataFormatProtobuf
	got.GsrConfig["region"] = "other"
	require.Equal(t, common.DataFormatJSON, d.GetConfiguration().DataFormat)
	require.Equal(t, "us-east-1", d.GetConfiguration().GsrConfig["region"])
}
