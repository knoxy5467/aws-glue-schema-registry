package deserializer

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

func TestNewDeserializer_PassesClientOptions(t *testing.T) {
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_CONFIG_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fake-secret")

	fake := &fakeGlueClient{}
	definition := jsonSchemaDefinition
	fake.On("GetSchemaVersion", mock.Anything, mock.Anything).Return(&glue.GetSchemaVersionOutput{
		SchemaDefinition: &definition,
		DataFormat:       types.DataFormatJson,
	}, nil)

	cfg := common.NewConfiguration(map[string]any{
		common.DataFormatTypeKey: common.DataFormatJSON,
		common.GSRConfigPathKey:  map[string]string{"region": "us-east-1"},
	})
	d, err := NewDeserializer(cfg, gsrcore.WithGlueClient(fake))
	require.NoError(t, err)
	defer d.Close()

	payload := `{"name":"bob"}`
	got, err := d.Deserialize("orders", framePayload(t, knownJSONVersionID, []byte(payload)))
	require.NoError(t, err)
	assert.Equal(t, payload, got)
	fake.AssertNumberOfCalls(t, "GetSchemaVersion", 1)
}
