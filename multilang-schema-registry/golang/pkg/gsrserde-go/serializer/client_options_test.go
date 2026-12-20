package serializer

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

type countingTransport struct{ requests atomic.Int32 }

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.requests.Add(1)
	return http.DefaultTransport.RoundTrip(r)
}

func clientOptionsEnv(t *testing.T) {
	t.Helper()
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_CONFIG_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fake-secret")
}

func TestNewSerializer_PassesClientOptions(t *testing.T) {
	clientOptionsEnv(t)

	t.Run("the HTTP client carries the Glue requests", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/x-amz-json-1.1")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"__type":"InvalidInputException","Message":"stop"}`))
		}))
		defer srv.Close()
		transport := &countingTransport{}

		cfg := common.NewConfiguration(map[string]any{
			common.DataFormatTypeKey: common.DataFormatAvro,
			common.GSRConfigPathKey:  map[string]string{"region": "us-east-1", "endpoint": srv.URL},
		})
		s, err := NewSerializer(cfg, gsrcore.WithHTTPClient(&http.Client{Transport: transport}))
		require.NoError(t, err)
		defer s.Close()
		record, _ := avroTestRecord()
		_, err = s.Serialize("orders", record)
		require.Error(t, err)
		assert.Positive(t, transport.requests.Load())
	})

	t.Run("the Glue client answers the lookups", func(t *testing.T) {
		const versionID = "55555555-5555-5555-5555-555555555555"
		fake := &fakeGlueClient{}
		id := versionID
		fake.On("GetSchemaByDefinition", mock.Anything, mock.Anything).Return(&glue.GetSchemaByDefinitionOutput{
			SchemaVersionId: &id,
			Status:          types.SchemaVersionStatusAvailable,
		}, nil)

		cfg := common.NewConfiguration(map[string]any{
			common.DataFormatTypeKey: common.DataFormatAvro,
			common.GSRConfigPathKey:  map[string]string{"region": "us-east-1"},
		})
		s, err := NewSerializer(cfg, gsrcore.WithGlueClient(fake))
		require.NoError(t, err)
		defer s.Close()
		record, _ := avroTestRecord()
		out, err := s.Serialize("orders", record)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, len(out), gsrcore.WireFormatHeaderSize)
		fake.AssertNumberOfCalls(t, "GetSchemaByDefinition", 1)
	})
}
