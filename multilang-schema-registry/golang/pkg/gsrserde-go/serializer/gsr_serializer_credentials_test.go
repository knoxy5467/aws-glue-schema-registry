package serializer

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

// The credentials provider in the configuration must reach the Glue client
// that NewSerializer builds.
func TestNewSerializer_UsesCredentialsProviderFromConfiguration(t *testing.T) {
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_CONFIG_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fake-secret")

	var mu sync.Mutex
	var auth []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		auth = append(auth, r.Header.Get("Authorization"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"__type":"InvalidInputException","Message":"stop"}`))
	}))
	defer srv.Close()

	cfg := common.NewConfiguration(map[string]any{
		common.DataFormatTypeKey: common.DataFormatAvro,
		common.CredentialsProviderKey: credentials.NewStaticCredentialsProvider(
			"AKIAIOSFODNN7INJECT", "injected-secret", ""),
		common.GSRConfigPathKey: map[string]string{"region": "us-east-1", "endpoint": srv.URL},
	})
	require.NoError(t, cfg.Validate())
	s, err := NewSerializer(cfg)
	require.NoError(t, err)
	defer s.Close()

	record, _ := avroTestRecord()
	_, err = s.Serialize("orders", record)
	require.Error(t, err)

	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, auth)
	require.Contains(t, auth[0], "Credential=AKIAIOSFODNN7INJECT/")
}
