package deserializer

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

// userAgentOf builds a deserializer from the configuration values, reads one
// GSR frame and returns the User-Agent header of the Glue request.
func userAgentOf(t *testing.T, values map[string]any) string {
	t.Helper()
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_CONFIG_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fake-secret")

	var mu sync.Mutex
	var userAgent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		userAgent = r.Header.Get("User-Agent")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"__type":"InvalidInputException","Message":"stop"}`))
	}))
	defer srv.Close()

	values[common.DataFormatTypeKey] = common.DataFormatJSON
	if _, ok := values[common.GSRConfigPathKey]; !ok {
		values[common.GSRConfigPathKey] = map[string]string{}
	}
	gsr := values[common.GSRConfigPathKey].(map[string]string)
	gsr["region"], gsr["endpoint"] = "us-east-1", srv.URL

	cfg := common.NewConfiguration(values)
	require.NoError(t, cfg.Validate())
	d, err := NewDeserializer(cfg)
	require.NoError(t, err)
	defer d.Close()

	_, err = d.Deserialize("orders", framePayload(t, knownJSONVersionID, []byte(`{}`)))
	require.Error(t, err)

	mu.Lock()
	defer mu.Unlock()
	return userAgent
}

func TestNewDeserializer_SecondaryDeserializerSetsSecdeserFlag(t *testing.T) {
	t.Run("a secondary deserializer sets the flag", func(t *testing.T) {
		ua := userAgentOf(t, map[string]any{common.SecondaryDeserializerKey: &recordingSecondary{}})
		assert.Contains(t, ua, "secdeser/1")
	})
	t.Run("none leaves the flag off", func(t *testing.T) {
		ua := userAgentOf(t, map[string]any{})
		assert.Contains(t, ua, "secdeser/0")
	})
	t.Run("a Java class name in the GsrConfig map does not set it", func(t *testing.T) {
		ua := userAgentOf(t, map[string]any{
			common.GSRConfigPathKey: map[string]string{common.SecondaryDeserializerKey: "com.example.Deserializer"},
		})
		assert.Contains(t, ua, "secdeser/0")
	})
}
