package gsrserde

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// hermeticAWSEnv isolates the test from the developer's AWS setup: static
// fake credentials, no instance metadata, and empty shared config files.
func hermeticAWSEnv(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	empty := func(name string) string {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, nil, 0o600))
		return p
	}
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_CONFIG_FILE", empty("config"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", empty("credentials"))
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fake-secret")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
}

// useTestRegion is hermeticAWSEnv plus a region from AWS_REGION.
func useTestRegion(t *testing.T) {
	t.Helper()
	hermeticAWSEnv(t)
	t.Setenv("AWS_REGION", "us-east-1")
}

// callGetSchemaVersion issues one Glue call through client.
func callGetSchemaVersion(client *glue.Client) error {
	_, err := client.GetSchemaVersion(context.Background(), &glue.GetSchemaVersionInput{
		SchemaVersionId: aws.String("00000000-0000-0000-0000-000000000001"),
	})
	return err
}

// TestEndpoint_AppliedToGlueClient shows that the endpoint key reaches the
// Glue client: the request lands on a local test server.
func TestEndpoint_AppliedToGlueClient(t *testing.T) {
	useTestRegion(t)

	var hits atomic.Int32
	var target atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		target.Store(r.Header.Get("X-Amz-Target"))
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	cfg, err := LoadConfigFromMap(map[string]string{ConfigKeyEndpoint: srv.URL})
	require.NoError(t, err)

	require.NoError(t, callGetSchemaVersion(glue.NewFromConfig(cfg.AWSConfig)))
	assert.Equal(t, int32(1), hits.Load())
	assert.Equal(t, "AWSGlue.GetSchemaVersion", target.Load())
}
