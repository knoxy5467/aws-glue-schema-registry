package gsrserde

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestProxy_KeepsSDKTransportDefaults checks that setting proxyUrl changes
// only the proxy and leaves the SDK's transport defaults in place.
func TestProxy_KeepsSDKTransportDefaults(t *testing.T) {
	useTestRegion(t)

	cfg, err := LoadConfigFromMap(map[string]string{ConfigKeyProxyURL: "http://proxy.local:8888"})
	require.NoError(t, err)

	client, ok := cfg.AWSConfig.HTTPClient.(*awshttp.BuildableClient)
	require.True(t, ok, "want *awshttp.BuildableClient, got %T", cfg.AWSConfig.HTTPClient)
	got := client.GetTransport()
	want := awshttp.NewBuildableClient().GetTransport()

	require.NotNil(t, got.Proxy)
	assert.NotNil(t, got.DialContext)
	assert.Equal(t, want.TLSHandshakeTimeout, got.TLSHandshakeTimeout)
	assert.Equal(t, want.IdleConnTimeout, got.IdleConnTimeout)
	assert.Equal(t, want.ExpectContinueTimeout, got.ExpectContinueTimeout)
	assert.Equal(t, want.MaxIdleConns, got.MaxIdleConns)
	assert.Equal(t, want.MaxIdleConnsPerHost, got.MaxIdleConnsPerHost)
	assert.True(t, got.ForceAttemptHTTP2)
	require.NotNil(t, got.TLSClientConfig)
	assert.Equal(t, want.TLSClientConfig.MinVersion, got.TLSClientConfig.MinVersion)
}

// TestProxy_RequestsGoThroughProxy sends a Glue call to an unresolvable host
// and checks that a local proxy server receives it.
func TestProxy_RequestsGoThroughProxy(t *testing.T) {
	useTestRegion(t)

	var hits atomic.Int32
	var host atomic.Value
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		host.Store(r.URL.Host)
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer proxy.Close()

	cfg, err := LoadConfigFromMap(map[string]string{
		ConfigKeyEndpoint: "http://glue.invalid:8080",
		ConfigKeyProxyURL: proxy.URL,
	})
	require.NoError(t, err)

	require.NoError(t, callGetSchemaVersion(glue.NewFromConfig(cfg.AWSConfig)))
	assert.Equal(t, int32(1), hits.Load())
	assert.Equal(t, "glue.invalid:8080", host.Load())
}
