package gsrserde

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const injectedAccessKey = "AKIAIOSFODNN7INJECT"

// glueRecorder is a Glue endpoint that records the Authorization header of
// each request. It answers every call with a non-retryable error.
type glueRecorder struct {
	mu   sync.Mutex
	auth []string
}

func (g *glueRecorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	g.auth = append(g.auth, r.Header.Get("Authorization"))
	g.mu.Unlock()
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	w.WriteHeader(http.StatusBadRequest)
	_, _ = w.Write([]byte(`{"__type":"InvalidInputException","Message":"stop"}`))
}

func (g *glueRecorder) headers() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.auth...)
}

func injectedProvider() aws.CredentialsProvider {
	return credentials.NewStaticCredentialsProvider(injectedAccessKey, "injected-secret", "")
}

// Each cell builds a client against a local Glue endpoint and a local STS
// endpoint, then makes one call that Glue rejects. The key that signs the Glue
// call is the assumed one when a role is set. Otherwise it is the injected
// provider's key, or the environment key. The role is assumed with the base
// credentials, so the STS call is signed with the injected key when one is
// given.
func TestCredentials_ClientByProviderByRole(t *testing.T) {
	const environmentKey = "AKIDEXAMPLE"
	for _, client := range []string{"encoder", "decoder"} {
		for _, creds := range []string{"environment", "injected"} {
			for _, role := range []string{"absent", "set"} {
				t.Run("client="+client+"/credentials="+creds+"/assumeRoleArn="+role, func(t *testing.T) {
					useTestRegion(t)
					sts := startSTS(t)
					glueServer := &glueRecorder{}
					srv := httptest.NewServer(glueServer)
					defer srv.Close()

					in := map[string]string{ConfigKeyEndpoint: srv.URL}
					if role == "set" {
						in[ConfigKeyAssumeRoleArn] = testRoleArn
					}
					var opts []ClientOption
					baseKey := environmentKey
					if creds == "injected" {
						opts, baseKey = append(opts, WithCredentialsProvider(injectedProvider())), injectedAccessKey
					}
					wantKey := baseKey
					if role == "set" {
						wantKey = assumedAccessKey
					}

					var err error
					if client == "encoder" {
						enc, newErr := NewGsrEncoder(in, opts...)
						require.NoError(t, newErr)
						defer enc.Close()
						_, err = enc.Encode([]byte("x"), "t", &Schema{SchemaDefinition: "{}", DataFormat: "JSON", SchemaName: "s"})
					} else {
						dec, newErr := NewGsrDecoder(in, opts...)
						require.NoError(t, newErr)
						defer dec.Close()
						_, err = dec.DecodeSchema(append([]byte{WireFormatVersionByte, CompressionByteNone}, make([]byte, 16)...))
					}
					require.Error(t, err, "Glue rejects the call")

					headers := glueServer.headers()
					require.NotEmpty(t, headers, "the client reached the test endpoint")
					for _, h := range headers {
						assert.Contains(t, h, "Credential="+wantKey+"/")
						for _, other := range []string{environmentKey, injectedAccessKey, assumedAccessKey} {
							if other != wantKey {
								assert.NotContains(t, h, "Credential="+other+"/")
							}
						}
					}
					sts.mu.Lock()
					defer sts.mu.Unlock()
					if role == "absent" {
						assert.Empty(t, sts.forms, "no role, no STS call")
						return
					}
					require.NotEmpty(t, sts.auth)
					assert.Contains(t, sts.auth[0], "Credential="+baseKey+"/")
				})
			}
		}
	}
}
