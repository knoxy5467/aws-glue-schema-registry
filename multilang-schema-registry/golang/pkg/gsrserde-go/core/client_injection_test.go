package gsrserde

import (
	"bytes"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// countingTransport counts the requests that pass through it.
type countingTransport struct {
	requests atomic.Int32
}

func (c *countingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	c.requests.Add(1)
	return http.DefaultTransport.RoundTrip(r)
}

func (c *countingTransport) client() *http.Client { return &http.Client{Transport: c} }

// injectedResult is what the call of an entry returns. The decoder fills both
// fields. The encoder fills the payload with the framed bytes.
type injectedResult struct {
	payload    []byte
	definition string
}

// wireFrame returns a frame that holds `{}` and the version id that the fakes
// answer for.
func wireFrame(t *testing.T) []byte {
	t.Helper()
	frame, err := EncodeWireFormat("77777777-7777-7777-7777-777777777777", CompressionByteNone, []byte(`{}`))
	require.NoError(t, err)
	return frame
}

// injectedEntry is one way into Glue: an encoder or a decoder. open builds it
// from a configuration and the client options. run makes the one call that
// reaches Glue, and op names the Glue operation behind that call. fake returns
// a Glue client that answers the call. wantPayload and wantDefinition are the
// literals that run returns against that fake. Each cell builds its own entry.
type injectedEntry struct {
	name           string
	op             string
	wantPayload    []byte
	wantDefinition string
	open           func(t *testing.T, in map[string]string, opts ...ClientOption) (run func() (injectedResult, error), closeIt func() error, err error)
	fake           func() *MockGlueClient
}

var injectedEntries = []injectedEntry{
	{
		name: "encoder",
		op:   "GetSchemaByDefinition",
		// Version byte 3, compression byte 0, the 16 bytes of the version id,
		// then the payload.
		wantPayload: append(append([]byte{3, 0}, bytes.Repeat([]byte{0x77}, 16)...), '{', '}'),
		open: func(t *testing.T, in map[string]string, opts ...ClientOption) (func() (injectedResult, error), func() error, error) {
			enc, err := NewGsrEncoder(in, opts...)
			if err != nil {
				return nil, nil, err
			}
			run := func() (injectedResult, error) {
				out, err := enc.Encode([]byte(`{}`), "topic", cacheTestSchema)
				return injectedResult{payload: out}, err
			}
			return run, enc.Close, nil
		},
		fake: func() *MockGlueClient {
			fake := &MockGlueClient{}
			id := "77777777-7777-7777-7777-777777777777"
			fake.On("GetSchemaByDefinition", mock.Anything, mock.Anything).Return(&glue.GetSchemaByDefinitionOutput{
				SchemaVersionId: &id,
				Status:          types.SchemaVersionStatusAvailable,
			}, nil)
			return fake
		},
	},
	{
		name:           "decoder",
		op:             "GetSchemaVersion",
		wantPayload:    []byte(`{}`),
		wantDefinition: `{"type":"object"}`,
		open: func(t *testing.T, in map[string]string, opts ...ClientOption) (func() (injectedResult, error), func() error, error) {
			dec, err := NewGsrDecoder(in, opts...)
			if err != nil {
				return nil, nil, err
			}
			run := func() (injectedResult, error) {
				payload, schema, err := dec.DecodeWithSchema(wireFrame(t))
				if err != nil {
					return injectedResult{}, err
				}
				return injectedResult{payload: payload, definition: schema.SchemaDefinition}, nil
			}
			return run, dec.Close, nil
		},
		fake: func() *MockGlueClient {
			fake := &MockGlueClient{}
			definition := `{"type":"object"}`
			fake.On("GetSchemaVersion", mock.Anything, mock.Anything).Return(&glue.GetSchemaVersionOutput{
				SchemaDefinition: &definition,
				DataFormat:       types.DataFormatJson,
			}, nil)
			return fake
		},
	},
}

// An injected HTTP client owns the transport. Every request goes through it,
// and proxyUrl has no effect: an unreachable proxy is not used and a malformed
// one is not checked. Java ignores proxyUrl when httpClientBuilder is set.
func TestInjectedHTTPClient(t *testing.T) {
	for _, e := range injectedEntries {
		for _, px := range []struct{ label, val string }{
			{"absent", ""},
			{"unreachable", "http://127.0.0.1:9"},
			{"malformed", "not a url"},
		} {
			t.Run("entry="+e.name+"/proxyUrl="+px.label, func(t *testing.T) {
				useTestRegion(t)
				glue, endpoint := newCountingGlue(t)
				transport := &countingTransport{}
				in := map[string]string{ConfigKeyEndpoint: endpoint}
				if px.val != "" {
					in[ConfigKeyProxyURL] = px.val
				}

				run, closeIt, err := e.open(t, in, WithHTTPClient(transport.client()))
				require.NoError(t, err)
				defer closeIt()
				_, err = run()
				require.NoError(t, err)

				assert.Equal(t, int32(1), transport.requests.Load(), "the request went through the injected client")
				assert.Equal(t, 1, glue.count(e.op), "requests for %s", e.op)
			})
		}
	}
}

// Without an injected client a bad proxy fails when the configuration loads.
func TestProxyURL_WithoutInjectedClientFails(t *testing.T) {
	for _, e := range injectedEntries {
		for _, bad := range []string{"not a url", "/path", "http://"} {
			t.Run("entry="+e.name+"/proxyUrl="+bad, func(t *testing.T) {
				useTestRegion(t)
				_, _, err := e.open(t, map[string]string{ConfigKeyProxyURL: bad})
				require.ErrorIs(t, err, ErrInvalidProxyURL)
				assert.ErrorIs(t, err, ErrGSR)
			})
		}
	}
}

// An injected Glue client takes every call, and it sits behind the same Close
// gate as the client that the library builds.
func TestInjectedGlueClient(t *testing.T) {
	for _, e := range injectedEntries {
		for _, state := range []string{"open", "closed"} {
			t.Run("entry="+e.name+"/state="+state, func(t *testing.T) {
				useTestRegion(t)
				fake := e.fake()
				run, closeIt, err := e.open(t, map[string]string{}, WithGlueClient(fake))
				require.NoError(t, err)
				if state == "closed" {
					require.NoError(t, closeIt())
					_, err := run()
					require.ErrorIs(t, err, ErrClosed)
					fake.AssertNotCalled(t, e.op, mock.Anything, mock.Anything)
					return
				}
				defer closeIt()
				got, err := run()
				require.NoError(t, err)
				assert.Equal(t, e.wantPayload, got.payload)
				assert.Equal(t, e.wantDefinition, got.definition)
				fake.AssertNumberOfCalls(t, e.op, 1)
			})
		}
	}
}

// The region comes from the configuration, as in Java. An absent key with no
// provider fails the load. An empty key is the region, and Java rejects it only
// when it builds its own Glue client, so an injected client bypasses it.
func TestInjectedGlueClient_RegionRules(t *testing.T) {
	for _, e := range injectedEntries {
		for _, injected := range []bool{true, false} {
			for _, region := range []string{"absent-no-source", "empty-key", "us-east-2"} {
				label := "client=built"
				if injected {
					label = "client=injected"
				}
				t.Run("entry="+e.name+"/"+label+"/region="+region, func(t *testing.T) {
					hermeticAWSEnv(t)
					t.Setenv("AWS_REGION", "")
					in := map[string]string{}
					switch region {
					case "empty-key":
						in[ConfigKeyRegion] = ""
					case "us-east-2":
						in[ConfigKeyRegion] = region
					}
					var opts []ClientOption
					if injected {
						opts = append(opts, WithGlueClient(&MockGlueClient{}))
					}

					_, closeIt, err := e.open(t, in, opts...)
					failing := region == "absent-no-source" || (region == "empty-key" && !injected)
					if failing {
						require.ErrorIs(t, err, ErrMissingRegion)
						assert.ErrorIs(t, err, ErrGSR)
						return
					}
					require.NoError(t, err)
					closeIt()
				})
			}
		}
	}
}

// A nil option leaves the library to build the client itself.
func TestClientOptions_NilValuesAreIgnored(t *testing.T) {
	for _, e := range injectedEntries {
		for _, o := range []struct {
			name string
			opt  ClientOption
			set  func(clientOptions) bool
		}{
			{"WithHTTPClient(nil)", WithHTTPClient(nil), func(c clientOptions) bool { return c.httpClient != nil }},
			{"WithGlueClient(nil)", WithGlueClient(nil), func(c clientOptions) bool { return c.glueClient != nil }},
		} {
			t.Run("entry="+e.name+"/"+o.name, func(t *testing.T) {
				useTestRegion(t)
				assert.False(t, o.set(newClientOptions([]ClientOption{o.opt})))
				_, closeIt, err := e.open(t, map[string]string{}, o.opt)
				require.NoError(t, err)
				closeIt()
			})
		}
	}
}
