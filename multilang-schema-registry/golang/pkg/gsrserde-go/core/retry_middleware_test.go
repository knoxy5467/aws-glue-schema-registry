// Retry-count tests for the Glue client retryer.

package gsrserde

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	smithy "github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// attemptCounter counts the attempts that reach the Finalize step after the
// SDK retry middleware.
type attemptCounter struct{ n atomic.Int32 }

// middleware returns a FinalizeMiddleware that bumps the counter and
// delegates to the next handler. The middleware ID
// "evo/attemptCounter" is unique within the stack so the SDK's
// duplicate-ID guard does not reject it.
func (a *attemptCounter) middleware() middleware.FinalizeMiddleware {
	return middleware.FinalizeMiddlewareFunc(
		"evo/attemptCounter",
		func(ctx context.Context, in middleware.FinalizeInput, next middleware.FinalizeHandler) (middleware.FinalizeOutput, middleware.Metadata, error) {
			a.n.Add(1)
			return next.HandleFinalize(ctx, in)
		},
	)
}

// alwaysThrottleTransport answers every request with an HTTP 400
// ThrottlingException in the AWS JSON 1.1 error shape.
type alwaysThrottleTransport struct{}

func (alwaysThrottleTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	const body = `{"__type":"ThrottlingException","message":"Rate exceeded"}`
	return &http.Response{
		StatusCode: http.StatusBadRequest,
		Header: http.Header{
			"Content-Type":     []string{"application/x-amz-json-1.1"},
			"X-Amzn-Errortype": []string{"ThrottlingException"},
		},
		Body:    io.NopCloser(strings.NewReader(body)),
		Request: req,
	}, nil
}

// TestEncoder_Throttling_AssertsRetryCount checks that a throttled call uses
// all four attempts of the retryer.
func TestEncoder_Throttling_AssertsRetryCount(t *testing.T) {
	counter := &attemptCounter{}

	// Build a minimal aws.Config for glue.NewFromConfig. The fake HTTP
	// transport intercepts every request, so credentials and region never
	// reach the wire. They satisfy the signer setup.
	cfg := aws.Config{
		Region:      "us-west-2",
		Credentials: credentials.NewStaticCredentialsProvider("AKIA-TEST", "SECRET-TEST", ""),
		HTTPClient: &http.Client{
			Transport: alwaysThrottleTransport{},
		},
	}

	// Build the Glue client with the retryer that the library installs. Its
	// jitter source is fixed and its delays are removed. The attemptCounter
	// goes into APIOptions at the Finalize step with middleware.After. The
	// Retry middleware is already in Finalize by then, so the counter runs
	// inside the retry loop and counts once per attempt.
	glueClient := glue.NewFromConfig(cfg, func(o *glue.Options) {
		o.Retryer = noWaitRetryer{newGlueRetryer(func() float64 { return 0 })}
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			if err := stack.Finalize.Add(counter.middleware(), middleware.After); err != nil {
				return fmt.Errorf("aws sdk retry middleware registration failed: %w", err)
			}
			return nil
		})
	})

	// Wire the live client into a fresh encoder through the test seam. The
	// encoder calls GetSchemaByDefinition, and the transport throttles it.
	enc, err := NewGsrEncoderForTest(glueClient, GsrEncoderOptions{
		RegistryName:                  "test-registry",
		SchemaAutoRegistrationEnabled: false,
	})
	require.NoError(t, err, "test seam encoder construction must not fail")

	schema := &Schema{
		SchemaDefinition: `{"type":"string"}`,
		DataFormat:       "JSON",
		SchemaName:       "evo-throttle-retry",
	}

	_, encErr := enc.Encode([]byte("payload"), "topic", schema)
	require.Error(t, encErr, "throttled encode must surface an error")

	// The original smithy error must remain in the chain.
	var apiErr smithy.APIError
	require.True(t, errors.As(encErr, &apiErr), "smithy.APIError must be in the error chain (got %T: %v)", encErr, encErr)
	require.Equal(t, "ThrottlingException", apiErr.ErrorCode(), "API error code must be ThrottlingException")

	// The counter sits inside the retry loop, so it counts every attempt.
	require.Equal(t, int32(4), counter.n.Load(),
		"attemptCounter must equal MaxAttempts=4 (Finalize/After-Retry placement runs once per attempt)")
}

// noWaitRetryer keeps every decision of the retryer that it wraps and removes
// the delays, so that a row with many attempts takes no time.
type noWaitRetryer struct{ aws.Retryer }

func (noWaitRetryer) RetryDelay(int, error) (time.Duration, error) { return 0, nil }

// newRetryTestClient builds a Glue client through LoadConfigFromMap against
// srvURL. The retryer that the load installed stays, without its delays.
func newRetryTestClient(t *testing.T, srvURL string) *glue.Client {
	t.Helper()
	useTestRegion(t)
	cfg, err := LoadConfigFromMap(map[string]string{ConfigKeyEndpoint: srvURL})
	require.NoError(t, err)
	require.Equal(t, 4, cfg.AWSConfig.Retryer().MaxAttempts(),
		"LoadConfigFromMap must install the four-attempt retryer")
	installed := cfg.AWSConfig.Retryer
	cfg.AWSConfig.Retryer = func() aws.Retryer { return noWaitRetryer{installed()} }
	return glue.NewFromConfig(cfg.AWSConfig)
}

// failingServer answers the first failures requests with a Glue error of the
// given code and status, and later requests with success. It counts requests.
func failingServer(t *testing.T, code string, status int, failures int32) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.1")
		if n.Add(1) <= failures {
			w.Header().Set("X-Amzn-Errortype", code)
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`{"__type":"` + code + `","message":"try again"}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)
	return srv, &n
}

// Java parity: AWSSchemaRegistryGlueClientRetryPolicyHelper.java adds the
// ConcurrentModificationException to the default retry condition and allows
// three retries. A retryable error is retried until a call succeeds or four
// attempts are spent. Other errors are not retried. Each retryable code meets
// one failure and four failures. Each other code meets one failure. That makes
// nine cells.
func TestRetry_Policy(t *testing.T) {
	for _, e := range []struct {
		code      string
		status    int
		retryable bool
	}{
		{"ThrottlingException", http.StatusBadRequest, true},
		{"ConcurrentModificationException", http.StatusBadRequest, true},
		{"InternalServiceException", http.StatusInternalServerError, true},
		{"InvalidInputException", http.StatusBadRequest, false},
		{"EntityNotFoundException", http.StatusBadRequest, false},
		{"AccessDeniedException", http.StatusBadRequest, false},
	} {
		for _, failures := range []int32{1, 4} {
			if !e.retryable && failures != 1 {
				continue
			}
			t.Run(fmt.Sprintf("error=%s/failures=%d", e.code, failures), func(t *testing.T) {
				srv, n := failingServer(t, e.code, e.status, failures)
				err := callGetSchemaVersion(newRetryTestClient(t, srv.URL))

				wantAttempts := int32(1)
				if e.retryable {
					wantAttempts = min(failures+1, 4)
				}
				assert.Equal(t, wantAttempts, n.Load(), "attempts")
				if e.retryable && failures <= 3 {
					require.NoError(t, err)
					return
				}
				require.Error(t, err)
				var apiErr smithy.APIError
				require.True(t, errors.As(err, &apiErr))
				assert.Equal(t, e.code, apiErr.ErrorCode())
			})
		}
	}
}

// The delay of the attempt that has failed runs from half the ceiling up to
// the ceiling. The ceiling is 200 ms times a power of two, capped at 20 s.
// Attempt 0 counts as attempt 1.
func TestRetry_BackoffCurve(t *testing.T) {
	for _, tc := range []struct {
		attempt int
		ceiling time.Duration
	}{
		{0, 200 * time.Millisecond},
		{1, 200 * time.Millisecond},
		{2, 400 * time.Millisecond},
		{4, 1600 * time.Millisecond},
		{7, 12800 * time.Millisecond},
		{8, 20 * time.Second},
		{11, 20 * time.Second},
	} {
		for _, r := range []float64{0, 0.5, 1} {
			t.Run(fmt.Sprintf("attempt=%d/rand=%v", tc.attempt, r), func(t *testing.T) {
				got, err := (&equalJitterBackoff{rand: func() float64 { return r }}).BackoffDelay(tc.attempt, nil)
				require.NoError(t, err)
				half := tc.ceiling / 2
				assert.Equal(t, half+time.Duration(r*float64(half)), got)
			})
		}
	}
}
