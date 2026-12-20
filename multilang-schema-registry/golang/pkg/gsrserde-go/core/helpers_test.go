package gsrserde

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	smithy "github.com/aws/smithy-go"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
)

// Shared builders for the in-package tests. The environment helpers
// hermeticAWSEnv and useTestRegion live in config_endpoint_test.go.

// testOptions holds the seam options for both sides of a test fixture.
type testOptions struct {
	enc GsrEncoderOptions
	dec GsrDecoderOptions
}

// testOption changes the options of newTestEncoder and newTestDecoder.
type testOption func(*testOptions)

func withRegistry(name string) testOption {
	return func(o *testOptions) { o.enc.RegistryName, o.dec.RegistryName = name, name }
}

func withAutoRegister() testOption {
	return func(o *testOptions) { o.enc.SchemaAutoRegistrationEnabled = true }
}

func withMetadata(m map[string]string) testOption {
	return func(o *testOptions) { o.enc.Metadata = m }
}

func withTags(m map[string]string) testOption {
	return func(o *testOptions) { o.enc.Tags = m }
}

func withDescription(d string) testOption {
	return func(o *testOptions) { o.enc.Description = d }
}

func withCompatibility(c string) testOption {
	return func(o *testOptions) { o.enc.Compatibility = c }
}

func withCompression(c string) testOption {
	return func(o *testOptions) { o.enc.CompressionType = c }
}

// withNoSleep makes the PENDING poll loop run without waiting.
func withNoSleep() testOption {
	return func(o *testOptions) { o.enc.SleepFn = func(time.Duration) {} }
}

func withClock(c Clock) testOption {
	return func(o *testOptions) { o.enc.Clock, o.dec.Clock = c, c }
}

func withCacheSize(n int) testOption {
	return func(o *testOptions) { o.enc.CacheSize, o.dec.CacheSize = n, n }
}

func withCacheTTL(ms int64) testOption {
	return func(o *testOptions) { o.enc.CacheTTLMillis, o.dec.CacheTTLMillis = ms, ms }
}

func buildTestOptions(opts []testOption) testOptions {
	o := testOptions{
		enc: GsrEncoderOptions{RegistryName: "test-registry"},
		dec: GsrDecoderOptions{RegistryName: "test-registry"},
	}
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// newTestEncoder builds an encoder through the test seam over a fresh
// MockGlueClient. The registry is "test-registry" unless an option says
// otherwise.
func newTestEncoder(t *testing.T, opts ...testOption) (*GsrEncoder, *MockGlueClient) {
	t.Helper()
	m := &MockGlueClient{}
	enc, err := NewGsrEncoderForTest(m, buildTestOptions(opts).enc)
	require.NoError(t, err)
	return enc, m
}

// newTestDecoder is the decoder twin of newTestEncoder.
func newTestDecoder(t *testing.T, opts ...testOption) (*GsrDecoder, *MockGlueClient) {
	t.Helper()
	m := &MockGlueClient{}
	dec, err := NewGsrDecoderForTest(m, buildTestOptions(opts).dec)
	require.NoError(t, err)
	return dec, m
}

// uuidN returns a distinct, readable version id for small n.
func uuidN(n int) string {
	return fmt.Sprintf("00000000-0000-0000-0000-%012d", n)
}

// newFakeClock returns a fake clock at a fixed start time.
func newFakeClock() *FakeClock {
	return NewFakeClock(time.Unix(1_700_000_000, 0))
}

// onLookup answers every GetSchemaByDefinition call with out and err.
func onLookup(m *MockGlueClient, out *glue.GetSchemaByDefinitionOutput, err error) *mock.Call {
	return m.On("GetSchemaByDefinition", mock.Anything, mock.Anything).Return(out, err)
}

// newThrottlingError builds the smithy-shaped throttling error the Glue SDK
// surfaces when the service rate-limits a caller. The Glue type package
// has no ThrottlingException model — it's deserialized as a
// *smithy.GenericAPIError with code "ThrottlingException".
func newThrottlingError() error {
	return &smithy.GenericAPIError{
		Code:    "ThrottlingException",
		Message: "Rate exceeded",
		Fault:   smithy.FaultClient,
	}
}

// newAccessDeniedError builds a typed *types.AccessDeniedException — the
// Glue SDK returns these directly when IAM denies a call.
func newAccessDeniedError() error {
	msg := "User: arn:aws:iam::123:role/x is not authorized to perform: glue:GetSchemaByDefinition"
	return &types.AccessDeniedException{Message: &msg}
}

// newEntityNotFoundError builds a typed *types.EntityNotFoundException —
// Glue returns this from GetSchemaByDefinition when the schema doesn't
// exist yet (the auto-register fall-through trigger).
func newEntityNotFoundError() error {
	msg := "Schema is not found."
	return &types.EntityNotFoundException{Message: &msg}
}

// Compile-time sanity: ensure newThrottlingError really is a smithy.APIError
// (the contract the assertions above rely on). Hidden as a test helper so
// the compile-time check doesn't add noise to runtime output.
var _ smithy.APIError = (*smithy.GenericAPIError)(nil)
var _ smithy.APIError = (*types.AccessDeniedException)(nil)
var _ smithy.APIError = (*types.EntityNotFoundException)(nil)
var _ smithy.APIError = (*types.InvalidInputException)(nil)

// TestHelpers_OptionsReachTheSeam proves that each option sets the field it
// names on the built encoder and decoder.
func TestHelpers_OptionsReachTheSeam(t *testing.T) {
	clk := newFakeClock()
	enc, _ := newTestEncoder(t, withRegistry("reg"), withAutoRegister(),
		withMetadata(map[string]string{"k": "v"}), withTags(map[string]string{"team": "a"}),
		withDescription("desc"), withCompatibility("FULL"), withCompression("ZLIB"),
		withNoSleep(), withClock(clk), withCacheSize(3), withCacheTTL(1000))
	require.Equal(t, "reg", enc.registryName)
	require.True(t, enc.schemaAutoRegistrationEnabled)
	require.Equal(t, map[string]string{"k": "v"}, enc.metadata)
	require.Equal(t, map[string]string{"team": "a"}, enc.tags)
	require.Equal(t, "desc", enc.description)
	require.Equal(t, "FULL", enc.compatibility)
	require.Equal(t, "ZLIB", enc.compressionType)

	dec, _ := newTestDecoder(t, withRegistry("reg"), withClock(clk), withCacheSize(3), withCacheTTL(1000))
	require.Equal(t, "reg", dec.registryName)

	plain, _ := newTestEncoder(t)
	require.Equal(t, "test-registry", plain.registryName)
	require.False(t, plain.schemaAutoRegistrationEnabled)
	require.Equal(t, reflect.ValueOf(time.Sleep).Pointer(), reflect.ValueOf(plain.sleepFn).Pointer(),
		"a nil SleepFn must fall back to time.Sleep")
}

// TestHelpers_SleepFnDrivesThePollLoop registers a version that stays
// PENDING for two polls. The injected sleep runs once before each of the
// three polls, and no real time passes.
func TestHelpers_SleepFnDrivesThePollLoop(t *testing.T) {
	fake := gluefake.New()
	fake.Seed("test-registry", "orders", `{"type":"object"}`, types.DataFormatJson, uuidN(1))
	fake.ForceRegisterPending = true
	fake.ForcePendingCount = 2

	var slept []time.Duration
	enc, err := NewGsrEncoderForTest(fake, GsrEncoderOptions{
		RegistryName:                  "test-registry",
		SchemaAutoRegistrationEnabled: true,
		SleepFn:                       func(d time.Duration) { slept = append(slept, d) },
	})
	require.NoError(t, err)

	_, err = enc.Encode([]byte(`{}`), "orders-topic", &Schema{
		SchemaName: "orders", DataFormat: "JSON", SchemaDefinition: `{"type":"object","title":"v2"}`,
	})
	require.NoError(t, err)
	require.Equal(t, []time.Duration{schemaEvolutionMaxWaitInterval, schemaEvolutionMaxWaitInterval, schemaEvolutionMaxWaitInterval}, slept)
	require.Equal(t, 1, fake.Count("RegisterSchemaVersion"))
	require.Equal(t, 3, fake.Count("GetSchemaVersion"))
}

// TestHelpers_SmallBuilders pins the id format and the lookup stub.
func TestHelpers_SmallBuilders(t *testing.T) {
	require.Equal(t, "00000000-0000-0000-0000-000000000007", uuidN(7))
	require.Equal(t, time.Unix(1_700_000_000, 0), newFakeClock().Now())

	m := &MockGlueClient{}
	onLookup(m, nil, newThrottlingError())
	out, err := m.GetSchemaByDefinition(context.Background(), &glue.GetSchemaByDefinitionInput{})
	require.Nil(t, out)
	var apiErr smithy.APIError
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, "ThrottlingException", apiErr.ErrorCode())
}
