// Unit tests for GsrEncoder.QuerySchemaVersionMetadata and
// GsrEncoder.QuerySchemaTags. Coverage.

package gsrserde

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
)

// newEncoderWithMockForQuery builds a minimal GsrEncoder wired to a
// MockGlueClient for the query-method tests. These tests do not exercise the
// write path (Encode / CreateSchema / RegisterSchemaVersion), so
// schemaAutoRegistrationEnabled is left false and metadata is left nil.
func newEncoderWithMockForQuery(t *testing.T) (*GsrEncoder, *MockGlueClient) {
	t.Helper()
	mockClient := &MockGlueClient{}
	cache, err := NewCache(DefaultCacheTTLMillis)
	require.NoError(t, err)
	enc := &GsrEncoder{
		client:       mockClient,
		registryName: "test-registry",
		schemaCache:  cache,
	}
	return enc, mockClient
}

// TestEncoder_QuerySchemaVersionMetadata covers this behavior. The mock
// returns a MetadataInfoMap with two entries.
func TestEncoder_QuerySchemaVersionMetadata(t *testing.T) {
	enc, mockClient := newEncoderWithMockForQuery(t)

	vid := "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	mockClient.On("QuerySchemaVersionMetadata", mock.Anything, &glue.QuerySchemaVersionMetadataInput{
		SchemaVersionId: aws.String(vid),
	}).Return(&glue.QuerySchemaVersionMetadataOutput{
		MetadataInfoMap: map[string]types.MetadataInfo{
			"commit": {MetadataValue: aws.String("abc123")},
			"env":    {MetadataValue: aws.String("beta")},
		},
	}, nil)

	result, err := enc.QuerySchemaVersionMetadata(context.Background(), vid)
	require.NoError(t, err)
	require.Equal(t, map[string]string{
		"commit": "abc123",
		"env":    "beta",
	}, result)

	mockClient.AssertNumberOfCalls(t, "QuerySchemaVersionMetadata", 1)
}

// TestEncoder_QuerySchemaVersionMetadata_ErrorWrapsErrGSR covers this
// behavior error path.
func TestEncoder_QuerySchemaVersionMetadata_ErrorWrapsErrGSR(t *testing.T) {
	enc, mockClient := newEncoderWithMockForQuery(t)

	vid := "ffffffff-0000-1111-2222-333333333333"
	sdkErr := errors.New("access denied")
	mockClient.On("QuerySchemaVersionMetadata", mock.Anything, mock.Anything).
		Return((*glue.QuerySchemaVersionMetadataOutput)(nil), sdkErr)

	_, err := enc.QuerySchemaVersionMetadata(context.Background(), vid)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrGSR, "errors from QuerySchemaVersionMetadata must wrap ErrGSR")
}

// TestEncoder_QuerySchemaTags covers this behavior.
func TestEncoder_QuerySchemaTags(t *testing.T) {
	enc, mockClient := newEncoderWithMockForQuery(t)

	def := `{"type":"record","name":"Order","fields":[]}`
	name := "order-schema"
	arn := "arn:aws:glue:us-east-1:123456789012:schema/test-registry/order-schema"

	mockClient.On("GetSchemaByDefinition", mock.Anything, mock.Anything).
		Return(&glue.GetSchemaByDefinitionOutput{
			SchemaArn: aws.String(arn),
		}, nil)
	mockClient.On("GetTags", mock.Anything, &glue.GetTagsInput{
		ResourceArn: aws.String(arn),
	}).Return(&glue.GetTagsOutput{
		Tags: map[string]string{
			"team":        "data-platform",
			"cost-center": "42",
		},
	}, nil)

	result, err := enc.QuerySchemaTags(context.Background(), def, name)
	require.NoError(t, err)
	require.Equal(t, map[string]string{
		"team":        "data-platform",
		"cost-center": "42",
	}, result)

	// Verify call order: GetSchemaByDefinition before GetTags.
	mockClient.AssertNumberOfCalls(t, "GetSchemaByDefinition", 1)
	mockClient.AssertNumberOfCalls(t, "GetTags", 1)

	// Verify call order by inspecting the Calls slice.
	require.Len(t, mockClient.Calls, 2)
	require.Equal(t, "GetSchemaByDefinition", mockClient.Calls[0].Method, "GetSchemaByDefinition must be called first")
	require.Equal(t, "GetTags", mockClient.Calls[1].Method, "GetTags must be called second")
}

// TestEncoder_QuerySchemaTags_DoesNotMutateCache covers this behavior.
// Pre-populate the encoder's cache with one entry.
func TestEncoder_QuerySchemaTags_DoesNotMutateCache(t *testing.T) {
	enc, mockClient := newEncoderWithMockForQuery(t)

	// Pre-populate cache with a known entry.
	cachedDef := `{"type":"record","name":"CachedSchema","fields":[]}`
	cacheKey := encoderCacheKey("cached-schema", "AVRO", cachedDef)
	cachedSchema := &Schema{
		SchemaName:       "cached-schema",
		SchemaDefinition: cachedDef,
		DataFormat:       "AVRO",
		SchemaVersionID:  testUUIDString,
	}
	enc.schemaCache.Set(cacheKey, cachedSchema)

	// Wire up the mock for a different schema — QuerySchemaTags should NOT
	// add this to the cache.
	def := `{"type":"record","name":"Order","fields":[]}`
	name := "order-schema"
	arn := "arn:aws:glue:us-east-1:123456789012:schema/test-registry/order-schema"

	mockClient.On("GetSchemaByDefinition", mock.Anything, mock.Anything).
		Return(&glue.GetSchemaByDefinitionOutput{
			SchemaArn: aws.String(arn),
		}, nil)
	mockClient.On("GetTags", mock.Anything, mock.Anything).
		Return(&glue.GetTagsOutput{
			Tags: map[string]string{"owner": "team-a"},
		}, nil)

	_, err := enc.QuerySchemaTags(context.Background(), def, name)
	require.NoError(t, err)

	// The pre-populated entry must still be there, unchanged.
	got, exists := enc.schemaCache.Get(cacheKey)
	require.True(t, exists, "pre-populated cache entry must still exist")
	require.Equal(t, cachedSchema, got.(*Schema), "pre-populated cache entry must be unchanged")

	// The queried schema must NOT have been inserted into the cache.
	queryKey := encoderCacheKey(name, "AVRO", def)
	_, inserted := enc.schemaCache.Get(queryKey)
	require.False(t, inserted, "QuerySchemaTags must not insert into the cache")

	// No format may have gained an entry for the queried schema.
	for _, suffix := range []string{"AVRO", "JSON", "PROTOBUF"} {
		k := encoderCacheKey(name, suffix, def)
		_, found := enc.schemaCache.Get(k)
		require.False(t, found, "no cache entry should be added for key %s", k)
	}
}

// TestEncoder_MetadataQueryTable is a table of query outcomes. Each row runs one query on a
// fresh scripted fake. The nil-output rows mirror Java: a null lookup
// response fails querySchemaTags, and a null query or tags response is
// returned as no data.
func TestEncoder_MetadataQueryTable(t *testing.T) {
	lookupFailed, tagsFailed := errors.New("lookup failed"), errors.New("tags failed")
	arn := gluefake.SchemaARN("test-registry", "order-schema")
	found := lookupReturns(&glue.GetSchemaByDefinitionOutput{SchemaArn: aws.String(arn)}, nil)
	rows := []struct {
		name      string
		s         *gluefake.Scripted
		query     func(*GsrEncoder) (map[string]string, error)
		want      map[string]string
		wantText  string
		wantIs    error
		wantCalls map[string]int
	}{
		{name: "tags/lookup=error",
			s:        &gluefake.Scripted{OnGetSchemaByDefinition: lookupReturns(nil, lookupFailed)},
			wantText: "get schema by definition", wantIs: lookupFailed,
			wantCalls: map[string]int{"GetSchemaByDefinition": 1, "GetTags": 0}},
		{name: "tags/lookup=nil-output",
			s:         &gluefake.Scripted{OnGetSchemaByDefinition: lookupReturns(nil, nil)},
			wantText:  "get schema by definition",
			wantCalls: map[string]int{"GetSchemaByDefinition": 1, "GetTags": 0}},
		{name: "tags/lookup=found/get-tags=error",
			s: &gluefake.Scripted{OnGetSchemaByDefinition: found,
				OnGetTags: func(*glue.GetTagsInput) (*glue.GetTagsOutput, error) { return nil, tagsFailed }},
			wantText: "get tags", wantIs: tagsFailed,
			wantCalls: map[string]int{"GetSchemaByDefinition": 1, "GetTags": 1}},
		{name: "tags/lookup=found/get-tags=nil-output",
			s: &gluefake.Scripted{OnGetSchemaByDefinition: found,
				OnGetTags: func(*glue.GetTagsInput) (*glue.GetTagsOutput, error) { return nil, nil }},
			wantCalls: map[string]int{"GetSchemaByDefinition": 1, "GetTags": 1}},
		{name: "metadata/value=nil-skipped",
			s: &gluefake.Scripted{OnQuerySchemaVersionMetadata: func(*glue.QuerySchemaVersionMetadataInput) (*glue.QuerySchemaVersionMetadataOutput, error) {
				return &glue.QuerySchemaVersionMetadataOutput{MetadataInfoMap: map[string]types.MetadataInfo{
					"commit": {MetadataValue: aws.String("abc123")},
					"empty":  {},
				}}, nil
			}},
			want:      map[string]string{"commit": "abc123"},
			wantCalls: map[string]int{"QuerySchemaVersionMetadata": 1}},
		{name: "metadata/query=nil-output",
			s: &gluefake.Scripted{OnQuerySchemaVersionMetadata: func(*glue.QuerySchemaVersionMetadataInput) (*glue.QuerySchemaVersionMetadataOutput, error) {
				return nil, nil
			}},
			want:      map[string]string{},
			wantCalls: map[string]int{"QuerySchemaVersionMetadata": 1}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			enc := newScriptedEncoder(t, r.s)
			var got map[string]string
			var err error
			if r.s.OnQuerySchemaVersionMetadata != nil {
				got, err = enc.QuerySchemaVersionMetadata(context.Background(), uuidN(7))
			} else {
				got, err = enc.QuerySchemaTags(context.Background(), `{"type":"record","name":"Order","fields":[]}`, "order-schema")
			}
			for method, n := range r.wantCalls {
				require.Equal(t, n, r.s.Count(method), "%s: %s calls", r.name, method)
			}
			if r.wantText != "" {
				require.ErrorIs(t, err, ErrGSR, r.name)
				require.Contains(t, err.Error(), r.wantText, r.name)
				if r.wantIs != nil {
					require.ErrorIs(t, err, r.wantIs, r.name)
				}
				require.Nil(t, got, r.name)
				return
			}
			require.NoError(t, err, r.name)
			require.Equal(t, r.want, got, r.name)
		})
	}
}
