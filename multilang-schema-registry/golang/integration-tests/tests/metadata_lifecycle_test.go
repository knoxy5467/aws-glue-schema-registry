//go:build integration
// +build integration

package integration_tests

// Metadata-lifecycle cells 1 to 3. Cells 1 and 2 run on either backend.
// Real Glue proves that Glue stores and returns the values. The fake proves
// that the encoder sends them. Cell 3 uses the fake only.

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

const metadataLifecycleSchema = `{"type":"record","name":"MetadataLifecycleUser","fields":[{"name":"id","type":"string"}]}`

// metadataCell is one configured description, set of tags and set of
// metadata. An empty description is not checked.
type metadataCell struct {
	name        string
	description string
	tags        map[string]string
	metadata    map[string]string
}

var (
	metadataCell1 = metadataCell{"meta-lifecycle-1", "test description",
		map[string]string{"team": "gsr-go"}, map[string]string{"commit": "abc123"}}
	metadataCell2 = metadataCell{"meta-lifecycle-2", "",
		map[string]string{"env": "test", "owner": "gsr-go"}, map[string]string{"version": "1.0", "source": "unit-test"}}
)

// runMetadataLifecycle registers a schema through an encoder that carries the
// cell's description, tags and metadata. It then reads each value back.
// Real Glue returns the description from GetSchema and the tags from
// QuerySchemaTags. The fake does not return the schema ARN that
// QuerySchemaTags needs, so the fake run reads description and tags from the
// CreateSchema request instead.
func runMetadataLifecycle(t *testing.T, tc metadataCell) {
	h := newGlueHandle(t)
	schemaName := randomGlueName(t, tc.name)
	if h.Cleanup != nil {
		h.Cleanup.TrackSchema(testRegistryName, schemaName)
	}
	enc := newEncoder(t, h, func(o *gsrcore.GsrEncoderOptions) {
		o.Compatibility = "NONE"
		o.Description = tc.description
		o.Tags = tc.tags
		o.Metadata = tc.metadata
	})
	frame, err := enc.Encode([]byte(`{"id":"user-1"}`), schemaName, schemaOf(schemaName, metadataLifecycleSchema, "AVRO"))
	require.NoError(t, err, "Encode should succeed and register the schema")
	versionID := assertFrame(t, frame, wire.CompressionNone).VersionID

	ctx, cancel := context.WithTimeout(context.Background(), defaultScenarioCtxTimeout)
	defer cancel()

	gotMeta, err := enc.QuerySchemaVersionMetadata(ctx, versionID)
	require.NoError(t, err, "QuerySchemaVersionMetadata should succeed")
	for k, v := range tc.metadata {
		require.Equal(t, v, gotMeta[k], "metadata key %q", k)
	}
	require.Contains(t, gotMeta, gsrcore.TransportMetadataKey,
		"metadata must include the always-on %q entry", gsrcore.TransportMetadataKey)
	require.Equal(t, schemaName, gotMeta[gsrcore.TransportMetadataKey],
		"always-on %q entry carries the transport name", gsrcore.TransportMetadataKey)

	gotTags, gotDescription := tagsAndDescription(t, ctx, h, enc, schemaName, tc.description != "")
	for k, v := range tc.tags {
		require.Equal(t, v, gotTags[k], "tag %q", k)
	}
	if tc.description != "" {
		require.Equal(t, tc.description, gotDescription, "description must match the configured value verbatim")
	}
}

// tagsAndDescription reads the tags and the description of a registered
// schema. Real Glue serves them through the encoder and GetSchema. The fake
// serves them from the CreateSchema request it recorded.
func tagsAndDescription(t *testing.T, ctx context.Context, h *glueHandle, enc *gsrcore.GsrEncoder, schemaName string, wantDescription bool) (map[string]string, string) {
	t.Helper()
	if h.Real == nil {
		for _, call := range h.Fake.Calls() {
			if in, ok := call.Input.(*glue.CreateSchemaInput); ok {
				return in.Tags, *in.Description
			}
		}
		t.Fatalf("the fake saw no CreateSchema call")
	}
	tags, err := enc.QuerySchemaTags(ctx, metadataLifecycleSchema, schemaName)
	require.NoError(t, err, "QuerySchemaTags should succeed")
	if !wantDescription {
		return tags, ""
	}
	// GetSchema is not on the gsrcore.GlueClient interface, so the raw SDK
	// client serves the description.
	resp, err := h.Real.Client.GetSchema(ctx, &glue.GetSchemaInput{
		SchemaId: &types.SchemaId{RegistryName: ptr(testRegistryName), SchemaName: ptr(schemaName)},
	})
	require.NoError(t, err, "GetSchema should succeed")
	require.NotNil(t, resp.Description, "GetSchema.Description should be non-nil")
	return tags, *resp.Description
}

// TestMetadataLifecycle_TagsAndDescriptionPropagate is cell 1.
func TestMetadataLifecycle_TagsAndDescriptionPropagate(t *testing.T) {
	runMetadataLifecycle(t, metadataCell1)
}

// TestMetadataLifecycle_QueryMetadataAndTagsFlow is cell 2.
func TestMetadataLifecycle_QueryMetadataAndTagsFlow(t *testing.T) {
	runMetadataLifecycle(t, metadataCell2)
}

// TestMetadataLifecycle_PollPendingToAvailable is cell 3. AlreadyExists on
// CreateSchema routes Encode into the register-and-poll path. The fake
// answers PENDING twice before AVAILABLE, and the encoder sleeps before each
// of the three polls. The sleeps are recorded, not taken.
func TestMetadataLifecycle_PollPendingToAvailable(t *testing.T) {
	scenarioGate(t, false, true)
	h := newGlueHandle(t)
	h.Fake.ForceCreateError = &types.AlreadyExistsException{Message: ptr("schema already exists (forced for poll-path test)")}
	h.Fake.ForceRegisterPending = true
	h.Fake.ForcePendingCount = 2
	var sleeps []time.Duration
	enc := newEncoder(t, h, func(o *gsrcore.GsrEncoderOptions) {
		o.Compatibility = "NONE"
		o.SleepFn = func(d time.Duration) { sleeps = append(sleeps, d) }
	})
	schemaName := randomGlueName(t, "poll-pending")

	_, err := enc.Encode([]byte(`{"id":"poll-1"}`), schemaName, schemaOf(schemaName, metadataLifecycleSchema, "AVRO"))

	require.NoError(t, err, "Encode must succeed after PENDING to AVAILABLE poll resolves")
	require.Equal(t, 3, h.Fake.Count("GetSchemaVersion"), "two PENDING polls and one AVAILABLE")
	require.Equal(t, 1, h.Fake.Count("RegisterSchemaVersion"))
	require.GreaterOrEqual(t, h.Fake.Count("PutSchemaVersionMetadata"), 1,
		"metadata flush must fire after the poll resolves to AVAILABLE")
	require.Equal(t, []time.Duration{3 * time.Second, 3 * time.Second, 3 * time.Second}, sleeps,
		"one 3 s sleep before each poll")
}
