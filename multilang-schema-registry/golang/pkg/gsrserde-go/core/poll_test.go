// Unit tests for the RegisterSchemaVersion PENDING→AVAILABLE poll loop.
// Coverage.

package gsrserde

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
)

// noopSleep is the injectable sleep for poll_test.go tests.
func noopSleep(_ time.Duration) {}

// newPollEncoder builds an encoder wired with a MockGlueClient, no-op sleepFn,
// and no configured metadata. Tests that need metadata set the metadata field
// directly. schemaAutoRegistrationEnabled is true — poll tests drive
// registerSchemaVersion via the AlreadyExists recovery path.
func newPollEncoder(t *testing.T) (*GsrEncoder, *MockGlueClient) {
	t.Helper()
	mockClient := &MockGlueClient{}
	cache, err := NewCache(DefaultCacheTTLMillis)
	require.NoError(t, err)
	enc := &GsrEncoder{
		client:                        mockClient,
		registryName:                  "test-registry",
		schemaCache:                   cache,
		schemaAutoRegistrationEnabled: true,
		sleepFn:                       noopSleep,
	}
	return enc, mockClient
}

// pollStep is one GetSchemaVersion answer: a status, an error, or a nil
// output when both are zero.
type pollStep struct {
	status types.SchemaVersionStatus
	err    error
}

var (
	pollPending   = pollStep{status: types.SchemaVersionStatusPending}
	pollAvailable = pollStep{status: types.SchemaVersionStatusAvailable}
	pollDeleting  = pollStep{status: types.SchemaVersionStatusDeleting}
	pollFailure   = pollStep{status: types.SchemaVersionStatusFailure}
	errPollFailed = errors.New("poll failed")
)

// TestEncoder_RegisterSchemaVersion_Poll is a table of poll outcomes. A
// version-not-found lookup leads to RegisterSchemaVersion, and its status
// decides whether the encoder polls GetSchemaVersion. Each row runs on a
// fresh scripted fake with a recording sleep.
func TestEncoder_RegisterSchemaVersion_Poll(t *testing.T) {
	pending, available := types.SchemaVersionStatusPending, types.SchemaVersionStatusAvailable
	env, failedCheck := map[string]string{"env": "staging"}, "schema evolution check failed: schemaVersionId="+uuidN(5)
	tenPending := slices.Repeat([]pollStep{pollPending}, 10)
	rows := []struct {
		name      string
		register  types.SchemaVersionStatus
		script    []pollStep
		metadata  map[string]string
		wantPolls int
		wantText  string // empty means success
		wantIs    error
	}{
		{name: "register=PENDING/polls=PENDING,PENDING,AVAILABLE/metadata=none", register: pending,
			script: []pollStep{pollPending, pollPending, pollAvailable}, wantPolls: 3},
		{name: "register=PENDING/polls=PENDING-x10/metadata=none", register: pending, script: tenPending,
			wantPolls: schemaEvolutionMaxAttempts, wantText: "retries exhausted: schemaVersionId=" + uuidN(5) + " status=PENDING"},
		{name: "register=PENDING/polls=DELETING/metadata=none", register: pending,
			script: []pollStep{pollDeleting}, wantPolls: 1, wantText: "status=DELETING"},
		{name: "register=PENDING/polls=FAILURE/metadata=none", register: pending,
			script: []pollStep{pollFailure}, wantPolls: 1, wantText: "status=FAILURE"},
		{name: "register=PENDING/polls=PENDING,DELETING/metadata=none", register: pending,
			script: []pollStep{pollPending, pollDeleting}, wantPolls: 2, wantText: "status=DELETING"},
		{name: "register=AVAILABLE/polls=none/metadata=none", register: available, wantPolls: 0},
		{name: "register=FAILURE/polls=AVAILABLE/metadata=none", register: types.SchemaVersionStatusFailure,
			script: []pollStep{pollAvailable}, wantPolls: 1},
		{name: "register=PENDING/polls=PENDING,AVAILABLE/metadata=env", register: pending,
			script: []pollStep{pollPending, pollAvailable}, metadata: env, wantPolls: 2},
		{name: "register=PENDING/polls=PENDING-x10/metadata=env", register: pending, script: tenPending,
			metadata: env, wantPolls: schemaEvolutionMaxAttempts, wantText: "retries exhausted"},
		{name: "register=PENDING/polls=error/metadata=none", register: pending,
			script: []pollStep{{err: errPollFailed}}, wantPolls: 1, wantText: failedCheck, wantIs: errPollFailed},
		{name: "register=PENDING/polls=nil-output/metadata=none", register: pending,
			script: []pollStep{{}}, wantPolls: 1, wantText: failedCheck},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			vid := uuidN(5)
			var polledIDs []string
			var pairs []MetadataPair
			var slept []time.Duration
			s := &gluefake.Scripted{
				OnGetSchemaByDefinition: lookupReturns(nil, notFoundWith(schemaVersionNotFoundMsg)),
				OnRegisterSchemaVersion: registerReturns(&glue.RegisterSchemaVersionOutput{
					SchemaVersionId: aws.String(vid), Status: r.register}, nil),
				OnGetSchemaVersion: func(in *glue.GetSchemaVersionInput) (*glue.GetSchemaVersionOutput, error) {
					step := r.script[min(len(polledIDs), len(r.script)-1)]
					polledIDs = append(polledIDs, aws.ToString(in.SchemaVersionId))
					if step.err != nil || step.status == "" {
						return nil, step.err
					}
					return &glue.GetSchemaVersionOutput{SchemaVersionId: in.SchemaVersionId, Status: step.status}, nil
				},
				OnPutSchemaVersionMetadata: func(in *glue.PutSchemaVersionMetadataInput) (*glue.PutSchemaVersionMetadataOutput, error) {
					kv := in.MetadataKeyValue
					pairs = append(pairs, MetadataPair{Key: aws.ToString(kv.MetadataKey), Value: aws.ToString(kv.MetadataValue)})
					return gluefake.AcceptsMetadata(in)
				},
			}
			enc := newScriptedEncoder(t, s, withAutoRegister(), withMetadata(r.metadata),
				func(o *testOptions) { o.enc.SleepFn = func(d time.Duration) { slept = append(slept, d) } })

			id, err := enc.getSchemaVersionIdByDefinition("def-poll", "orders", "JSON", "kafka")

			require.Equal(t, r.wantPolls, s.Count("GetSchemaVersion"), "%s: polls", r.name)
			for i, got := range polledIDs {
				require.Equal(t, vid, got, "%s: poll %d version id", r.name, i)
			}
			require.Len(t, slept, r.wantPolls, "%s: one sleep before each poll", r.name)
			for i, d := range slept {
				require.Equal(t, schemaEvolutionMaxWaitInterval, d, "%s: sleep %d", r.name, i)
			}
			if r.wantText != "" {
				require.Error(t, err, r.name)
				require.ErrorIs(t, err, ErrGSR, r.name)
				require.Contains(t, err.Error(), r.wantText, r.name)
				if r.wantIs != nil {
					require.ErrorIs(t, err, r.wantIs, r.name)
				}
				require.Equal(t, 0, s.Count("PutSchemaVersionMetadata"), "%s: no metadata flush after a failed poll", r.name)
				return
			}
			require.NoError(t, err, r.name)
			require.Equal(t, vid, id, r.name)
			want := []MetadataPair{{Key: TransportMetadataKey, Value: "kafka"}}
			for k, v := range r.metadata {
				want = append(want, MetadataPair{Key: k, Value: v})
			}
			require.Equal(t, len(want), s.Count("PutSchemaVersionMetadata"), "%s: one put per key", r.name)
			require.ElementsMatch(t, want, pairs, "%s: flush after the poll", r.name)
		})
	}
}
