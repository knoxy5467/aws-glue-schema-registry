package gsrserde

import (
	"cmp"
	"context"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/pairwise"
)

// The four dimensions of the metadata flush product, in pairwise order.
var (
	flushMetadata = []struct {
		name string
		m    map[string]string
	}{
		{"none", nil},
		{"commit", map[string]string{"commit": "abc123"}},
		{"commit-env", map[string]string{"commit": "abc123", "env": "beta"}},
		{"collision", map[string]string{TransportMetadataKey: "foo", "other": "value"}},
	}
	flushTransports = []string{"", "kafka-topic"}
	flushRoutes     = []string{"create", "register-version-missing", "register-after-already-exists", "register-after-poll"}
	flushPuts       = []string{"all-ok", "transport-fails", "all-already-exists"}
)

// flushWant holds the literal pair set for each metadata and transport
// value. A configured key wins over the transport entry.
var flushWant = map[string][]MetadataPair{
	"none/":                  {{TransportMetadataKey, ""}},
	"none/kafka-topic":       {{TransportMetadataKey, "kafka-topic"}},
	"commit/":                {{"commit", "abc123"}, {TransportMetadataKey, ""}},
	"commit/kafka-topic":     {{"commit", "abc123"}, {TransportMetadataKey, "kafka-topic"}},
	"commit-env/":            {{"commit", "abc123"}, {"env", "beta"}, {TransportMetadataKey, ""}},
	"commit-env/kafka-topic": {{"commit", "abc123"}, {"env", "beta"}, {TransportMetadataKey, "kafka-topic"}},
	"collision/":             {{TransportMetadataKey, "foo"}, {"other", "value"}},
	"collision/kafka-topic":  {{TransportMetadataKey, "foo"}, {"other", "value"}},
}

type flushRow struct{ meta, transport, route, put int }

func (r flushRow) name() string {
	return fmt.Sprintf("meta=%s/transport=%s/route=%s/put=%s",
		flushMetadata[r.meta].name, cmp.Or(flushTransports[r.transport], "empty"), flushRoutes[r.route], flushPuts[r.put])
}

// flushRows is the pairwise grid plus hand rows. The hand rows run each
// route with the collision map, and that map with every put failing. They
// also keep the cases of the tests the grid replaced. Those are the flush
// after CreateSchema and after the AlreadyExists register, the transport
// entry alone, the empty transport entry alone, and one failed entry.
func flushRows() []flushRow {
	var rows []flushRow
	seen := map[flushRow]bool{}
	add := func(r flushRow) {
		if !seen[r] {
			seen[r] = true
			rows = append(rows, r)
		}
	}
	for _, g := range pairwise.Generate(len(flushMetadata), len(flushTransports), len(flushRoutes), len(flushPuts)) {
		add(flushRow{g[0], g[1], g[2], g[3]})
	}
	for route := range flushRoutes {
		add(flushRow{meta: 3, transport: 1, route: route})
	}
	add(flushRow{meta: 3, transport: 1, put: 2})
	add(flushRow{meta: 2, transport: 1})
	add(flushRow{meta: 1, transport: 1, route: 2})
	add(flushRow{meta: 0, transport: 1})
	add(flushRow{meta: 0, transport: 0})
	add(flushRow{meta: 2, transport: 1, put: 1})
	return rows
}

// flushFixture scripts the route and the put outcome on a fresh fake. The
// returned slice records every put, failed or not.
func flushFixture(t *testing.T, r flushRow, vid string) (*GsrEncoder, *gluefake.Scripted, *[]MetadataPair) {
	t.Helper()
	var pairs []MetadataPair
	s := &gluefake.Scripted{
		OnPutSchemaVersionMetadata: func(in *glue.PutSchemaVersionMetadataInput) (*glue.PutSchemaVersionMetadataOutput, error) {
			key := aws.ToString(in.MetadataKeyValue.MetadataKey)
			pairs = append(pairs, MetadataPair{Key: key, Value: aws.ToString(in.MetadataKeyValue.MetadataValue)})
			switch {
			case flushPuts[r.put] == "all-already-exists":
				return nil, &types.AlreadyExistsException{Message: aws.String("Metadata already exists.")}
			case flushPuts[r.put] == "transport-fails" && key == TransportMetadataKey:
				return nil, fmt.Errorf("simulated put failure")
			}
			return gluefake.AcceptsMetadata(in)
		},
	}
	schemaMissing := lookupReturns(nil, notFoundWith(schemaNotFoundMsg))
	versionMissing := lookupReturns(nil, notFoundWith(schemaVersionNotFoundMsg))
	registered := func(status types.SchemaVersionStatus) registerFn {
		return registerReturns(&glue.RegisterSchemaVersionOutput{SchemaVersionId: aws.String(vid), Status: status}, nil)
	}
	switch flushRoutes[r.route] {
	case "create":
		s.OnGetSchemaByDefinition = schemaMissing
		s.OnCreateSchema = createReturns(&glue.CreateSchemaOutput{SchemaVersionId: aws.String(vid)}, nil)
	case "register-version-missing":
		s.OnGetSchemaByDefinition, s.OnRegisterSchemaVersion = versionMissing, registered(types.SchemaVersionStatusAvailable)
	case "register-after-already-exists":
		s.OnGetSchemaByDefinition, s.OnRegisterSchemaVersion = schemaMissing, registered(types.SchemaVersionStatusAvailable)
		s.OnCreateSchema = createReturns(nil, &types.AlreadyExistsException{Message: aws.String("race")})
	case "register-after-poll":
		s.OnGetSchemaByDefinition, s.OnRegisterSchemaVersion = versionMissing, registered(types.SchemaVersionStatusPending)
		s.OnGetSchemaVersion = func(in *glue.GetSchemaVersionInput) (*glue.GetSchemaVersionOutput, error) {
			return &glue.GetSchemaVersionOutput{SchemaVersionId: in.SchemaVersionId, Status: types.SchemaVersionStatusAvailable}, nil
		}
	}
	return newScriptedEncoder(t, s, withAutoRegister(), withNoSleep(), withMetadata(flushMetadata[r.meta].m)), s, &pairs
}

// TestEncoder_MetadataFlush is the metadata flush product. Every route that
// writes a version flushes the merged metadata once per key. A put failure
// never fails Encode. The batch returns an ErrGSR error only when every put
// failed, and an AlreadyExistsException counts as a failure, as in Java.
func TestEncoder_MetadataFlush(t *testing.T) {
	vid := uuidN(6)
	for _, r := range flushRows() {
		name := r.name()
		transport := flushTransports[r.transport]
		want := flushWant[flushMetadata[r.meta].name+"/"+transport]
		failed := map[string]int{"all-ok": 0, "transport-fails": 1, "all-already-exists": len(want)}[flushPuts[r.put]]

		t.Run(name, func(t *testing.T) {
			t.Run("entry=fetch", func(t *testing.T) {
				enc, s, pairs := flushFixture(t, r, vid)
				id, err := enc.getSchemaVersionIdByDefinition("def-flush", "orders", "JSON", transport)
				require.NoError(t, err, "%s: a put failure must not fail the encode", name)
				require.Equal(t, vid, id, name)
				require.Equal(t, len(want), s.Count("PutSchemaVersionMetadata"), "%s: one put per merged key", name)
				require.Len(t, *pairs, len(want), "%s: recorded puts", name)
				require.ElementsMatch(t, want, *pairs, name)
			})
			t.Run("entry=batch", func(t *testing.T) {
				enc, _, pairs := flushFixture(t, r, vid)
				err := enc.putSchemaVersionMetadataBatch(context.Background(), vid, transport)
				require.ElementsMatch(t, want, *pairs, name)
				if failed < len(want) {
					require.NoError(t, err, "%s: %d of %d puts failed", name, failed, len(want))
					return
				}
				require.ErrorIs(t, err, ErrGSR, name)
				require.Contains(t, err.Error(), fmt.Sprintf("all %d entries failed for schemaVersionId=%s", len(want), vid), name)
			})
		})
	}
}

// TestEncoder_Metadata_CacheHitSkipsFlush covers the cache-hit path.
func TestEncoder_Metadata_CacheHitSkipsFlush(t *testing.T) {
	enc, mockClient := newTestEncoder(t, withAutoRegister(), withMetadata(map[string]string{"commit": "abc123"}))

	// Pre-populate cache directly so the encoder takes the fast path.
	enc.schemaCache.Set(encoderCacheKey("schema-hit", "JSON", "def-hit"), &Schema{
		SchemaName:       "schema-hit",
		SchemaDefinition: "def-hit",
		DataFormat:       "JSON",
		SchemaVersionID:  testUUIDString,
	})

	gotID, err := enc.getSchemaVersionIdByDefinition("def-hit", "schema-hit", "JSON", "kafka-topic")
	require.NoError(t, err)
	require.Equal(t, testUUIDString, gotID)

	require.Equal(t, 0, mockClient.MetadataCallCount(), "cache-hit path MUST NOT flush metadata")
	require.Empty(t, mockClient.Calls, "cache-hit path MUST NOT reach Glue at all")
}
