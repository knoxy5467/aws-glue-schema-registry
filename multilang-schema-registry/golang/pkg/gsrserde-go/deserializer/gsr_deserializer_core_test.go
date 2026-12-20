// Unit tests for gsr_deserializer.Deserializer against the core-backed
// implementation. No AWS calls; the core.GsrDecoder is built with a fake
// Glue client + a pre-populated cache so Decode hits the cached path and
// no SDK call is made.

package deserializer

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

type fakeGlueClient struct{ mock.Mock }

func (f *fakeGlueClient) GetSchemaByDefinition(ctx context.Context, in *glue.GetSchemaByDefinitionInput, _ ...func(*glue.Options)) (*glue.GetSchemaByDefinitionOutput, error) {
	return nil, nil
}
func (f *fakeGlueClient) GetSchemaVersion(ctx context.Context, in *glue.GetSchemaVersionInput, _ ...func(*glue.Options)) (*glue.GetSchemaVersionOutput, error) {
	args := f.Called(ctx, in)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*glue.GetSchemaVersionOutput), args.Error(1)
}
func (f *fakeGlueClient) CreateSchema(ctx context.Context, in *glue.CreateSchemaInput, _ ...func(*glue.Options)) (*glue.CreateSchemaOutput, error) {
	return nil, nil
}
func (f *fakeGlueClient) RegisterSchemaVersion(ctx context.Context, in *glue.RegisterSchemaVersionInput, _ ...func(*glue.Options)) (*glue.RegisterSchemaVersionOutput, error) {
	return nil, nil
}
func (f *fakeGlueClient) PutSchemaVersionMetadata(ctx context.Context, in *glue.PutSchemaVersionMetadataInput, _ ...func(*glue.Options)) (*glue.PutSchemaVersionMetadataOutput, error) {
	return nil, nil
}
func (f *fakeGlueClient) QuerySchemaVersionMetadata(ctx context.Context, in *glue.QuerySchemaVersionMetadataInput, _ ...func(*glue.Options)) (*glue.QuerySchemaVersionMetadataOutput, error) {
	return nil, nil
}
func (f *fakeGlueClient) GetTags(ctx context.Context, in *glue.GetTagsInput, _ ...func(*glue.Options)) (*glue.GetTagsOutput, error) {
	return nil, nil
}

const knownJSONVersionID = "33333333-3333-3333-3333-333333333333"

// jsonSchemaDefinition is used to populate the decoder cache so the test
// payload's UUID resolves to a JSON schema without an AWS call.
const jsonSchemaDefinition = `{"type":"object","properties":{"name":{"type":"string"}},"required":["name"]}`

// framePayload builds an uncompressed GSR frame for a schema version and a
// payload. The frame holds the version byte 0x03 and the compression byte
// 0x00. The 16-byte UUID follows, most significant half first, as in Java.
// The payload comes last. The wire package writes the header bytes as
// literals, so the frame does not use the constants of the code under test.
func framePayload(t *testing.T, schemaVersionID string, payload []byte) []byte {
	t.Helper()
	id, err := uuid.Parse(schemaVersionID)
	require.NoError(t, err)
	bin, err := id.MarshalBinary()
	require.NoError(t, err)
	out := make([]byte, 0, wire.HeaderLen+len(payload))
	out = append(out, wire.Version, wire.CompressionNone)
	out = append(out, bin...)
	out = append(out, payload...)
	require.Equal(t, wire.HeaderLen, gsrcore.WireFormatHeaderSize, "the library and the literal header disagree on the header size")
	require.Equal(t, wire.HeaderLen, len(out)-len(payload))
	return out
}

// newCoreDecoder builds a core.GsrDecoder wired with a fake Glue client
// and a pre-populated cache so Decode never hits AWS.
func newCoreDecoder(t *testing.T, fake gsrcore.GlueClient, cached map[string]*gsrcore.Schema) *gsrcore.GsrDecoder {
	t.Helper()
	dec, err := gsrcore.NewGsrDecoderForTest(fake, gsrcore.GsrDecoderOptions{
		RegistryName: "test-registry",
	})
	require.NoError(t, err)
	for id, schema := range cached {
		gsrcore.PrimeSchemaCache(dec, id, schema)
	}
	return dec
}

func jsonConfig() *common.Configuration {
	return common.NewConfiguration(map[string]any{
		common.DataFormatTypeKey: common.DataFormatJSON,
	})
}

func TestDeserialize_JsonFormat_UsesCoreCachedPath(t *testing.T) {
	fake := &fakeGlueClient{}
	dec := newCoreDecoder(t, fake, map[string]*gsrcore.Schema{
		knownJSONVersionID: {
			SchemaName:       "my-json-topic",
			SchemaDefinition: jsonSchemaDefinition,
			DataFormat:       "JSON",
			SchemaVersionID:  knownJSONVersionID,
		},
	})

	d, err := NewDeserializerWithDecoder(jsonConfig(), dec)
	require.NoError(t, err)

	payload := []byte(`{"name":"bob"}`)
	framed := framePayload(t, knownJSONVersionID, payload)

	got, err := d.Deserialize("my-json-topic", framed)
	require.NoError(t, err)
	// JSON deserializer returns the payload as a string.
	require.Equal(t, string(payload), got)

	// Cached path was used — GetSchemaVersion never called.
	fake.AssertNotCalled(t, "GetSchemaVersion", mock.Anything, mock.Anything)
}

func TestDeserialize_NilData_ReturnsNil(t *testing.T) {
	fake := &fakeGlueClient{}
	dec := newCoreDecoder(t, fake, nil)
	d, err := NewDeserializerWithDecoder(jsonConfig(), dec)
	require.NoError(t, err)

	out, err := d.Deserialize("any-topic", nil)
	require.NoError(t, err)
	require.Nil(t, out)
}

func TestDeserialize_OneGlueCallPerUnknownVersion(t *testing.T) {
	const unknownVersionID = "44444444-4444-4444-4444-444444444444"
	fake := &fakeGlueClient{}
	definition := jsonSchemaDefinition
	fake.On("GetSchemaVersion", mock.Anything, mock.Anything).Return(&glue.GetSchemaVersionOutput{
		SchemaDefinition: &definition,
		DataFormat:       types.DataFormatJson,
	}, nil)
	d, err := NewDeserializerWithDecoder(jsonConfig(), newCoreDecoder(t, fake, nil))
	require.NoError(t, err)
	framed := framePayload(t, unknownVersionID, []byte(`{"name":"bob"}`))

	got, err := d.Deserialize("topic", framed)
	require.NoError(t, err)
	require.Equal(t, `{"name":"bob"}`, got)
	fake.AssertNumberOfCalls(t, "GetSchemaVersion", 1)

	// The next message for the same version is served from the cache.
	_, err = d.Deserialize("topic", framed)
	require.NoError(t, err)
	fake.AssertNumberOfCalls(t, "GetSchemaVersion", 1)
}

// TestDeserialize_FailureInputs feeds Deserialize inputs that it must reject.
// Each row runs with and without a secondary deserializer, and each leaf
// builds its own Glue script, decoder and deserializer. A frame that starts
// with the version byte never reaches the secondary deserializer. Only the
// non-GSR input goes there.
func TestDeserialize_FailureInputs(t *testing.T) {
	notFound := func(*glue.GetSchemaVersionInput) (*glue.GetSchemaVersionOutput, error) {
		return nil, gluefake.EntityNotFound("Schema version is not found.")
	}
	down := func(*glue.GetSchemaVersionInput) (*glue.GetSchemaVersionOutput, error) {
		return nil, errors.New("glue is down")
	}
	rows := []struct {
		name   string
		glue   func(*glue.GetSchemaVersionInput) (*glue.GetSchemaVersionOutput, error)
		primed bool   // the cache holds the JSON schema of knownJSONVersionID
		body   string // payload of a JSON frame; data is used when empty
		data   []byte
		is     error
		text   string
		calls  int
	}{
		{name: "non-GSR", data: []byte("not GSR"), is: gsrcore.ErrIncompatibleData},
		{name: "short-header", data: []byte{0x03, 0x00, 0x01}, is: gsrcore.ErrIncompatibleData},
		{name: "unknown-version/glue=not-found", glue: notFound, body: `{"name":"bob"}`, is: gsrcore.ErrGSR, text: "Schema version is not found.", calls: 1},
		{name: "unknown-version/glue=down", glue: down, body: `{}`, is: gsrcore.ErrGSR, text: "glue is down", calls: 1},
		{name: "payload=not-json", primed: true, body: `{not json`, is: gsrcore.ErrGSR, text: "failed to deserialize JSON data"},
	}
	for _, row := range rows {
		for _, withSecondary := range []bool{false, true} {
			name := row.name + "/secondary=none"
			if withSecondary {
				name = row.name + "/secondary=set"
			}
			t.Run(name, func(t *testing.T) {
				fake := &gluefake.Scripted{OnGetSchemaVersion: row.glue}
				cached := map[string]*gsrcore.Schema{}
				if row.primed {
					cached[knownJSONVersionID] = &gsrcore.Schema{SchemaName: "topic", SchemaDefinition: jsonSchemaDefinition, DataFormat: "JSON", SchemaVersionID: knownJSONVersionID}
				}
				cfg := jsonConfig()
				secondary := &recordingSecondary{result: "from secondary"}
				if withSecondary {
					cfg = secondaryConfig(secondary)
				}
				d, err := NewDeserializerWithDecoder(cfg, newCoreDecoder(t, fake, cached))
				require.NoError(t, err)
				data := row.data
				if row.body != "" {
					data = framePayload(t, knownJSONVersionID, []byte(row.body))
				}

				got, err := d.Deserialize("topic", data)
				require.Equal(t, row.calls, fake.Count("GetSchemaVersion"), "GetSchemaVersion calls")
				if withSecondary && data[0] != 0x03 {
					require.NoError(t, err)
					require.Equal(t, "from secondary", got)
					require.Equal(t, [][]byte{data}, secondary.data, "the secondary deserializer gets the bytes as given")
					return
				}
				require.ErrorIs(t, err, row.is)
				if row.text != "" {
					require.ErrorContains(t, err, row.text)
				}
				require.Nil(t, got)
				require.Empty(t, secondary.data, "a GSR frame never reaches the secondary deserializer")
			})
		}
	}
}
