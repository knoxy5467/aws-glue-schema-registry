// Unit tests for gsr_serializer.Serializer against the core-backed
// implementation.

package serializer

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/avro"
	gsrjson "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/json"
)

// fakeGlueClient is a minimal testify/mock fake for the core.GlueClient
// interface. Reusing core's MockGlueClient would require exporting it from
// the test package; this fake is the equivalent shape for the calls the
// serializer path actually triggers.
type fakeGlueClient struct{ mock.Mock }

func (f *fakeGlueClient) GetSchemaByDefinition(ctx context.Context, in *glue.GetSchemaByDefinitionInput, _ ...func(*glue.Options)) (*glue.GetSchemaByDefinitionOutput, error) {
	args := f.Called(ctx, in)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*glue.GetSchemaByDefinitionOutput), args.Error(1)
}

func (f *fakeGlueClient) GetSchemaVersion(ctx context.Context, in *glue.GetSchemaVersionInput, _ ...func(*glue.Options)) (*glue.GetSchemaVersionOutput, error) {
	args := f.Called(ctx, in)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*glue.GetSchemaVersionOutput), args.Error(1)
}

func (f *fakeGlueClient) CreateSchema(ctx context.Context, in *glue.CreateSchemaInput, _ ...func(*glue.Options)) (*glue.CreateSchemaOutput, error) {
	args := f.Called(ctx, in)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*glue.CreateSchemaOutput), args.Error(1)
}

func (f *fakeGlueClient) RegisterSchemaVersion(ctx context.Context, in *glue.RegisterSchemaVersionInput, _ ...func(*glue.Options)) (*glue.RegisterSchemaVersionOutput, error) {
	args := f.Called(ctx, in)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*glue.RegisterSchemaVersionOutput), args.Error(1)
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

const knownAvroVersionID = "11111111-1111-1111-1111-111111111111"

// onGetSchemaByDefinitionReturning wires the fake to short-circuit
// GetSchemaByDefinition with an "AVAILABLE" version. The serializer's first
// encode path resolves the version UUID through this call when the schema
// already exists.
func onGetSchemaByDefinitionReturning(fake *fakeGlueClient, versionID string) {
	id := versionID
	fake.On("GetSchemaByDefinition", mock.Anything, mock.Anything).Return(&glue.GetSchemaByDefinitionOutput{
		SchemaVersionId: &id,
		Status:          types.SchemaVersionStatusAvailable,
	}, nil)
}

// newCoreEncoder constructs a core.GsrEncoder wired with the fake Glue
// client and a real in-process cache. It mirrors the production constructor
// minus the AWS config wiring — that wiring is exercised separately by
// core/config_test.go.
func newCoreEncoder(t *testing.T, fake gsrcore.GlueClient, opts ...func(*gsrcore.GsrEncoderOptions)) *gsrcore.GsrEncoder {
	t.Helper()
	options := gsrcore.GsrEncoderOptions{
		RegistryName:    "test-registry",
		Compatibility:   "BACKWARD",
		CompressionType: "NONE",
	}
	for _, opt := range opts {
		opt(&options)
	}
	enc, err := gsrcore.NewGsrEncoderForTest(fake, options)
	require.NoError(t, err)
	return enc
}

// avroTestRecord returns a valid *avro.AvroRecord and the matching schema
// definition for the topic.
func avroTestRecord() (*avro.AvroRecord, string) {
	schema := `{"type":"record","name":"TestRecord","fields":[{"name":"message","type":"string"}]}`
	return avro.NewAvroRecord(schema, map[string]any{"message": "hello"}), schema
}

func avroConfig() *common.Configuration {
	return common.NewConfiguration(map[string]any{
		common.DataFormatTypeKey: common.DataFormatAvro,
	})
}

func jsonConfig() *common.Configuration {
	return common.NewConfiguration(map[string]any{
		common.DataFormatTypeKey: common.DataFormatJSON,
	})
}

// TestSerialize_AvroFormat_GoesThroughCore proves the Serializer delegates
// to core for the wire-format prefix when the format is Avro. The encoded
// output must carry the 18-byte GSR header (version 0x03, compression byte
// 0x00 for NONE, 16-byte UUID).
func TestSerialize_AvroFormat_GoesThroughCore(t *testing.T) {
	fake := &fakeGlueClient{}
	onGetSchemaByDefinitionReturning(fake, knownAvroVersionID)

	enc := newCoreEncoder(t, fake)
	s, err := NewSerializerWithEncoder(avroConfig(), enc)
	require.NoError(t, err)

	record, _ := avroTestRecord()
	out, err := s.Serialize("my-topic", record)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(out), gsrcore.WireFormatHeaderSize, "output must carry GSR header")
	require.Equal(t, byte(gsrcore.WireFormatVersionByte), out[0])
	require.Equal(t, byte(gsrcore.CompressionByteNone), out[1])
}

// TestSerialize_JsonFormat_GoesThroughCore mirrors the Avro test for JSON.
func TestSerialize_JsonFormat_GoesThroughCore(t *testing.T) {
	fake := &fakeGlueClient{}
	onGetSchemaByDefinitionReturning(fake, "22222222-2222-2222-2222-222222222222")

	enc := newCoreEncoder(t, fake)
	s, err := NewSerializerWithEncoder(jsonConfig(), enc)
	require.NoError(t, err)

	wrapper, err := gsrjson.NewJsonDataWithSchema(
		`{"type":"object","properties":{"name":{"type":"string"}},"required":["name"]}`,
		`{"name":"alice"}`,
	)
	require.NoError(t, err)

	out, err := s.Serialize("my-json-topic", wrapper)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(out), gsrcore.WireFormatHeaderSize)
	require.Equal(t, byte(gsrcore.WireFormatVersionByte), out[0])
	require.Equal(t, byte(gsrcore.CompressionByteNone), out[1])
}

// TestSerialize_SchemaName covers how the serializer picks the schema name.
// A schemaName in the configuration wins over the strategy. A nil or
// typed-nil strategy falls back to the default, which passes the topic
// through without the "-value" suffix of earlier releases.
func TestSerialize_SchemaName(t *testing.T) {
	var typedNil *suffixStrategy
	fixed := map[string]string{"schemaName": "from-config"}
	suffix := suffixStrategy{suffix: "-custom"}
	rows := []struct {
		name      string
		gsrConfig map[string]string
		// omit builds the serializer with NewSerializerWithEncoder.
		omit     bool
		strategy gsrcore.SchemaNameStrategy
		want     string
	}{
		{"strategy=omitted/key=none", nil, true, nil, "orders"},
		{"strategy=omitted/key=set", fixed, true, nil, "from-config"},
		{"strategy=suffix/key=none", nil, false, suffix, "orders-custom"},
		{"strategy=suffix/key=set", fixed, false, suffix, "from-config"},
		{"strategy=suffix/key=empty", map[string]string{"schemaName": ""}, false, suffix, "orders-custom"},
		{"strategy=nil/key=none", nil, false, nil, "orders"},
		{"strategy=nil/key=set", fixed, false, nil, "from-config"},
		{"strategy=typed-nil/key=none", nil, false, typedNil, "orders"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			var got []string
			fake := &gluefake.Scripted{OnGetSchemaByDefinition: func(in *glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error) {
				got = append(got, aws.ToString(in.SchemaId.SchemaName))
				return gluefake.ServesVersion(knownAvroVersionID)(in)
			}}
			cfg := configFor(common.DataFormatAvro, row.gsrConfig)
			var s *Serializer
			var err error
			if row.omit {
				s, err = NewSerializerWithEncoder(cfg, newCoreEncoder(t, fake))
			} else {
				s, err = NewSerializerWithEncoderAndStrategy(cfg, newCoreEncoder(t, fake), row.strategy)
			}
			require.NoError(t, err)

			record, _ := avroTestRecord()
			_, err = s.Serialize("orders", record)
			require.NoError(t, err)
			require.Equal(t, []string{row.want}, got)
			assert.False(t, strings.HasSuffix(got[0], "-value"), "the hard-coded '-value' suffix was removed")
		})
	}
}

// TestSerialize_NilData_ReturnsNil locks in the legacy behavior that nil
// payload is a no-op (mirrors Java's Optional/null-tolerant input).
func TestSerialize_NilData_ReturnsNil(t *testing.T) {
	fake := &fakeGlueClient{}
	enc := newCoreEncoder(t, fake)
	s, err := NewSerializerWithEncoder(avroConfig(), enc)
	require.NoError(t, err)

	out, err := s.Serialize("any-topic", nil)
	require.NoError(t, err)
	require.Nil(t, out)
}

// suffixStrategy is a tiny SchemaNameStrategy implementation that lets the
// strategy-injection tests prove the strategy field actually wires through.
type suffixStrategy struct{ suffix string }

func (s suffixStrategy) SchemaName(transportName string, _ interface{}, _ bool) string {
	return transportName + s.suffix
}

// TestSerializer_ClosedOperations closes the serializer, or only its core
// encoder, and calls each operation. A closed core makes no Glue call even
// when the serializer still reports itself open. ValidateData never reaches
// the registry, so it succeeds when only the core is closed.
func TestSerializer_ClosedOperations(t *testing.T) {
	ops := map[string]func(s *Serializer) error{
		"Serialize": func(s *Serializer) error {
			record, _ := avroTestRecord()
			_, err := s.Serialize("orders", record)
			return err
		},
		"ValidateData": func(s *Serializer) error {
			record, _ := avroTestRecord()
			return s.ValidateData(record)
		},
		"Encode": func(s *Serializer) error {
			schema := &gsrcore.Schema{SchemaDefinition: rawJSONSchema, DataFormat: "JSON", SchemaName: "events"}
			_, err := s.Encode("events", schema, []byte(`{"name":"a"}`))
			return err
		},
	}
	for _, op := range []string{"Serialize", "ValidateData", "Encode"} {
		for _, closer := range []string{"serializer", "core"} {
			t.Run("op="+op+"/closed="+closer, func(t *testing.T) {
				fake := &gluefake.Scripted{}
				enc := newCoreEncoder(t, fake, func(o *gsrcore.GsrEncoderOptions) { o.SchemaAutoRegistrationEnabled = true })
				s, err := NewSerializerWithEncoder(avroConfig(), enc)
				require.NoError(t, err)
				if closer == "serializer" {
					require.NoError(t, s.Close())
				} else {
					require.NoError(t, enc.Close())
				}

				err = ops[op](s)
				if op == "ValidateData" && closer == "core" {
					assert.NoError(t, err)
				} else {
					assert.ErrorIs(t, err, ErrClosed)
				}
				assert.Zero(t, fake.Count("GetSchemaByDefinition"))
				assert.Zero(t, fake.Count("CreateSchema"))
				assert.Zero(t, fake.Count("RegisterSchemaVersion"))
			})
		}
	}
}

// TestSerializer_OpenEdgeCases holds the checks on an open serializer that sit
// next to the closed ones. Each entry point is its own subtest with a fresh
// serializer.
func TestSerializer_OpenEdgeCases(t *testing.T) {
	t.Run("op=Encode/schema=nil", func(t *testing.T) {
		s, err := NewSerializerWithEncoder(jsonConfig(), newCoreEncoder(t, &gluefake.Scripted{}))
		require.NoError(t, err)
		_, err = s.Encode("events", nil, []byte(`{}`))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "schema cannot be nil")
	})

	t.Run("op=ValidateData/data=record", func(t *testing.T) {
		s, err := NewSerializerWithEncoder(avroConfig(), newCoreEncoder(t, &gluefake.Scripted{}))
		require.NoError(t, err)
		record, _ := avroTestRecord()
		assert.NoError(t, s.ValidateData(record))
	})

	t.Run("op=ValidateData/data=nil", func(t *testing.T) {
		s, err := NewSerializerWithEncoder(avroConfig(), newCoreEncoder(t, &gluefake.Scripted{}))
		require.NoError(t, err)
		assert.ErrorIs(t, s.ValidateData(nil), ErrNilData)
	})

	t.Run("op=Close/receiver=nil", func(t *testing.T) {
		var nilSerializer *Serializer
		assert.NoError(t, nilSerializer.Close())
	})
}

// TestSerialize_CloseRace lands Close while Serialize calls run. Each call
// returns a frame or ErrClosed, and the race detector sees no data race.
// The burst row starts Close with the workers. In the slow-glue row, Close
// lands while the lookups are in flight.
func TestSerialize_CloseRace(t *testing.T) {
	rows := []struct {
		name                string
		workers, iterations int
		glueDelay, closeAt  time.Duration
	}{
		{"burst/workers=8/iterations=50", 8, 50, 0, 0},
		{"slow-glue/workers=8/iterations=1", 8, 1, 10 * time.Millisecond, 3 * time.Millisecond},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			serve := gluefake.ServesVersion(knownAvroVersionID)
			fake := &gluefake.Scripted{OnGetSchemaByDefinition: func(in *glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error) {
				time.Sleep(row.glueDelay)
				return serve(in)
			}}
			s, err := NewSerializerWithEncoder(avroConfig(), newCoreEncoder(t, fake))
			require.NoError(t, err)
			record, _ := avroTestRecord()

			var closeErr error
			res := testkit.RunCloseRace(t, testkit.CloseRace{
				Workers: row.workers, Iterations: row.iterations, CloseAfter: row.closeAt,
				Op: func() error {
					_, err := s.Serialize("orders", record)
					return err
				},
				Close: func() error {
					closeErr = s.Close()
					return closeErr
				},
				IsClosed: func(err error) bool { return errors.Is(err, ErrClosed) },
			})
			require.NoError(t, closeErr, "the first Close")
			assert.Nil(t, closeErr, "Close during the race")
			assert.Equal(t, row.workers*row.iterations, res.OK+res.Closed, "every call returns a frame or ErrClosed")

			_, err = s.Serialize("orders", record)
			require.ErrorIs(t, err, ErrClosed)
			require.NoError(t, s.Close(), "a second Close is a no-op")
		})
	}
}

// recordingStrategy keeps what the serializer hands to the naming strategy.
type recordingStrategy struct {
	data  *interface{}
	isKey *bool
}

func (r recordingStrategy) SchemaName(transportName string, data interface{}, isKey bool) string {
	*r.data, *r.isKey = data, isKey
	if isKey {
		return transportName + "-key"
	}
	return transportName + "-value"
}

// Java calls getSchemaName(topic, data, isKey), so a custom strategy sees the
// record and whether the serializer writes keys.
func TestSerialize_StrategyReceivesDataAndKeyFlag(t *testing.T) {
	for _, isKey := range []bool{false, true} {
		var seenData interface{}
		var seenKey bool
		var schemaName string
		id := knownAvroVersionID
		fake := &fakeGlueClient{}
		fake.On("GetSchemaByDefinition", mock.Anything, mock.Anything).
			Run(func(args mock.Arguments) {
				schemaName = aws.ToString(args.Get(1).(*glue.GetSchemaByDefinitionInput).SchemaId.SchemaName)
			}).
			Return(&glue.GetSchemaByDefinitionOutput{SchemaVersionId: &id, Status: types.SchemaVersionStatusAvailable}, nil)

		cfg := common.NewConfiguration(map[string]any{
			common.DataFormatTypeKey: common.DataFormatAvro,
			common.IsKeyKey:          isKey,
		})
		s, err := NewSerializerWithEncoderAndStrategy(cfg, newCoreEncoder(t, fake), recordingStrategy{data: &seenData, isKey: &seenKey})
		require.NoError(t, err)

		record, _ := avroTestRecord()
		_, err = s.Serialize("orders", record)
		require.NoError(t, err)
		require.Same(t, record, seenData, "the strategy gets the value passed to Serialize")
		require.Equal(t, isKey, seenKey)
		if isKey {
			require.Equal(t, "orders-key", schemaName)
		} else {
			require.Equal(t, "orders-value", schemaName)
		}
	}
}

const rawJSONSchema = `{"type":"object","properties":{"name":{"type":"string"}},"required":["name"]}`

// Java checks JSON bytes against the schema before it registers them, so bad
// bytes must not reach Glue.
func TestEncode_JSONBytesFailingSchemaRejected(t *testing.T) {
	jsonSchema := func() *gsrcore.Schema {
		return &gsrcore.Schema{SchemaDefinition: rawJSONSchema, DataFormat: "JSON", SchemaName: "events"}
	}
	for name, cfg := range map[string]*common.Configuration{
		"json configured": jsonConfig(),
		"avro configured": avroConfig(),
	} {
		t.Run(name, func(t *testing.T) {
			fake := &fakeGlueClient{}
			onGetSchemaByDefinitionReturning(fake, knownAvroVersionID)
			s, err := NewSerializerWithEncoder(cfg, newCoreEncoder(t, fake))
			require.NoError(t, err)

			for _, bad := range [][]byte{[]byte(`{"age":3}`), []byte(`not json`), {}} {
				_, err := s.Encode("events", jsonSchema(), bad)
				require.Error(t, err, "bytes %q", bad)
			}
			fake.AssertNotCalled(t, "GetSchemaByDefinition", mock.Anything, mock.Anything)

			out, err := s.Encode("events", jsonSchema(), []byte(`{"name":"ada"}`))
			require.NoError(t, err)
			require.Equal(t, byte(gsrcore.WireFormatVersionByte), out[0])
			require.Equal(t, []byte(`{"name":"ada"}`), out[gsrcore.WireFormatHeaderSize:])
			fake.AssertNumberOfCalls(t, "GetSchemaByDefinition", 1)
		})
	}
}
