package gsrserde_test

import (
	"bytes"
	"compress/zlib"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/avrotest"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/errassert"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer"
	avrodes "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer/avro"
	protodes "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer/protobuf"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/avro"
	jsonser "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/json"
	protoser "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/protobuf"
)

const (
	contractVersionID  = "11111111-2222-3333-4444-555555555555"
	contractAvroSchema = `{"type":"record","name":"R","fields":[{"name":"a","type":"long"}]}`
	contractJSONSchema = `{"type":"object","properties":{"a":{"type":"integer"}}}`
	contractProtoText  = `syntax = "proto3"; message Msg { string v = 1; }`
)

// malformedSentinels are the per-format sentinels of a malformed body.
var malformedSentinels = map[string]error{
	"AVRO": gsrcore.ErrMalformedAvro, "JSON": gsrcore.ErrMalformedJSON, "PROTOBUF": gsrcore.ErrMalformedProtobuf,
}

// knownDeviation names the cells that assert an outcome other than Java's.
// Every cell meets the Java outcome today.
var knownDeviation = map[string]string{}

// requirePinned fails unless knownDeviation holds n cells under the running
// test, so that no entry outlives its cell.
func requirePinned(t *testing.T, n int) {
	got := 0
	for cell := range knownDeviation {
		if strings.HasPrefix(cell, t.Name()+"/") {
			got++
		}
	}
	assert.Equal(t, n, got, "knownDeviation entries under %s", t.Name())
}

func newContractSerializer(t *testing.T, format common.DataFormat, g *gluefake.Scripted) *serializer.Serializer {
	t.Helper()
	enc, err := gsrcore.NewGsrEncoderForTest(g, gsrcore.GsrEncoderOptions{
		RegistryName:                  "contract-registry",
		SchemaAutoRegistrationEnabled: true,
	})
	require.NoError(t, err)
	s, err := serializer.NewSerializerWithEncoder(testkit.Config(format, nil), enc)
	require.NoError(t, err)
	return s
}

func newContractDeserializer(t *testing.T, cfg *common.Configuration, g *gluefake.Scripted) *deserializer.Deserializer {
	t.Helper()
	dec, err := gsrcore.NewGsrDecoderForTest(g, gsrcore.GsrDecoderOptions{RegistryName: "contract-registry"})
	require.NoError(t, err)
	d, err := deserializer.NewDeserializerWithDecoder(cfg, dec)
	require.NoError(t, err)
	return d
}

// contractFrame builds a frame for the contract version id.
func contractFrame(t *testing.T, compression byte, body []byte) []byte {
	return wire.Build(t, contractVersionID, compression, body)
}

// fetches scripts the schema fetch of a registry that serves one schema.
func fetches(format types.DataFormat, definition string) *gluefake.Scripted {
	return &gluefake.Scripted{OnGetSchemaVersion: gluefake.ServesSchema(format, definition)}
}

// requireChain fails unless err is an error with every property of want.
func requireChain(t *testing.T, err error, want errassert.Want) {
	t.Helper()
	require.Error(t, err)
	if want.GSR {
		assert.ErrorIs(t, err, gsrcore.ErrGSR)
	}
	for _, target := range want.Is {
		assert.ErrorIs(t, err, target)
	}
	for _, target := range want.IsNot {
		assert.NotErrorIs(t, err, target)
	}
	if want.As != nil {
		assert.ErrorAs(t, err, want.As)
	}
	if want.Text != "" {
		assert.Contains(t, err.Error(), want.Text)
	}
}

// apiCode returns the code of the SDK error in the chain.
func apiCode(t *testing.T, err error) string {
	t.Helper()
	var apiErr smithy.APIError
	require.True(t, errors.As(err, &apiErr), "errors.As must reach the SDK error: %v", err)
	return apiErr.ErrorCode()
}

// lookupFails scripts a schema lookup that returns err.
func lookupFails(err error) func(*glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error) {
	return func(*glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error) { return nil, err }
}

func validJSON(t *testing.T) any {
	d, err := jsonser.NewJsonDataWithSchema(contractJSONSchema, `{"a":1}`)
	require.NoError(t, err)
	return d
}

// zlibOf compresses with the standard library.
func zlibOf(t *testing.T, body []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := zlib.NewWriter(&buf)
	_, err := w.Write(body)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return buf.Bytes()
}

var serializeCalls = []string{"GetSchemaByDefinition", "CreateSchema", "RegisterSchemaVersion"}

func TestErrorsContract_SerializeAndDeserializeWrapErrGSR(t *testing.T) {
	t.Run("serialize", testSerializeContract)
	t.Run("deserialize", testDeserializeContract)
}

// Java returns null for null input in GlueSchemaRegistryKafkaSerializer.serialize
// and GlueSchemaRegistryKafkaDeserializer.deserialize, and Go does the same.
func testSerializeContract(t *testing.T) {
	// Each format has a valid input, the body its frame carries and the typed
	// cause of an input of the wrong type. The Protobuf body is the index of
	// StringValue in wrappers.proto (6), then field 1.
	record := map[string]any{"a": int64(1)}
	formats := []struct {
		format common.DataFormat
		valid  any
		body   []byte
		cause  error
	}{
		{common.DataFormatAvro, avro.NewAvroRecord(contractAvroSchema, record), avrotest.Encode(t, contractAvroSchema, record), avro.ErrInvalidAvroData},
		{common.DataFormatJSON, validJSON(t), []byte(`{"a":1}`), jsonser.ErrInvalidJsonData},
		{common.DataFormatProtobuf, wrapperspb.String("x"), []byte{0x06, 0x0a, 0x01, 'x'}, protoser.ErrInvalidProtoMessage},
	}
	// A script builds the registry of a row and returns the error that the row
	// wants, with a target of its own for errors.As.
	outcomes := []struct {
		name   string
		script func(*gluefake.Scripted) errassert.Want
		code   string
		calls  [3]int
	}{
		{"lookup-throttled", func(g *gluefake.Scripted) errassert.Want {
			g.OnGetSchemaByDefinition = lookupFails(gluefake.Throttled())
			return errassert.Want{GSR: true, As: new(smithy.APIError)}
		}, "ThrottlingException", [3]int{1, 0, 0}},
		{"register-denied", func(g *gluefake.Scripted) errassert.Want {
			g.OnGetSchemaByDefinition = lookupFails(gluefake.EntityNotFound("Schema is not found."))
			g.OnCreateSchema = func(*glue.CreateSchemaInput) (*glue.CreateSchemaOutput, error) { return nil, gluefake.AccessDenied() }
			return errassert.Want{GSR: true, As: new(*types.AccessDeniedException)}
		}, "", [3]int{1, 1, 0}},
		{"version-pending", func(g *gluefake.Scripted) errassert.Want {
			g.OnGetSchemaByDefinition = func(*glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error) {
				return &glue.GetSchemaByDefinitionOutput{SchemaVersionId: aws.String(contractVersionID), Status: types.SchemaVersionStatusPending}, nil
			}
			return errassert.Want{GSR: true, Text: "Schema Found but status is PENDING"}
		}, "", [3]int{1, 0, 0}},
		{"register-throttled", func(g *gluefake.Scripted) errassert.Want {
			g.OnGetSchemaByDefinition = lookupFails(gluefake.EntityNotFound("Schema version is not found."))
			g.OnRegisterSchemaVersion = func(*glue.RegisterSchemaVersionInput) (*glue.RegisterSchemaVersionOutput, error) {
				return nil, gluefake.Throttled()
			}
			return errassert.Want{GSR: true, As: new(smithy.APIError)}
		}, "ThrottlingException", [3]int{1, 0, 1}},
	}
	for _, f := range formats {
		for _, o := range outcomes {
			// The version-registration path does not depend on the format.
			if o.name == "register-throttled" && f.format != common.DataFormatJSON {
				continue
			}
			t.Run(f.format.String()+"/"+o.name, func(t *testing.T) {
				g := &gluefake.Scripted{}
				want := o.script(g)
				_, err := newContractSerializer(t, f.format, g).Serialize("topic", f.valid)
				requireChain(t, err, want)
				if o.code != "" {
					assert.Equal(t, o.code, apiCode(t, err))
				}
				for i, m := range serializeCalls {
					assert.Equal(t, o.calls[i], g.Count(m), "calls of %s", m)
				}
			})
		}
		t.Run(f.format.String()+"/success", func(t *testing.T) {
			g := &gluefake.Scripted{OnGetSchemaByDefinition: gluefake.ServesVersion(contractVersionID)}
			out, err := newContractSerializer(t, f.format, g).Serialize("topic", f.valid)
			require.NoError(t, err)
			want := wire.Frame{Version: wire.Version, Compression: wire.CompressionNone, VersionID: contractVersionID, Body: f.body}
			assert.Equal(t, want, wire.Parse(t, out))
		})
		for name, data := range map[string]any{"string": "text", "int": 42} {
			t.Run(f.format.String()+"/wrong-type="+name, func(t *testing.T) {
				g := &gluefake.Scripted{}
				_, err := newContractSerializer(t, f.format, g).Serialize("topic", data)
				requireChain(t, err, errassert.Want{GSR: true, Is: []error{f.cause}})
				assert.Zero(t, g.Count("GetSchemaByDefinition"), "a value of the wrong type must not reach the registry")
			})
		}
		t.Run(f.format.String()+"/nil-data", func(t *testing.T) {
			g := &gluefake.Scripted{}
			out, err := newContractSerializer(t, f.format, g).Serialize("topic", nil)
			assert.NoError(t, err)
			assert.Nil(t, out)
			assert.Zero(t, g.Count("GetSchemaByDefinition"))
		})
	}

	jsonBad, err := jsonser.NewJsonDataWithSchema(contractJSONSchema, `{"a":"x"}`)
	require.NoError(t, err)
	payloads := []struct {
		name   string
		format common.DataFormat
		g      *gluefake.Scripted
		data   any
	}{
		{"JSON/payload-fails-the-schema", common.DataFormatJSON, &gluefake.Scripted{}, jsonBad},
		{"AVRO/schema-does-not-parse", common.DataFormatAvro, &gluefake.Scripted{}, avro.NewAvroRecord(`{`, map[string]any{"a": 1})},
		{"AVRO/data-does-not-match-the-schema", common.DataFormatAvro,
			&gluefake.Scripted{OnGetSchemaByDefinition: gluefake.ServesVersion(contractVersionID)},
			avro.NewAvroRecord(contractAvroSchema, map[string]any{"a": "x"})},
	}
	for _, p := range payloads {
		t.Run(p.name, func(t *testing.T) {
			_, err := newContractSerializer(t, p.format, p.g).Serialize("topic", p.data)
			requireChain(t, err, errassert.Want{GSR: true})
			assert.Zero(t, p.g.Count("CreateSchema"))
		})
	}

	t.Run("closed", func(t *testing.T) {
		s := newContractSerializer(t, common.DataFormatJSON, &gluefake.Scripted{})
		require.NoError(t, s.Close())
		_, err := s.Serialize("topic", formats[1].valid)
		requireChain(t, err, errassert.Want{GSR: true, Is: []error{serializer.ErrClosed}})
	})
}

func testDeserializeContract(t *testing.T) {
	jsonFrame := contractFrame(t, wire.CompressionNone, []byte(`{}`))
	text := bytes.Repeat([]byte("abcdefgh"), 100)
	truncated := zlibOf(t, text)
	truncated = truncated[:len(truncated)/2]
	badChecksum := zlibOf(t, text)
	badChecksum[len(badChecksum)-1] ^= 0xff
	zlibFrame := func(body []byte) []byte { return contractFrame(t, wire.CompressionZlib, body) }
	noCompression := func(body []byte) []byte { return contractFrame(t, wire.CompressionNone, body) }
	versionFails := func(err error) *gluefake.Scripted {
		return &gluefake.Scripted{OnGetSchemaVersion: func(*glue.GetSchemaVersionInput) (*glue.GetSchemaVersionOutput, error) { return nil, err }}
	}
	jsonServed := func() *gluefake.Scripted { return fetches(types.DataFormatJson, contractJSONSchema) }
	avroServed := func(schema string) *gluefake.Scripted { return fetches(types.DataFormatAvro, schema) }
	array := `{"type":"array","items":"int"}`
	overflow := append(append(avrotest.AppendZigzag(nil, 1), 0x00), avrotest.AppendZigzag(nil, math.MaxInt64)...)
	overflow = append(overflow, 0x00)

	incompatible := errassert.Want{GSR: true, Is: []error{gsrcore.ErrIncompatibleData}}
	malformedAvro := errassert.Want{GSR: true, Is: []error{gsrcore.ErrMalformedAvro}}
	cannotDecompress := errassert.Want{GSR: true, Text: "failed to decompress data"}
	stages := []struct {
		name   string
		format common.DataFormat
		g      *gluefake.Scripted
		data   []byte
		want   errassert.Want
		code   string
	}{
		{"glue-failure", common.DataFormatJSON, versionFails(gluefake.Throttled()), jsonFrame,
			errassert.Want{GSR: true, As: new(smithy.APIError)}, "ThrottlingException"},
		{"unknown-schema-version", common.DataFormatJSON, versionFails(gluefake.EntityNotFound("Schema version is not found.")), jsonFrame,
			errassert.Want{GSR: true, As: new(*types.EntityNotFoundException)}, ""},
		{"data-shorter-than-the-header", common.DataFormatJSON, &gluefake.Scripted{}, []byte{0x03, 0x00, 0x01}, incompatible, ""},
		{"bad-version-byte", common.DataFormatJSON, &gluefake.Scripted{}, append([]byte{0x07}, jsonFrame[1:]...), incompatible, ""},
		{"bad-compression-byte", common.DataFormatJSON, &gluefake.Scripted{}, append([]byte{0x03, 0x09}, jsonFrame[2:]...), incompatible, ""},
		{"bad-zlib-header-bytes", common.DataFormatJSON, jsonServed(), zlibFrame([]byte("not a zlib stream")), cannotDecompress, ""},
		{"bad-zlib-truncated-body", common.DataFormatJSON, jsonServed(), zlibFrame(truncated), cannotDecompress, ""},
		{"bad-zlib-corrupted-checksum", common.DataFormatJSON, jsonServed(), zlibFrame(badChecksum),
			errassert.Want{GSR: true, Is: []error{zlib.ErrChecksum}, Text: "failed to decompress data"}, ""},
		{"over-cap-inflate", common.DataFormatJSON, jsonServed(), zlibFrame(zlibOf(t, make([]byte, 64<<20+1))),
			errassert.Want{GSR: true, Text: "decompressed payload exceeds"}, ""},
		{"protobuf-index-outside-the-schema", common.DataFormatProtobuf, fetches(types.DataFormatProtobuf, contractProtoText), noCompression([]byte{0x09}),
			errassert.Want{GSR: true, Is: []error{gsrcore.ErrMessageTypeNotFound}}, ""},
		{"registry-format-not-supported", common.DataFormatAvro, fetches(types.DataFormat("YAML"), "x: 1"), noCompression([]byte{0x00}),
			errassert.Want{GSR: true, Is: []error{deserializer.ErrUnsupportedDataFormat}}, ""},
		{"avro-bytes-above-the-limit", common.DataFormatAvro, avroServed(`"bytes"`), noCompression(avrotest.AppendZigzag(nil, 1<<20+1)), malformedAvro, ""},
		{"avro-array-count-overflow", common.DataFormatAvro, avroServed(array), noCompression(overflow), malformedAvro, ""},
		{"avro-array-above-the-limit", common.DataFormatAvro, avroServed(array), noCompression(avrotest.AppendZigzag(nil, 1<<20+1)), malformedAvro, ""},
		{"avro-zero-width-array-items", common.DataFormatAvro, avroServed(`{"type":"array","items":"null"}`), noCompression([]byte{0x00}),
			errassert.Want{GSR: true, Is: []error{avrodes.ErrZeroWidthArrayItems}}, ""},
		{"avro-body-truncated", common.DataFormatAvro, avroServed(contractAvroSchema), noCompression([]byte{0x80}), malformedAvro, ""},
	}
	for _, s := range stages {
		t.Run("stage="+s.name, func(t *testing.T) {
			d := newContractDeserializer(t, testkit.Config(s.format, nil), s.g)
			got, err := d.Deserialize("topic", s.data)
			requireChain(t, err, s.want)
			assert.Nil(t, got)
			if s.code != "" {
				assert.Equal(t, s.code, apiCode(t, err))
			}
		})
	}
	requirePinned(t, 0)

	t.Run("closed", func(t *testing.T) {
		d := newContractDeserializer(t, testkit.Config(common.DataFormatJSON, nil), &gluefake.Scripted{})
		require.NoError(t, d.Close())
		_, err := d.Deserialize("topic", jsonFrame)
		requireChain(t, err, errassert.Want{GSR: true, Is: []error{deserializer.ErrClosed}})
	})
}

// The served format decides the decoder, and an option applies only to its
// own format. Java resolves the class of a SPECIFIC_RECORD or POJO message
// in DatumReaderInstance and ProtobufWireFormatDecoder before it reads the
// body. So a missing type wins over a malformed body in both clients, and the
// failure matches ErrGSR.
func TestDeserialize_ServedFormatByConfiguration(t *testing.T) {
	protoValue := func(t *testing.T, got any) {
		msg, ok := got.(proto.Message)
		require.True(t, ok, "result is %T", got)
		desc := msg.ProtoReflect().Descriptor()
		assert.Equal(t, "Msg", string(desc.FullName()))
		assert.Equal(t, "x", msg.ProtoReflect().Get(desc.Fields().ByName("v")).String())
	}
	served := []struct {
		name       string
		format     types.DataFormat
		definition string
		valid      []byte
		malformed  []byte
		check      func(*testing.T, any)
	}{
		{"AVRO", types.DataFormatAvro, `"string"`, avrotest.Encode(t, `"string"`, "hello"), []byte{0xFE, 0xFF, 0xFF, 0xFF, 0x0F},
			func(t *testing.T, got any) { assert.Equal(t, "hello", got) }},
		{"JSON", types.DataFormatJson, contractJSONSchema, []byte(`{"a":1}`), []byte(`{"a":`),
			func(t *testing.T, got any) { assert.Equal(t, `{"a":1}`, got) }},
		{"PROTOBUF", types.DataFormatProtobuf, contractProtoText, []byte{0x00, 0x0a, 0x01, 'x'}, []byte{0x00, 0xff, 0xff}, protoValue},
	}
	// The empty registry stands for a program that did not import the generated type.
	pojo := map[string]any{common.ProtobufMessageTypeKey: common.ProtobufMessageTypePOJO, common.ProtobufTypeResolverKey: &protoregistry.Types{}}
	configs := []struct {
		name    string
		format  common.DataFormat
		extra   map[string]any
		option  error
		applyTo string
	}{
		{"avro", common.DataFormatAvro, nil, nil, ""},
		{"json", common.DataFormatJSON, nil, nil, ""},
		{"protobuf", common.DataFormatProtobuf, nil, nil, ""},
		{"avro+SPECIFIC", common.DataFormatAvro, map[string]any{common.AvroRecordTypeKey: common.AvroRecordTypeSpecific},
			avrodes.ErrMissingAvroSpecificType, "AVRO"},
		{"protobuf+POJO", common.DataFormatProtobuf, pojo, protodes.ErrMissingProtobufPOJOType, "PROTOBUF"},
	}
	for _, s := range served {
		for _, c := range configs {
			for _, body := range []string{"valid", "malformed"} {
				t.Run("served="+s.name+"/config="+c.name+"/body="+body, func(t *testing.T) {
					data := s.valid
					if body == "malformed" {
						data = s.malformed
					}
					d := newContractDeserializer(t, testkit.Config(c.format, c.extra), fetches(s.format, s.definition))
					got, err := d.Deserialize("topic", contractFrame(t, wire.CompressionNone, data))
					switch {
					case c.applyTo == s.name:
						noSentinel := []error{gsrcore.ErrMalformedAvro, gsrcore.ErrMalformedJSON, gsrcore.ErrMalformedProtobuf}
						requireChain(t, err, errassert.Want{GSR: true, Is: []error{c.option}, IsNot: noSentinel})
					case body == "valid":
						require.NoError(t, err)
						s.check(t, got)
					default:
						var others []error
						for name, sentinel := range malformedSentinels {
							if name != s.name {
								others = append(others, sentinel)
							}
						}
						requireChain(t, err, errassert.Want{GSR: true, Is: []error{malformedSentinels[s.name]}, IsNot: others})
					}
				})
			}
		}
	}
	requirePinned(t, 0)
}

// recordingSecondary stands for the deserializer of a different wire format.
type recordingSecondary struct {
	topics []string
	data   [][]byte
	result any
	err    error
}

func (r *recordingSecondary) Deserialize(topic string, data []byte) (any, error) {
	r.topics = append(r.topics, topic)
	r.data = append(r.data, data)
	return r.result, r.err
}

// Java sends a message to its secondary deserializer when the first byte is
// not the GSR version byte, and to the registry otherwise
// (GlueSchemaRegistryKafkaDeserializer.deserializeByHeaderVersionByte). Java
// wraps a failure of the secondary in AWSSchemaRegistryException
// (SecondaryDeserializer.java:87-98), and Go puts ErrGSR in the chain.
func TestDeserialize_SecondaryDeserializer(t *testing.T) {
	boom := errors.New("secondary failed")
	jsonFrame := contractFrame(t, wire.CompressionNone, []byte(`{"a":1}`))
	rows := []struct {
		name          string
		data          []byte
		secondaryErr  error
		wantSecondary int
		wantResult    any
	}{
		{"non-GSR-text", []byte("not GSR"), nil, 1, "from secondary"},
		{"confluent-magic-byte", []byte{0x00, 0x00, 0x00, 0x00, 0x01, 'x'}, nil, 1, "from secondary"},
		{"version-byte-0x04", []byte{0x04}, nil, 1, "from secondary"},
		{"secondary-error", []byte("not GSR"), boom, 1, nil},
		{"GSR-frame", jsonFrame, nil, 0, `{"a":1}`},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			secondary := &recordingSecondary{result: "from secondary", err: r.secondaryErr}
			g := fetches(types.DataFormatJson, contractJSONSchema)
			cfg := testkit.Config(common.DataFormatJSON, map[string]any{common.SecondaryDeserializerKey: secondary})
			got, err := newContractDeserializer(t, cfg, g).Deserialize("orders", r.data)
			if r.secondaryErr != nil {
				requireChain(t, err, errassert.Want{GSR: true, Is: []error{boom}, Text: "secondary deserializer: secondary failed"})
			} else {
				assert.NoError(t, err)
			}
			assert.Equal(t, r.wantResult, got)
			require.Len(t, secondary.data, r.wantSecondary)
			if r.wantSecondary == 1 {
				assert.Equal(t, r.data, secondary.data[0])
				assert.Equal(t, "orders", secondary.topics[0])
			}
			// Only a GSR frame reaches the registry.
			assert.Equal(t, 1-r.wantSecondary, g.Count("GetSchemaVersion"))
		})
	}
	requirePinned(t, 0)
}
