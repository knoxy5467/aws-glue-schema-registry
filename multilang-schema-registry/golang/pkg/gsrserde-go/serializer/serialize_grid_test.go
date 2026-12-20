package serializer

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/avrotest"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/avro"
	gsrjson "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/json"
)

const (
	gridRegistry  = "test-registry"
	gridTopic     = "orders"
	gridFixedName = "fixed-name"
	gridSeededID  = "0f0e0d0c-0b0a-4908-8706-050403020100"
	gridOtherID   = "a1a2a3a4-b1b2-4c1c-8d1d-e1e2e3e4e5e6"
	// gridOtherDefinition is an earlier version of the schema in the
	// version-missing state.
	gridOtherDefinition = `{"earlier":"version"}`
	transportKey        = "x-amz-meta-transport"
)

// wrappersJavaText is what Java ProtobufSerializer.getSchemaDefinition
// returns for a StringValue (schema-registry-serde 3.0.1 on Java 17): the
// text of the whole wrappers.proto file.
const wrappersJavaText = `syntax = "proto3";

package google.protobuf;

option java_package = "com.google.protobuf";
option java_outer_classname = "WrappersProto";
option java_multiple_files = true;
option cc_enable_arenas = true;
option csharp_namespace = "Google.Protobuf.WellKnownTypes";
option go_package = "google.golang.org/protobuf/types/known/wrapperspb";
option objc_class_prefix = "GPB";

message DoubleValue {
  double value = 1;
}

message FloatValue {
  float value = 1;
}

message Int64Value {
  int64 value = 1;
}

message UInt64Value {
  uint64 value = 1;
}

message Int32Value {
  int32 value = 1;
}

message UInt32Value {
  uint32 value = 1;
}

message BoolValue {
  bool value = 1;
}

message StringValue {
  string value = 1;
}

message BytesValue {
  bytes value = 1;
}
`

// gridSample holds a value of one format and the text that the Java client
// registers for it. Its body check does not call the library.
type gridSample struct {
	format     common.DataFormat
	glueFormat types.DataFormat
	data       any
	javaText   string
	body       func(t *testing.T, body []byte)
}

func readJavaText(t *testing.T, rel string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "javatext", rel))
	require.NoError(t, err)
	return string(raw)
}

// The inputs are pretty-printed, so the registered text differs from the
// caller's text unless the serializer prints it the Java way.
var gridSamples = map[string]func(t *testing.T) gridSample{
	"AVRO": func(t *testing.T) gridSample {
		javaText := readJavaText(t, "avro/a02_simple_pretty.java.txt")
		value := map[string]any{"id": int64(7), "name": "hello"}
		return gridSample{
			format: common.DataFormatAvro, glueFormat: types.DataFormatAvro,
			data:     avro.NewAvroRecord(readJavaText(t, "avro/a02_simple_pretty.avsc"), value),
			javaText: javaText,
			body: func(t *testing.T, body []byte) {
				assert.Equal(t, avrotest.Encode(t, javaText, value), body)
			},
		}
	},
	"JSON": func(t *testing.T) gridSample {
		const payload = `{"name":"alice","age":3}`
		data, err := gsrjson.NewJsonDataWithSchema(readJavaText(t, "json/j03_pretty.json"), payload)
		require.NoError(t, err)
		return gridSample{
			format: common.DataFormatJSON, glueFormat: types.DataFormatJson,
			data:     data,
			javaText: readJavaText(t, "json/j03_pretty.java.txt"),
			body:     func(t *testing.T, body []byte) { assert.JSONEq(t, payload, string(body)) },
		}
	},
	// Java numbers the messages of a file in the sorted order of their full
	// names (MessageIndexFinder.getAll). In wrappers.proto that gives
	// BoolValue 0, BytesValue 1, DoubleValue 2, FloatValue 3, Int32Value 4,
	// Int64Value 5 and StringValue 6.
	"PROTOBUF": func(t *testing.T) gridSample {
		marshalled, err := proto.Marshal(wrapperspb.String("hello"))
		require.NoError(t, err)
		return gridSample{
			format: common.DataFormatProtobuf, glueFormat: types.DataFormatProtobuf,
			data:     wrapperspb.String("hello"),
			javaText: wrappersJavaText,
			body: func(t *testing.T, body []byte) {
				assert.Equal(t, append([]byte{0x06}, marshalled...), body)
			},
		}
	},
	// A value that supplies its own JSON schema.
	"JSON-provider": func(t *testing.T) gridSample {
		return gridSample{
			format: common.DataFormatJSON, glueFormat: types.DataFormatJson,
			data:     orderedCar{Make: "x", Wheels: 4},
			javaText: orderedCarSchema,
			body: func(t *testing.T, body []byte) {
				assert.JSONEq(t, `{"make":"x","wheels":4}`, string(body))
			},
		}
	},
}

type gridCell struct {
	format, compression, state, naming string
}

func (c gridCell) name() string {
	return c.format + "/" + c.compression + "/" + c.state + "/" + c.naming
}

var compressionBytes = map[string]byte{"NONE": wire.CompressionNone, "ZLIB": wire.CompressionZlib}

// TestSerialize_Grid crosses format, compression, registry state and the
// source of the schema name. Each cell has its own fake and serializer.
func TestSerialize_Grid(t *testing.T) {
	for _, format := range []string{"AVRO", "JSON", "PROTOBUF"} {
		for _, compression := range []string{"NONE", "ZLIB"} {
			for _, state := range []string{"found", "schema-missing", "version-missing"} {
				for _, naming := range []string{"topic", "config-name"} {
					c := gridCell{format, compression, state, naming}
					t.Run(c.name(), func(t *testing.T) { runSerializeCell(t, c) })
				}
			}
		}
	}
	c := gridCell{"JSON-provider", "NONE", "schema-missing", "topic"}
	t.Run(c.name(), func(t *testing.T) { runSerializeCell(t, c) })
}

func runSerializeCell(t *testing.T, c gridCell) {
	sample := gridSamples[c.format](t)
	schemaName, gsrConfig := gridTopic, map[string]string(nil)
	if c.naming == "config-name" {
		schemaName, gsrConfig = gridFixedName, map[string]string{"schemaName": gridFixedName}
	}
	fake := gluefake.New()
	switch c.state {
	case "found":
		fake.Seed(gridRegistry, schemaName, sample.javaText, sample.glueFormat, gridSeededID)
	case "version-missing":
		fake.Seed(gridRegistry, schemaName, gridOtherDefinition, sample.glueFormat, gridOtherID)
	}
	enc, err := gsrcore.NewGsrEncoderForTest(fake, gsrcore.GsrEncoderOptions{
		RegistryName:                  gridRegistry,
		CompressionType:               c.compression,
		SchemaAutoRegistrationEnabled: true,
	})
	require.NoError(t, err)
	s, err := NewSerializerWithEncoder(configFor(sample.format, gsrConfig), enc)
	require.NoError(t, err)

	out, err := s.Serialize(gridTopic, sample.data)
	require.NoError(t, err)

	wantID := gridSeededID
	if c.state != "found" {
		id, ok := fake.VersionIDFor(gridRegistry, schemaName, sample.javaText)
		require.True(t, ok, "the fake stored no version for the Java text")
		wantID = id
	}
	frame := wire.Parse(t, out)
	assert.Equal(t, wire.Version, frame.Version)
	assert.Equal(t, compressionBytes[c.compression], frame.Compression)
	assert.Equal(t, wantID, frame.VersionID)
	body := frame.Body
	if c.compression == "ZLIB" {
		body = wire.Unzlib(t, body)
	}
	sample.body(t, body)

	checkGlueLedger(t, c.state, fake.Calls(), schemaName, sample, wantID)

	again, err := s.Serialize(gridTopic, sample.data)
	require.NoError(t, err)
	assert.Len(t, fake.Calls(), len(wantMethods[c.state]), "a second call must be served from the cache")
	if c.compression == "NONE" {
		assert.Equal(t, out, again)
	}
}

var wantMethods = map[string][]string{
	"found":           {"GetSchemaByDefinition"},
	"schema-missing":  {"GetSchemaByDefinition", "CreateSchema", "PutSchemaVersionMetadata"},
	"version-missing": {"GetSchemaByDefinition", "RegisterSchemaVersion", "PutSchemaVersionMetadata"},
}

// checkGlueLedger checks the exact call sequence and every input field the
// serializer controls. The transport metadata carries the topic even when the
// schema name comes from the configuration.
func checkGlueLedger(t *testing.T, state string, calls []gluefake.Call, schemaName string, sample gridSample, versionID string) {
	t.Helper()
	methods := make([]string, len(calls))
	for i, c := range calls {
		methods[i] = c.Method
	}
	require.Equal(t, wantMethods[state], methods)
	for _, c := range calls {
		switch in := c.Input.(type) {
		case *glue.GetSchemaByDefinitionInput:
			assert.Equal(t, gridRegistry, aws.ToString(in.SchemaId.RegistryName))
			assert.Equal(t, schemaName, aws.ToString(in.SchemaId.SchemaName))
			assert.Equal(t, sample.javaText, aws.ToString(in.SchemaDefinition))
		case *glue.CreateSchemaInput:
			assert.Equal(t, gridRegistry, aws.ToString(in.RegistryId.RegistryName))
			assert.Equal(t, schemaName, aws.ToString(in.SchemaName))
			assert.Equal(t, sample.glueFormat, in.DataFormat)
			assert.Equal(t, sample.javaText, aws.ToString(in.SchemaDefinition))
		case *glue.RegisterSchemaVersionInput:
			assert.Equal(t, gridRegistry, aws.ToString(in.SchemaId.RegistryName))
			assert.Equal(t, schemaName, aws.ToString(in.SchemaId.SchemaName))
			assert.Equal(t, sample.javaText, aws.ToString(in.SchemaDefinition))
		case *glue.PutSchemaVersionMetadataInput:
			assert.Equal(t, versionID, aws.ToString(in.SchemaVersionId))
			assert.Equal(t, transportKey, aws.ToString(in.MetadataKeyValue.MetadataKey))
			assert.Equal(t, gridTopic, aws.ToString(in.MetadataKeyValue.MetadataValue))
		}
	}
}

// encodeSchemas are the schemas of the raw-bytes grid. Encode adds the
// protobuf message index from AdditionalInfo, where Java expects the caller
// to add it (see the Encode doc). demo.Greeting is message 0.
var encodeSchemas = map[string]*gsrcore.Schema{
	"JSON":     {DataFormat: "JSON", SchemaName: "events", SchemaDefinition: rawJSONSchema},
	"AVRO":     {DataFormat: "AVRO", SchemaName: "events", SchemaDefinition: avrotest.Rec("TestRecord", avrotest.Field("message", avrotest.Prim("string")))},
	"PROTOBUF": {DataFormat: "PROTOBUF", SchemaName: "events", SchemaDefinition: "syntax = \"proto3\";\npackage demo;\n\nmessage Greeting {\n  string text = 1;\n}\n", AdditionalInfo: "demo.Greeting"},
}

var encodeBytes = map[string][]byte{
	"valid":         []byte(`{"name":"ada"}`),
	"missing-field": []byte(`{"age":3}`),
	"not-json":      []byte(`not json`),
	"empty":         {},
}

// TestEncode_RawBytesGrid crosses the schema format, the configured format
// and the bytes. Like Java, only JSON bytes are checked, and only against
// the schema; the configured format never matters.
func TestEncode_RawBytesGrid(t *testing.T) {
	for _, schemaFormat := range []string{"JSON", "AVRO", "PROTOBUF"} {
		for _, configured := range []common.DataFormat{common.DataFormatAvro, common.DataFormatJSON, common.DataFormatProtobuf} {
			for _, bytesName := range []string{"valid", "missing-field", "not-json", "empty"} {
				name := "schema=" + schemaFormat + "/configured=" + configured.String() + "/bytes=" + bytesName
				t.Run(name, func(t *testing.T) {
					fake := &gluefake.Scripted{OnGetSchemaByDefinition: gluefake.ServesVersion(gridSeededID)}
					s, err := NewSerializerWithEncoder(configFor(configured, nil), newCoreEncoder(t, fake))
					require.NoError(t, err)
					schema := *encodeSchemas[schemaFormat]
					data := encodeBytes[bytesName]

					out, err := s.Encode("events", &schema, data)
					if schemaFormat == "JSON" && bytesName != "valid" {
						require.ErrorContains(t, err, "failed to validate data against the schema")
						assert.Zero(t, fake.Count("GetSchemaByDefinition"), "rejected bytes must not reach Glue")
						return
					}
					require.NoError(t, err)
					assert.Equal(t, 1, fake.Count("GetSchemaByDefinition"))
					want := data
					if schemaFormat == "PROTOBUF" {
						want = append([]byte{0x00}, data...)
					}
					assert.Equal(t, wire.Build(t, gridSeededID, wire.CompressionNone, want), out)
				})
			}
		}
	}
}
