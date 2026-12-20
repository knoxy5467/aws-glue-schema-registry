package serializer

import (
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/avro"
)

// countingFormat is a DataFormatSerializer that counts the calls the facade
// makes and records the data format placed on the schema.
type countingFormat struct {
	mu             sync.Mutex
	setInfoCalls   int
	validateCalls  int
	serializeCalls int
	schemaFormat   string
}

func (c *countingFormat) Serialize(interface{}) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.serializeCalls++
	return []byte("payload"), nil
}

func (c *countingFormat) GetSchemaDefinition(interface{}) (string, error) { return "{}", nil }

func (c *countingFormat) Validate(string, []byte) error { return nil }

func (c *countingFormat) ValidateObject(interface{}) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.validateCalls++
	return nil
}

func (c *countingFormat) SetAdditionalSchemaInfo(_ interface{}, schema *gsrcore.Schema) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setInfoCalls++
	c.schemaFormat = schema.DataFormat
	return nil
}

func configFor(format common.DataFormat, gsrConfig map[string]string) *common.Configuration {
	configs := map[string]any{common.DataFormatTypeKey: format}
	if gsrConfig != nil {
		configs[common.GSRConfigPathKey] = gsrConfig
	}
	return common.NewConfiguration(configs)
}

func TestSerialize_SetsAdditionalInfoOnce(t *testing.T) {
	fake := &fakeGlueClient{}
	onGetSchemaByDefinitionReturning(fake, knownAvroVersionID)
	s, err := NewSerializerWithEncoder(jsonConfig(), newCoreEncoder(t, fake))
	require.NoError(t, err)
	format := &countingFormat{}
	s.formatSerializer = format

	_, err = s.Serialize("topic", map[string]any{"k": "v"})
	require.NoError(t, err)

	require.Equal(t, 1, format.setInfoCalls, "SetAdditionalSchemaInfo must run once per message")
	require.Equal(t, 1, format.serializeCalls)
	require.Equal(t, 0, format.validateCalls, "the facade must not validate again before the format serializer does")
}

func TestSerialize_DataFormatFromConfig(t *testing.T) {
	cases := []struct {
		name   string
		format common.DataFormat
		want   string
	}{
		{"avro", common.DataFormatAvro, "AVRO"},
		{"json", common.DataFormatJSON, "JSON"},
		{"protobuf", common.DataFormatProtobuf, "PROTOBUF"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeGlueClient{}
			onGetSchemaByDefinitionReturning(fake, knownAvroVersionID)
			enc := newCoreEncoder(t, fake)
			s, err := NewSerializerWithEncoder(configFor(tc.format, nil), enc)
			require.NoError(t, err)
			format := &countingFormat{}
			s.formatSerializer = format

			// A plain Go map used to fall into the JSON branch whatever the configured
			// format was.
			schema, err := s.schemaFromData(map[string]any{"k": "v"}, "topic")
			require.NoError(t, err)
			require.Equal(t, tc.want, schema.DataFormat)

			if tc.format == common.DataFormatProtobuf {
				// The encoder needs a real message name for protobuf; the facade is
				// covered end to end by TestSerialize_ProtobufThroughFacade.
				return
			}
			_, err = s.Serialize("topic", map[string]any{"k": "v"})
			require.NoError(t, err)
			require.Equal(t, tc.want, format.schemaFormat)
			require.True(t, gsrcore.EncoderCacheHas(enc, "topic", tc.want),
				"the encoder must resolve the schema under the configured format")
		})
	}
}

func TestSerialize_ProtobufThroughFacade(t *testing.T) {
	fake := &fakeGlueClient{}
	onGetSchemaByDefinitionReturning(fake, knownAvroVersionID)
	s, err := NewSerializerWithEncoder(configFor(common.DataFormatProtobuf, nil), newCoreEncoder(t, fake))
	require.NoError(t, err)

	out, err := s.Serialize("topic", wrapperspb.String("hello"))
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(out), gsrcore.WireFormatHeaderSize)
}

// TestSerialize_RejectedInputs feeds inputs that the format layer rejects.
// None of them reaches Glue. A typed-nil protobuf message is the nil-data
// error for ValidateData and an error, not a panic, for Serialize.
func TestSerialize_RejectedInputs(t *testing.T) {
	ops := map[string]func(s *Serializer, data any) error{
		"Serialize": func(s *Serializer, data any) error {
			_, err := s.Serialize("topic", data)
			return err
		},
		"ValidateData": func(s *Serializer, data any) error { return s.ValidateData(data) },
		"schemaFromData": func(s *Serializer, data any) error {
			_, err := s.schemaFromData(data, "topic")
			return err
		},
	}
	rows := []struct {
		name, op string
		format   common.DataFormat
		data     any
		is       error
		text     string
	}{
		{"format=AVRO/data=protobuf-message/op=Serialize", "Serialize", common.DataFormatAvro, wrapperspb.String("not an avro record"), nil, ""},
		{"format=AVRO/data=record-without-schema/op=Serialize", "Serialize", common.DataFormatAvro, avro.NewAvroRecord("", map[string]any{}), nil, ""},
		{"format=AVRO/data=nil/op=schemaFromData", "schemaFromData", common.DataFormatAvro, nil, ErrNilData, ""},
		{"format=PROTOBUF/data=typed-nil-message/op=ValidateData", "ValidateData", common.DataFormatProtobuf, (*wrapperspb.StringValue)(nil), ErrNilData, ""},
		{"format=PROTOBUF/data=typed-nil-message/op=Serialize", "Serialize", common.DataFormatProtobuf, (*wrapperspb.StringValue)(nil), nil, "data cannot be nil"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			fake := &gluefake.Scripted{}
			s, err := NewSerializerWithEncoder(configFor(row.format, nil), newCoreEncoder(t, fake))
			require.NoError(t, err)

			var opErr error
			require.NotPanics(t, func() { opErr = ops[row.op](s, row.data) })
			require.Error(t, opErr)
			if row.is != nil {
				assert.ErrorIs(t, opErr, row.is)
			}
			if row.text != "" {
				assert.ErrorContains(t, opErr, row.text)
			}
			assert.Zero(t, fake.Count("GetSchemaByDefinition"), "a rejected input must not reach Glue")
		})
	}
}

func TestFixedNameStrategy_IgnoresInput(t *testing.T) {
	f := fixedNameStrategy{name: "fixed"}
	require.Equal(t, "fixed", f.SchemaName("a", []byte("x"), false))
	require.Equal(t, "fixed", f.SchemaName("a", []byte("x"), true))
}

func badTypedConfig(format common.DataFormat) *common.Configuration {
	return common.NewConfiguration(map[string]any{
		common.DataFormatTypeKey:   format,
		common.AvroRecordTypeKey:   42,
		common.GSRConfigPathKey:    "not a map",
		common.AvroReaderSchemaKey: 7,
	})
}

// serializerCtors builds a serializer through each constructor. The
// production constructor ignores the encoder and gets an injected Glue
// client, which must not let a bad configuration through.
var serializerCtors = map[string]func(*common.Configuration, *gsrcore.GsrEncoder) (*Serializer, error){
	"NewSerializer": func(cfg *common.Configuration, _ *gsrcore.GsrEncoder) (*Serializer, error) {
		return NewSerializer(cfg, gsrcore.WithGlueClient(&gluefake.Scripted{}))
	},
	"NewSerializerWithEncoder": NewSerializerWithEncoder,
	"NewSerializerWithEncoderAndStrategy": func(cfg *common.Configuration, enc *gsrcore.GsrEncoder) (*Serializer, error) {
		return NewSerializerWithEncoderAndStrategy(cfg, enc, nil)
	},
}

var badConfigTexts = []string{"invalid configuration"}

// TestSerializerConstructors_Reject checks each constructor against nil and
// bad arguments. The configuration is checked first, so a bad configuration
// with a nil encoder reports the configuration. The production constructor
// checks before it builds any AWS client.
func TestSerializerConstructors_Reject(t *testing.T) {
	require.Error(t, badTypedConfig(common.DataFormatAvro).Validate(), "the fixture must be invalid")
	configs := map[string]func() *common.Configuration{
		"nil":       func() *common.Configuration { return nil },
		"bad-types": func() *common.Configuration { return badTypedConfig(common.DataFormatAvro) },
		"avro":      avroConfig,
		"no-format": func() *common.Configuration { return common.NewConfiguration(nil) },
	}
	rows := []struct {
		ctor, config string
		nilEncoder   bool
		texts        []string
		is           error
	}{
		{ctor: "NewSerializer", config: "nil", texts: []string{"configuration cannot be nil"}},
		{ctor: "NewSerializerWithEncoder", config: "nil", texts: []string{"configuration cannot be nil"}},
		{ctor: "NewSerializerWithEncoderAndStrategy", config: "nil", texts: []string{"configuration cannot be nil"}},
		{ctor: "NewSerializer", config: "bad-types", texts: badConfigTexts},
		{ctor: "NewSerializerWithEncoder", config: "bad-types", texts: badConfigTexts},
		{ctor: "NewSerializerWithEncoderAndStrategy", config: "bad-types", texts: badConfigTexts},
		{ctor: "NewSerializerWithEncoder", config: "bad-types", nilEncoder: true, texts: badConfigTexts},
		{ctor: "NewSerializerWithEncoder", config: "avro", nilEncoder: true, texts: []string{"encoder cannot be nil"}},
		{ctor: "NewSerializerWithEncoderAndStrategy", config: "avro", nilEncoder: true, texts: []string{"encoder cannot be nil"}},
		{ctor: "NewSerializerWithEncoder", config: "no-format", is: ErrUnsupportedDataFormat},
		{ctor: "NewSerializerWithEncoderAndStrategy", config: "no-format", is: ErrUnsupportedDataFormat},
	}
	for _, row := range rows {
		third := "encoder=fake"
		switch {
		case row.ctor == "NewSerializer":
			third = "option=glue-client"
		case row.nilEncoder:
			third = "encoder=nil"
		}
		t.Run(row.ctor+"/config="+row.config+"/"+third, func(t *testing.T) {
			var enc *gsrcore.GsrEncoder
			if !row.nilEncoder {
				enc = newCoreEncoder(t, &gluefake.Scripted{})
			}
			s, err := serializerCtors[row.ctor](configs[row.config](), enc)
			require.Error(t, err)
			assert.Nil(t, s)
			for _, text := range row.texts {
				assert.ErrorContains(t, err, text)
			}
			if row.config == "bad-types" {
				assert.ErrorContains(t, err, common.AvroRecordTypeKey)
				assert.ErrorContains(t, err, common.GSRConfigPathKey)
				assert.ErrorContains(t, err, common.AvroReaderSchemaKey)
				assert.NotContains(t, err.Error(), "encoder cannot be nil", "the configuration is checked first")
			}
			if row.is != nil {
				assert.ErrorIs(t, err, row.is)
			}
		})
	}
}

func TestSerializer_GetConfigurationAndEncoderSeam(t *testing.T) {
	fake := &fakeGlueClient{}
	cfg := avroConfig()
	enc := newCoreEncoder(t, fake)
	s, err := NewSerializerWithEncoder(cfg, enc)
	require.NoError(t, err)
	require.Equal(t, cfg, s.GetConfiguration())
	require.Same(t, enc, s.CoreEncoderForTest())
}

// customProtoFiles is a registry that holds one file of the caller's own, which
// is not in the supported import set.
func customProtoFiles(t *testing.T) *protoregistry.Files {
	t.Helper()
	custom, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:    proto.String("acme/custom.proto"),
		Package: proto.String("acme"),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Custom"),
		}},
	}, nil)
	require.NoError(t, err)
	files := new(protoregistry.Files)
	require.NoError(t, files.RegisterFile(custom))
	return files
}

// TestSerialize_ProtobufImports serializes a message whose file imports one
// other file. A well-known file is in the supported set. A file of the
// caller's own is not, and Java registers the root file alone and keeps the
// import by name, as Go does. Each row has its own serializer and fake.
func TestSerialize_ProtobufImports(t *testing.T) {
	rows := []struct {
		name       string
		files      func(t *testing.T) *protoregistry.Files
		importPath string
		typeName   string
		wantImport string
		wantText   string
	}{
		{
			name:       "import=well-known",
			files:      func(*testing.T) *protoregistry.Files { return protoregistry.GlobalFiles },
			importPath: "google/protobuf/timestamp.proto",
			typeName:   ".google.protobuf.Timestamp",
			wantImport: `import "google/protobuf/timestamp.proto";`,
			wantText: "syntax = \"proto3\";\n\npackage events;\n\nimport \"google/protobuf/timestamp.proto\";\n\n" +
				"message Event {\n  .google.protobuf.Timestamp at = 1;\n}\n",
		},
		{
			name:       "import=outside-supported-set",
			files:      customProtoFiles,
			importPath: "acme/custom.proto",
			typeName:   ".acme.Custom",
			wantImport: `import "acme/custom.proto";`,
			wantText: "syntax = \"proto3\";\n\npackage events;\n\nimport \"acme/custom.proto\";\n\n" +
				"message Event {\n  .acme.Custom at = 1;\n}\n",
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			var definitions []string
			serve := gluefake.ServesVersion(knownAvroVersionID)
			fake := &gluefake.Scripted{OnGetSchemaByDefinition: func(in *glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error) {
				definitions = append(definitions, aws.ToString(in.SchemaDefinition))
				return serve(in)
			}}
			s, err := NewSerializerWithEncoder(configFor(common.DataFormatProtobuf, nil), newCoreEncoder(t, fake))
			require.NoError(t, err)
			msg := importingMessage(t, row.files(t), row.importPath, row.typeName)

			definition, err := s.formatSerializer.GetSchemaDefinition(msg)
			require.NoError(t, err)
			assert.Contains(t, definition, row.wantImport)

			out, err := s.Serialize("topic", msg)
			require.NoError(t, err)
			require.NotEmpty(t, out)
			frame := wire.Parse(t, out)
			assert.Equal(t, wire.Version, frame.Version)
			assert.Equal(t, wire.CompressionNone, frame.Compression)
			assert.Equal(t, []byte{0x00}, frame.Body, "an empty message behind the index of Event")
			require.Equal(t, []string{row.wantText}, definitions)
		})
	}
}
