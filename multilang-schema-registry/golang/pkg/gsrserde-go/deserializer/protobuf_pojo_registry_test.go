package deserializer

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

// One deserializer reads two generated message types from one schema. The
// message index in each frame selects the wire name, and the resolver maps
// that name to the Go type.
func TestDeserialize_ProtobufPOJOTwoMessageTypesOneDeserializer(t *testing.T) {
	const versionID = "cccccccc-cccc-cccc-cccc-cccccccccccc"
	definition := "syntax = \"proto3\";\npackage google.protobuf;\n" +
		"message BoolValue { bool value = 1; }\n" +
		"message StringValue { string value = 1; }\n"
	fake := &fakeGlueClient{}
	fake.On("GetSchemaVersion", mock.Anything, mock.MatchedBy(func(in *glue.GetSchemaVersionInput) bool {
		return *in.SchemaVersionId == versionID
	})).Return(&glue.GetSchemaVersionOutput{SchemaDefinition: &definition, DataFormat: types.DataFormatProtobuf}, nil)

	cfg := common.NewConfiguration(map[string]any{
		common.DataFormatTypeKey:      common.DataFormatProtobuf,
		common.ProtobufMessageTypeKey: common.ProtobufMessageTypePOJO,
	})
	d, err := NewDeserializerWithDecoder(cfg, newCoreDecoder(t, fake, nil))
	require.NoError(t, err)

	// The message names sort as BoolValue then StringValue, so the indexes are 0 and 1.
	boolBody, err := proto.Marshal(wrapperspb.Bool(true))
	require.NoError(t, err)
	stringBody, err := proto.Marshal(wrapperspb.String("ada"))
	require.NoError(t, err)

	got, err := d.Deserialize("topic", framePayload(t, versionID, append([]byte{0x00}, boolBody...)))
	require.NoError(t, err)
	flag, ok := got.(*wrapperspb.BoolValue)
	require.True(t, ok, "got %T", got)
	assert.True(t, flag.GetValue())

	got, err = d.Deserialize("topic", framePayload(t, versionID, append([]byte{0x01}, stringBody...)))
	require.NoError(t, err)
	text, ok := got.(*wrapperspb.StringValue)
	require.True(t, ok, "got %T", got)
	assert.Equal(t, "ada", text.GetValue())
}
