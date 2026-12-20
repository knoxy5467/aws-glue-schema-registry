package deserializer

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// protobufDeserializerFor returns a dynamic protobuf deserializer whose Glue
// client returns definition for versionID.
func protobufDeserializerFor(t *testing.T, versionID, definition string) *Deserializer {
	t.Helper()
	fake := &fakeGlueClient{}
	fake.On("GetSchemaVersion", mock.Anything, mock.MatchedBy(func(in *glue.GetSchemaVersionInput) bool {
		return *in.SchemaVersionId == versionID
	})).Return(&glue.GetSchemaVersionOutput{SchemaDefinition: &definition, DataFormat: types.DataFormatProtobuf}, nil)
	cfg := common.NewConfiguration(map[string]any{common.DataFormatTypeKey: common.DataFormatProtobuf})
	d, err := NewDeserializerWithDecoder(cfg, newCoreDecoder(t, fake, nil))
	require.NoError(t, err)
	return d
}

func TestDeserialize_ProtobufSchemaUsingWireExtensionsOptions(t *testing.T) {
	const versionID = "dddddddd-dddd-dddd-dddd-dddddddddddd"
	d := protobufDeserializerFor(t, versionID, `syntax = "proto3";
package uses;
import "wire/extensions.proto";
message Holder {
  string name = 1 [(wire.since) = "1.0"];
}
`)

	got, err := d.Deserialize("topic", framePayload(t, versionID, []byte{0x00, 0x0a, 0x03, 'a', 'd', 'a'}))
	require.NoError(t, err)
	msg, ok := got.(*dynamicpb.Message)
	require.True(t, ok, "got %T", got)
	assert.Equal(t, "ada", msg.Get(msg.Descriptor().Fields().ByName("name")).String())
}

// Java writes records for a message whose file imports a file of the caller's
// own, and Go now writes the same ones. Neither client can decode them.
//
// This test is a documented exception to the rule that a new test fails
// without its change. Decoding failed this way before the serializer change,
// and it must keep failing. The test guards that unchanged behavior against
// the java-schema.txt fixture, across a cached second call.
func TestDeserialize_JavaRecordWhoseSchemaImportsAUserFileFails(t *testing.T) {
	dir := filepath.Join("..", "serializer", "testdata", "userimport", "minimal")
	definition, err := os.ReadFile(filepath.Join(dir, "java-schema.txt"))
	require.NoError(t, err)
	record, err := os.ReadFile(filepath.Join(dir, "java-record.bin"))
	require.NoError(t, err)
	d := protobufDeserializerFor(t, "01020304-0506-0708-090a-0b0c0d0e0f10", string(definition))

	for i := 0; i < 2; i++ {
		_, err = d.Deserialize("topic", record)
		require.Error(t, err)
		assert.ErrorIs(t, err, gsrcore.ErrGSR)
		assert.Contains(t, err.Error(), "acme/custom.proto: file does not exist")
	}
}
