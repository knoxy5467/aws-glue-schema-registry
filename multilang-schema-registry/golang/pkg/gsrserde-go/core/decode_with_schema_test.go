package gsrserde

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

const decodeTestProtoSchema = `syntax = "proto3";
package demo;
message Zeta { string name = 1; }
message Alpha {
  message Inner { int32 n = 1; }
  string id = 1;
}
`

// newDecodeTestDecoder returns a decoder whose Glue client serves one schema.
func newDecodeTestDecoder(t *testing.T, definition string, format types.DataFormat) (*GsrDecoder, *MockGlueClient) {
	t.Helper()
	client := &MockGlueClient{}
	cache, err := NewCache(300000)
	require.NoError(t, err)
	client.On("GetSchemaVersion", mock.Anything, mock.Anything).Return(
		&glue.GetSchemaVersionOutput{
			SchemaDefinition: &definition,
			DataFormat:       format,
		}, nil)
	return &GsrDecoder{client: client, registryName: "test-registry", schemaCache: cache}, client
}
