// Unit coverage for the GSR wire format.

package gsrserde

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// TestGsrDecoder_ValidHeader_UnknownUUID_SurfacesTypedError asserts that
// a well-formed 18-byte prefix whose UUID names no registered schema falls
// through to GetSchemaVersion, which returns EntityNotFoundException. The
// decoder propagates that as a typed error chain.
func TestGsrDecoder_ValidHeader_UnknownUUID_SurfacesTypedError(t *testing.T) {
	mockClient := &MockGlueClient{}
	cache, err := NewCache(DefaultCacheTTLMillis)
	require.NoError(t, err)
	d := &GsrDecoder{client: mockClient, schemaCache: cache}

	msg := "Schema version is not found."
	notFound := &types.EntityNotFoundException{Message: &msg}
	mockClient.On("GetSchemaVersion", mock.Anything, mock.Anything).
		Return((*glue.GetSchemaVersionOutput)(nil), notFound)

	// Build a syntactically-valid 18-byte prefix + empty payload.
	encoded, err := EncodeWireFormat(testUUIDString, CompressionByteNone, nil)
	require.NoError(t, err)
	require.Equal(t, WireFormatHeaderSize, len(encoded))

	_, err = d.Decode(encoded)
	require.Error(t, err, "unknown UUID must surface as an error")

	// The typed SDK error must remain in the chain so callers can
	// inspect API details (e.g., to distinguish "not registered yet"
	// from auth failures).
	var ent *types.EntityNotFoundException
	assert.True(t, errors.As(err, &ent),
		"*types.EntityNotFoundException must be reachable via errors.As")

	mockClient.AssertCalled(t, "GetSchemaVersion", mock.Anything, mock.Anything)
}
