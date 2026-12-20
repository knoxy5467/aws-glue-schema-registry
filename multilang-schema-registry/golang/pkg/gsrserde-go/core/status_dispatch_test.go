package gsrserde

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// After CreateSchema succeeds, the lookup key is filled, so a second encode
// makes no Glue call.
func TestRegister_FillsLookupKey(t *testing.T) {
	enc, mockClient := newEncoderWithMock(t, true)
	const registeredID = "00000000-0000-0000-0000-0000000000d1"
	mockClient.On("GetSchemaByDefinition", mock.Anything, mock.Anything).
		Return((*glue.GetSchemaByDefinitionOutput)(nil), notFoundWith("Schema version is not found.")).Once()
	mockClient.On("RegisterSchemaVersion", mock.Anything, mock.Anything).
		Return(&glue.RegisterSchemaVersionOutput{
			SchemaVersionId: aws.String(registeredID),
			Status:          types.SchemaVersionStatusAvailable,
		}, nil).Once()

	first, err := enc.getSchemaVersionIdByDefinition("def", "schema", "JSON", "")
	require.NoError(t, err)
	callsAfterFirst := len(mockClient.Calls)

	second, err := enc.getSchemaVersionIdByDefinition("def", "schema", "JSON", "")
	require.NoError(t, err)

	require.Equal(t, registeredID, first)
	require.Equal(t, registeredID, second)
	require.Len(t, mockClient.Calls, callsAfterFirst, "second encode must not call Glue")
	_, _, found := cacheLookup(enc.schemaCache, encoderCacheKey("schema", "JSON", "def"))
	require.True(t, found)
}

// The AlreadyExists recovery fills the lookup key too, and leaves no other
// entry behind.
func TestAlreadyExists_FillsLookupKey(t *testing.T) {
	enc, mockClient := newEncoderWithMock(t, true)
	const recoveredID = "00000000-0000-0000-0000-0000000000d2"
	mockClient.On("GetSchemaByDefinition", mock.Anything, mock.Anything).
		Return((*glue.GetSchemaByDefinitionOutput)(nil), newEntityNotFoundError()).Once()
	mockClient.On("CreateSchema", mock.Anything, mock.Anything).
		Return((*glue.CreateSchemaOutput)(nil), &types.AlreadyExistsException{Message: aws.String("race")}).Once()
	mockClient.On("RegisterSchemaVersion", mock.Anything, mock.Anything).
		Return(&glue.RegisterSchemaVersionOutput{
			SchemaVersionId: aws.String(recoveredID),
			Status:          types.SchemaVersionStatusAvailable,
		}, nil).Once()

	first, err := enc.getSchemaVersionIdByDefinition("def", "schema", "JSON", "")
	require.NoError(t, err)
	callsAfterFirst := len(mockClient.Calls)

	second, err := enc.getSchemaVersionIdByDefinition("def", "schema", "JSON", "")
	require.NoError(t, err)

	require.Equal(t, recoveredID, first)
	require.Equal(t, recoveredID, second)
	require.Len(t, mockClient.Calls, callsAfterFirst, "second encode must not call Glue")
	keys := enc.schemaCache.(keyScanner).keysWithPrefix("", false)
	require.Equal(t, []string{encoderCacheKey("schema", "JSON", "def")}, keys)
}

// The evolution poll has no overall deadline. A fake clock cannot drive
// context deadlines, so the test inspects the context the poll receives.
func TestRegister_PollContextHasNoDeadline(t *testing.T) {
	enc, mockClient := newPollEncoder(t)
	mockClient.On("GetSchemaByDefinition", mock.Anything, mock.Anything).
		Return((*glue.GetSchemaByDefinitionOutput)(nil), notFoundWith("Schema version is not found."))

	const vid = "00000000-0000-0000-0000-0000000000e1"
	mockClient.On("RegisterSchemaVersion", mock.Anything, mock.Anything).
		Return(&glue.RegisterSchemaVersionOutput{
			SchemaVersionId: aws.String(vid),
			Status:          types.SchemaVersionStatusPending,
		}, nil)

	var pollCtx context.Context
	mockClient.On("GetSchemaVersion", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { pollCtx = args.Get(0).(context.Context) }).
		Return(&glue.GetSchemaVersionOutput{
			SchemaVersionId: aws.String(vid),
			Status:          types.SchemaVersionStatusAvailable,
		}, nil)

	_, err := enc.getSchemaVersionIdByDefinition("def", "schema", "JSON", "")
	require.NoError(t, err)

	require.NotNil(t, pollCtx, "the poll must have called GetSchemaVersion")
	_, hasDeadline := pollCtx.Deadline()
	require.False(t, hasDeadline, "the poll context must not carry a deadline")
}
