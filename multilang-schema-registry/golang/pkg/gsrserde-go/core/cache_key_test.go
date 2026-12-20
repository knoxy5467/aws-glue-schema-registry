package gsrserde

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// definitionIs matches a GetSchemaByDefinition call for one schema definition.
func definitionIs(def string) interface{} {
	return mock.MatchedBy(func(in *glue.GetSchemaByDefinitionInput) bool {
		return in != nil && in.SchemaDefinition != nil && *in.SchemaDefinition == def
	})
}

func availableByDefinition(versionID string) *glue.GetSchemaByDefinitionOutput {
	return &glue.GetSchemaByDefinitionOutput{
		SchemaVersionId: aws.String(versionID),
		Status:          types.SchemaVersionStatusAvailable,
	}
}

// Two definitions under one name and format must resolve to their own version
// ids. Java keys its cache on the whole Schema value, not on name and format.
func TestEncoderCache_KeyIncludesDefinition(t *testing.T) {
	const (
		idA = "00000000-0000-0000-0000-00000000000a"
		idB = "00000000-0000-0000-0000-00000000000b"
	)
	enc, mockClient := newEncoderWithMock(t, false)
	mockClient.On("GetSchemaByDefinition", mock.Anything, definitionIs("def-a")).
		Return(availableByDefinition(idA), nil)
	mockClient.On("GetSchemaByDefinition", mock.Anything, definitionIs("def-b")).
		Return(availableByDefinition(idB), nil)

	gotA, err := enc.getSchemaVersionIdByDefinition("def-a", "shared-name", "AVRO", "")
	require.NoError(t, err)
	gotB, err := enc.getSchemaVersionIdByDefinition("def-b", "shared-name", "AVRO", "")
	require.NoError(t, err)

	require.Equal(t, idA, gotA)
	require.Equal(t, idB, gotB)
	mockClient.AssertNumberOfCalls(t, "GetSchemaByDefinition", 2)

	// Both definitions are now cached, so a repeat makes no further call.
	gotA, err = enc.getSchemaVersionIdByDefinition("def-a", "shared-name", "AVRO", "")
	require.NoError(t, err)
	require.Equal(t, idA, gotA)
	mockClient.AssertNumberOfCalls(t, "GetSchemaByDefinition", 2)
}

// Concurrent first encodes of different definitions must not be collapsed
// into one Glue call, or one caller would receive the other's version id.
func TestSingleflight_DistinctDefinitionsDoNotShare(t *testing.T) {
	const (
		idA = "00000000-0000-0000-0000-0000000000a1"
		idB = "00000000-0000-0000-0000-0000000000b1"
	)
	enc, mockClient := newEncoderWithMock(t, false)

	// Each call waits until both are in flight.
	var inFlight atomic.Int32
	bothStarted := make(chan struct{})
	var once sync.Once
	rendezvous := func(_ mock.Arguments) {
		if inFlight.Add(1) == 2 {
			once.Do(func() { close(bothStarted) })
		}
		select {
		case <-bothStarted:
		case <-time.After(5 * time.Second):
		}
	}
	mockClient.On("GetSchemaByDefinition", mock.Anything, definitionIs("def-a")).
		Return(availableByDefinition(idA), nil).Run(rendezvous)
	mockClient.On("GetSchemaByDefinition", mock.Anything, definitionIs("def-b")).
		Return(availableByDefinition(idB), nil).Run(rendezvous)

	var wg sync.WaitGroup
	results := make([]string, 2)
	errs := make([]error, 2)
	for i, def := range []string{"def-a", "def-b"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = enc.getSchemaVersionIdByDefinition(def, "shared-name", "AVRO", "")
		}()
	}
	wg.Wait()

	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	require.Equal(t, idA, results[0])
	require.Equal(t, idB, results[1])
	mockClient.AssertNumberOfCalls(t, "GetSchemaByDefinition", 2)
}
