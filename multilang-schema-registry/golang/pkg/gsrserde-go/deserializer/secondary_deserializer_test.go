package deserializer

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// recordingSecondary records what it receives and returns a fixed answer.
type recordingSecondary struct {
	topics []string
	data   [][]byte
	result interface{}
	err    error
}

func (r *recordingSecondary) Deserialize(topic string, data []byte) (interface{}, error) {
	r.topics = append(r.topics, topic)
	r.data = append(r.data, data)
	return r.result, r.err
}

func secondaryConfig(secondary common.SecondaryDeserializer) *common.Configuration {
	return common.NewConfiguration(map[string]any{
		common.DataFormatTypeKey:        common.DataFormatJSON,
		common.SecondaryDeserializerKey: secondary,
	})
}

func TestDeserialize_NonGSRBytesGoToSecondaryDeserializer(t *testing.T) {
	fake := &fakeGlueClient{}
	secondary := &recordingSecondary{result: "from secondary"}
	d, err := NewDeserializerWithDecoder(secondaryConfig(secondary), newCoreDecoder(t, fake, nil))
	require.NoError(t, err)

	// The second frame has the Confluent magic byte 0.
	for _, data := range [][]byte{
		[]byte("not GSR"),
		{0x00, 0x00, 0x00, 0x00, 0x01, 'x'},
		{0x04},
	} {
		got, err := d.Deserialize("orders", data)
		require.NoError(t, err)
		assert.Equal(t, "from secondary", got)
	}

	assert.Equal(t, []string{"orders", "orders", "orders"}, secondary.topics)
	assert.Equal(t, []byte("not GSR"), secondary.data[0])
	fake.AssertNotCalled(t, "GetSchemaVersion", mock.Anything, mock.Anything)
}

func TestDeserialize_SecondaryDeserializerErrorIsReturned(t *testing.T) {
	boom := errors.New("secondary failed")
	d, err := NewDeserializerWithDecoder(secondaryConfig(&recordingSecondary{err: boom}), newCoreDecoder(t, &fakeGlueClient{}, nil))
	require.NoError(t, err)

	got, err := d.Deserialize("orders", []byte("not GSR"))
	assert.Nil(t, got)
	assert.ErrorIs(t, err, boom)
	assert.ErrorIs(t, err, gsrcore.ErrGSR)
}

func TestDeserialize_GSRBytesSkipSecondaryDeserializer(t *testing.T) {
	fake := &fakeGlueClient{}
	secondary := &recordingSecondary{result: "from secondary"}
	dec := newCoreDecoder(t, fake, map[string]*gsrcore.Schema{
		knownJSONVersionID: {
			SchemaName:       "orders",
			SchemaDefinition: jsonSchemaDefinition,
			DataFormat:       "JSON",
			SchemaVersionID:  knownJSONVersionID,
		},
	})
	d, err := NewDeserializerWithDecoder(secondaryConfig(secondary), dec)
	require.NoError(t, err)

	payload := `{"name":"bob"}`
	got, err := d.Deserialize("orders", framePayload(t, knownJSONVersionID, []byte(payload)))
	require.NoError(t, err)
	assert.Equal(t, payload, got)
	assert.Empty(t, secondary.topics, "a GSR frame never reaches the secondary deserializer")

	// A frame that starts with the version byte but has a short header is a GSR
	// error, not secondary input.
	_, err = d.Deserialize("orders", []byte{gsrcore.WireFormatVersionByte, 0x00})
	assert.ErrorIs(t, err, gsrcore.ErrIncompatibleData)
	assert.Empty(t, secondary.topics)
}

func TestDeserialize_EmptyDataWithSecondaryStaysIncompatible(t *testing.T) {
	secondary := &recordingSecondary{}
	d, err := NewDeserializerWithDecoder(secondaryConfig(secondary), newCoreDecoder(t, &fakeGlueClient{}, nil))
	require.NoError(t, err)

	_, err = d.Deserialize("orders", []byte{})
	assert.ErrorIs(t, err, gsrcore.ErrIncompatibleData)
	assert.Empty(t, secondary.topics)
}
