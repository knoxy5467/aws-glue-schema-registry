package gsrserde

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// errorSentinels lists every sentinel that errors.go exports below ErrGSR.
// text is a literal part of the message, so that a swapped message fails.
var errorSentinels = []struct {
	name     string
	sentinel error
	text     string
}{
	{"ErrIncompatibleData", ErrIncompatibleData, "payload is not in GSR wire format"},
	{"ErrMessageTypeNotFound", ErrMessageTypeNotFound, "protobuf message type not found in schema"},
	{"ErrSchemaAutoRegistrationDisabled", ErrSchemaAutoRegistrationDisabled, "schema auto-registration is disabled"},
	{"ErrInvalidProtobufPayload", ErrInvalidProtobufPayload, "value is not a valid protobuf message"},
	{"ErrInvalidCompressionType", ErrInvalidCompressionType, "invalid compression type"},
	{"ErrInvalidCompatibility", ErrInvalidCompatibility, "invalid compatibility"},
	{"ErrInvalidCacheTTL", ErrInvalidCacheTTL, "invalid timeToLiveMillis"},
	{"ErrInvalidMaxDecompressedBytes", ErrInvalidMaxDecompressedBytes, "invalid maxDecompressedBytes"},
	{"ErrInvalidCacheSize", ErrInvalidCacheSize, "invalid cacheSize"},
	{"ErrInvalidJSONSchemaDraft", ErrInvalidJSONSchemaDraft, "invalid jsonSchemaDefaultDraft"},
	{"ErrInvalidAvroRecordType", ErrInvalidAvroRecordType, "invalid avroRecordType"},
	{"ErrInvalidProtobufMessageType", ErrInvalidProtobufMessageType, "invalid protobufMessageType"},
	{"ErrMissingRegion", ErrMissingRegion, "region is not defined"},
	{"ErrInvalidEndpoint", ErrInvalidEndpoint, "invalid endpoint"},
	{"ErrInvalidProxyURL", ErrInvalidProxyURL, "invalid proxyUrl"},
	{"ErrInvalidAvroReaderSchema", ErrInvalidAvroReaderSchema, "invalid avroReaderSchema"},
	{"ErrMalformedJSON", ErrMalformedJSON, "malformed JSON"},
	{"ErrMalformedAvro", ErrMalformedAvro, "malformed Avro"},
	{"ErrMalformedProtobuf", ErrMalformedProtobuf, "malformed Protobuf"},
	{"ErrClosed", ErrClosed, "closed"},
}

// Each sentinel reaches ErrGSR, keeps its own identity through fmt.Errorf with
// %w, and matches no other sentinel. Java parity: every Java exception here
// extends AWSSchemaRegistryException, so a catch of that class catches them.
func TestErrors_SentinelContracts(t *testing.T) {
	for _, tc := range errorSentinels {
		t.Run("sentinel="+tc.name+"/property=chains-to-ErrGSR", func(t *testing.T) {
			assert.ErrorIs(t, tc.sentinel, ErrGSR)
			assert.Contains(t, tc.sentinel.Error(), tc.text)
		})
		t.Run("sentinel="+tc.name+"/property=survives-wrapping", func(t *testing.T) {
			wrapped := fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", tc.sentinel))
			assert.ErrorIs(t, wrapped, tc.sentinel)
			assert.ErrorIs(t, wrapped, ErrGSR)
		})
		t.Run("sentinel="+tc.name+"/property=distinct", func(t *testing.T) {
			for _, other := range errorSentinels {
				if other.name != tc.name {
					assert.NotErrorIs(t, tc.sentinel, other.sentinel, "%s must not match %s", tc.name, other.name)
				}
			}
		})
	}
}

// The two wrapper types share one contract. The message carries the prefix,
// the wrapped cause stays reachable, and errors.Is matches ErrGSR.
func TestErrors_WrapperTypes(t *testing.T) {
	cause := errors.New("upstream failure")
	for _, tc := range []struct {
		name    string
		prefix  string
		newErr  func(string) error
		wrap    func(string, error) error
		target  func() any
		message func(any) string
	}{
		{
			"SerializationError", "serialization error", NewSerializationError, WrapSerializationError,
			func() any { return new(*SerializationError) },
			func(target any) string { return (*target.(**SerializationError)).Message },
		},
		{
			"DeserializationError", "deserialization error", NewDeserializationError, WrapDeserializationError,
			func() any { return new(*DeserializationError) },
			func(target any) string { return (*target.(**DeserializationError)).Message },
		},
	} {
		t.Run("type="+tc.name+"/form=New", func(t *testing.T) {
			err := tc.newErr("test message")
			assert.Equal(t, tc.prefix+": test message", err.Error())
			assert.ErrorIs(t, err, ErrGSR)
		})
		t.Run("type="+tc.name+"/form=Wrap", func(t *testing.T) {
			err := tc.wrap("encode failed", cause)
			assert.Contains(t, err.Error(), "encode failed")
			assert.Contains(t, err.Error(), "upstream failure")
			assert.ErrorIs(t, err, cause, "Wrap must chain Unwrap to the cause")
			assert.ErrorIs(t, err, ErrGSR)
		})
		t.Run("type="+tc.name+"/form=As", func(t *testing.T) {
			target := tc.target()
			require.ErrorAs(t, fmt.Errorf("outer: %w", tc.newErr("boom")), target)
			assert.Equal(t, "boom", tc.message(target))
		})
	}
}
