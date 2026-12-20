package gsrserde

import (
	"errors"
	"fmt"
)

// The sentinels map Java's AWSSchemaRegistryException to ErrGSR and
// GlueSchemaRegistryIncompatibleDataException to ErrIncompatibleData. Each wraps ErrGSR.

// ErrGSR is the umbrella sentinel for any GSR-originated failure.
// Anchored to Java AWSSchemaRegistryException.
var ErrGSR = errors.New("AWS Glue Schema Registry error")

// ErrIncompatibleData marks a missing or malformed 18-byte prefix, as Java's
// GlueSchemaRegistryIncompatibleDataException does.
var ErrIncompatibleData = fmt.Errorf("%w: payload is not in GSR wire format", ErrGSR)

// ErrMessageTypeNotFound means the protobuf message type is not in the schema,
// where Java's MessageIndexFinder throws.
var ErrMessageTypeNotFound = fmt.Errorf("%w: protobuf message type not found in schema", ErrGSR)

// ErrSchemaAutoRegistrationDisabled means the schema is unknown and
// auto-registration is off, as Java's AUTO_REGISTRATION_IS_DISABLED_MSG says.
var ErrSchemaAutoRegistrationDisabled = fmt.Errorf("%w: schema auto-registration is disabled", ErrGSR)

// ErrInvalidProtobufPayload means a value is not a protobuf message, where
// Java's ProtobufSerializer.validate throws.
var ErrInvalidProtobufPayload = fmt.Errorf("%w: value is not a valid protobuf message", ErrGSR)

// The sentinels below fail LoadConfigFromMap on a bad value, where the
// GlueSchemaRegistryConfiguration constructor in Java throws.

// ErrInvalidCompressionType wraps rejections of the `compression` config key. Accepted set: {"NONE", "ZLIB"}.
var ErrInvalidCompressionType = fmt.Errorf("%w: invalid compression type", ErrGSR)

// ErrInvalidCompatibility rejects a compatibility value that is not a name of
// Java's Compatibility enum, such as BACKWARD or FULL_ALL. Case matters.
var ErrInvalidCompatibility = fmt.Errorf("%w: invalid compatibility", ErrGSR)

// ErrInvalidCacheTTL wraps rejections of the `timeToLiveMillis` config key
// when the value is non-empty but cannot be parsed as an int64.
var ErrInvalidCacheTTL = fmt.Errorf("%w: invalid timeToLiveMillis", ErrGSR)

// ErrInvalidMaxDecompressedBytes wraps rejections of the `maxDecompressedBytes`
// config key. The value must be a positive integer.
var ErrInvalidMaxDecompressedBytes = fmt.Errorf("%w: invalid maxDecompressedBytes", ErrGSR)

// ErrInvalidCacheSize wraps rejections of the `cacheSize` config key when the
// value is non-empty but cannot be parsed as an int.
var ErrInvalidCacheSize = fmt.Errorf("%w: invalid cacheSize", ErrGSR)

// ErrInvalidJSONSchemaDraft wraps rejections of the `jsonSchemaDefaultDraft`
// config key. Accepted values: "4", "6", "7", "2019-09" and "2020-12".
var ErrInvalidJSONSchemaDraft = fmt.Errorf("%w: invalid jsonSchemaDefaultDraft", ErrGSR)

// ErrInvalidAvroRecordType wraps a present avroRecordType other than
// "GENERIC_RECORD" or "SPECIFIC_RECORD", as Java's valueOf rejects it.
var ErrInvalidAvroRecordType = fmt.Errorf("%w: invalid avroRecordType", ErrGSR)

// ErrInvalidProtobufMessageType wraps a present protobufMessageType other than
// "POJO" or "DYNAMIC_MESSAGE", as Java's valueOf rejects it.
var ErrInvalidProtobufMessageType = fmt.Errorf("%w: invalid protobufMessageType", ErrGSR)

// ErrMissingRegion wraps a configuration that yields no region. Wraps ErrGSR.
var ErrMissingRegion = fmt.Errorf("%w: region is not defined", ErrGSR)

// ErrInvalidEndpoint wraps rejections of the `endpoint` config key.
var ErrInvalidEndpoint = fmt.Errorf("%w: invalid endpoint", ErrGSR)

// ErrInvalidProxyURL wraps rejections of the `proxyUrl` config key.
var ErrInvalidProxyURL = fmt.Errorf("%w: invalid proxyUrl", ErrGSR)

// ErrInvalidAvroReaderSchema rejects an avroReaderSchema value that does not
// parse, when the configuration loads.
var ErrInvalidAvroReaderSchema = fmt.Errorf("%w: invalid avroReaderSchema", ErrGSR)

// ErrMalformedJSON marks a JSON payload that does not parse or is not UTF-8.
// A schema validation failure is a *JsonValidationError without it.
var ErrMalformedJSON = fmt.Errorf("%w: malformed JSON", ErrGSR)

// ErrMalformedAvro marks an Avro payload that does not decode against the
// writer schema.
var ErrMalformedAvro = fmt.Errorf("%w: malformed Avro", ErrGSR)

// ErrMalformedProtobuf marks bytes that do not unmarshal against the descriptor.
// ErrInvalidProtobufPayload marks a value that is no protobuf at all.
var ErrMalformedProtobuf = fmt.Errorf("%w: malformed Protobuf", ErrGSR)

// SerializationError wraps a failure that originated inside Encode. It carries
// the original error so errors.Unwrap, errors.Is, and errors.As all chain
// through to the underlying cause (sentinel, SDK error, parser error, …).
type SerializationError struct {
	Message string
	Cause   error
}

func (e *SerializationError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("serialization error: %s: %s", e.Message, e.Cause)
	}
	return fmt.Sprintf("serialization error: %s", e.Message)
}

func (e *SerializationError) Unwrap() error { return e.Cause }

// Is supports errors.Is(serErr, ErrGSR) — every SerializationError is by
// definition a Glue Schema Registry error.
func (e *SerializationError) Is(target error) bool {
	return target == ErrGSR
}

// NewSerializationError builds a SerializationError with no underlying cause.
func NewSerializationError(message string) error {
	return &SerializationError{Message: message}
}

// WrapSerializationError builds a SerializationError that wraps cause.
func WrapSerializationError(message string, cause error) error {
	return &SerializationError{Message: message, Cause: cause}
}

// DeserializationError mirrors SerializationError for the decode path.
type DeserializationError struct {
	Message string
	Cause   error
}

func (e *DeserializationError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("deserialization error: %s: %s", e.Message, e.Cause)
	}
	return fmt.Sprintf("deserialization error: %s", e.Message)
}

func (e *DeserializationError) Unwrap() error { return e.Cause }

func (e *DeserializationError) Is(target error) bool {
	return target == ErrGSR
}

// NewDeserializationError builds a DeserializationError with no cause.
func NewDeserializationError(message string) error {
	return &DeserializationError{Message: message}
}

// WrapDeserializationError builds a DeserializationError that wraps cause.
func WrapDeserializationError(message string, cause error) error {
	return &DeserializationError{Message: message, Cause: cause}
}

// serializationFailure wraps err as a SerializationError unless it already
// satisfies errors.Is(err, ErrGSR). The cause stays reachable with errors.As.
func serializationFailure(message string, err error) error {
	if errors.Is(err, ErrGSR) {
		return fmt.Errorf("%s: %w", message, err)
	}
	return WrapSerializationError(message, err)
}

// deserializationFailure is serializationFailure for the decode path.
func deserializationFailure(message string, err error) error {
	if errors.Is(err, ErrGSR) {
		return fmt.Errorf("%s: %w", message, err)
	}
	return WrapDeserializationError(message, err)
}
