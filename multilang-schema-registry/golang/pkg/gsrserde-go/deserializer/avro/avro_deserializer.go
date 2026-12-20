package avro

import (
	"fmt"
	"reflect"
	"sync"

	hambaavro "github.com/hamba/avro/v2"
	lru "github.com/hashicorp/golang-lru/v2"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

var (
	// ErrInvalidAvroData is returned when the data is not valid for AVRO deserialization
	ErrInvalidAvroData = fmt.Errorf("data must be valid AVRO binary")

	// ErrNilData is returned when a nil data is provided
	ErrNilData = fmt.Errorf("avro data cannot be nil")

	// ErrDeserialization is returned when AVRO deserialization fails
	ErrDeserialization = fmt.Errorf("avro deserialization failed")

	// ErrInvalidSchema is returned when schema is invalid
	ErrInvalidSchema = fmt.Errorf("invalid avro schema")

	// ErrDeserializationFailed marks a malformed payload, as the JSON and
	// protobuf ErrDeserializationFailed do.
	ErrDeserializationFailed = fmt.Errorf("avro deserializer: deserialization failed")

	// ErrMissingAvroSpecificType is returned when SPECIFIC_RECORD has no type
	// for the record. Java wraps that failure too (AvroDeserializer.java:87-104).
	ErrMissingAvroSpecificType = fmt.Errorf("%w: avro deserializer: SPECIFIC_RECORD requires AvroSpecificType in configuration", gsrcore.ErrGSR)

	// ErrAvroSpecificTypeNotRegistered means no type matches the writer schema
	// full name and AvroSpecificType is unset. It wraps ErrMissingAvroSpecificType.
	ErrAvroSpecificTypeNotRegistered = fmt.Errorf("%w: no type for the writer schema", ErrMissingAvroSpecificType)

	// ErrZeroWidthArrayItems is returned for a schema with an array whose
	// items occupy no bytes, such as array<null>.
	ErrZeroWidthArrayItems = fmt.Errorf("avro deserializer: array items of zero width are not supported")

	// ErrNegativeArrayLength is returned when block counts overflow and a
	// decoded array reports a negative length.
	ErrNegativeArrayLength = fmt.Errorf("avro deserializer: decoded array has a negative length")
)

const (
	schemaCacheSize = 100

	maxByteSliceSize  = 1 << 20 // one bytes or string value
	maxSliceAllocSize = 1 << 20 // items of one array
)

// defaultCodec is shared by every deserializer that keeps the default limits,
// so they also share the decoders that the codec caches.
var defaultCodec = hambaavro.Config{
	MaxByteSliceSize:  maxByteSliceSize,
	MaxSliceAllocSize: maxSliceAllocSize,
}.Freeze()

// codec returns the frozen codec configuration for one deserializer. A zero
// limit selects the default.
func codec(byteLimit, sliceLimit int) hambaavro.API {
	if byteLimit <= 0 {
		byteLimit = maxByteSliceSize
	}
	if sliceLimit <= 0 {
		sliceLimit = maxSliceAllocSize
	}
	if byteLimit == maxByteSliceSize && sliceLimit == maxSliceAllocSize {
		return defaultCodec
	}
	return hambaavro.Config{
		MaxByteSliceSize:  byteLimit,
		MaxSliceAllocSize: sliceLimit,
	}.Freeze()
}

// AvroDeserializationError represents an error that occurred during AVRO deserialization
type AvroDeserializationError struct {
	Message string
	Cause   error
}

func (e *AvroDeserializationError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("avro deserialization error: %s: %v", e.Message, e.Cause)
	}
	return fmt.Sprintf("avro deserialization error: %s", e.Message)
}

func (e *AvroDeserializationError) Unwrap() error {
	return e.Cause
}

// Is matches gsrcore.ErrGSR and ErrDeserialization. Other targets resolve
// through Unwrap.
func (e *AvroDeserializationError) Is(target error) bool {
	return target == gsrcore.ErrGSR || target == ErrDeserialization
}

// AvroDeserializer decodes Avro binary data with hamba/avro.
// It deserializes AVRO binary data back to Go structs.
type AvroDeserializer struct {
	config *common.Configuration

	// schemas caches the parsed writer schema, and its resolution against the
	// reader schema, by writer schema text.
	schemas *lru.Cache[string, *writerSchema]

	compat *hambaavro.SchemaCompatibility

	// api decodes with the byte and array limits of this deserializer.
	api hambaavro.API

	// readers holds idle hamba Readers that decode with api. A Reader in the
	// pool holds no payload and no error.
	readers sync.Pool

	// parsedReaderSchema is the reader schema, parsed once at construction. It is
	// nil when none is set.
	parsedReaderSchema hambaavro.Schema

	// readerContainsArray reports whether the reader schema declares an array.
	readerContainsArray bool
}

// ErrInvalidAvroReaderSchema is returned by NewAvroDeserializer when the
// reader schema does not parse.
var ErrInvalidAvroReaderSchema = fmt.Errorf("avro deserializer: invalid reader schema")

// NewAvroDeserializer creates a new AVRO deserializer instance. If
// config.AvroReaderSchema is set, it is parsed once here and cached for
// the deserializer's lifetime. A malformed reader schema returns
// ErrInvalidAvroReaderSchema immediately.
func NewAvroDeserializer(config *common.Configuration) (*AvroDeserializer, error) {
	if config == nil {
		return nil, common.ErrNilConfig
	}

	var parsedReader hambaavro.Schema
	var readerContainsArray bool
	if config.AvroReaderSchema != "" {
		var err error
		parsedReader, readerContainsArray, err = parseSchema(config.AvroReaderSchema)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidAvroReaderSchema, err)
		}
	}

	// lru.New fails only for a non-positive size.
	schemas, _ := lru.New[string, *writerSchema](schemaCacheSize)
	d := &AvroDeserializer{
		config:              config,
		parsedReaderSchema:  parsedReader,
		readerContainsArray: readerContainsArray,
		schemas:             schemas,
		compat:              hambaavro.NewSchemaCompatibility(),
		api:                 codec(config.AvroMaxByteSliceSize, config.AvroMaxSliceAllocSize),
	}
	d.readers.New = func() any {
		return hambaavro.NewReader(nil, 0, hambaavro.WithReaderConfig(d.api))
	}
	return d, nil
}

// writerSchema is a parsed writer schema ready for decoding.
type writerSchema struct {
	// fullName is the namespace and name of a named writer schema, such as a
	// record. It is empty for other schemas.
	fullName string

	// decode is the schema handed to the decoder: the writer schema, or its
	// resolution against the configured reader schema.
	decode hambaavro.Schema

	// emptyBody reports whether the schema encodes to zero bytes, which makes
	// a zero-length body valid.
	emptyBody bool

	// containsArray reports whether the schema declares an array, so decoded
	// values are checked for overflowed lengths only when they can occur.
	containsArray bool
}

// parseSchema parses schema text and rejects schemas the decoder cannot bound.
func parseSchema(text string) (hambaavro.Schema, bool, error) {
	schema, err := hambaavro.Parse(text)
	if err != nil {
		return nil, false, err
	}
	containsArray, err := inspectSchema(schema)
	if err != nil {
		return nil, false, err
	}
	return schema, containsArray, nil
}

// fullNameOf returns the full name of a named schema, and "" for any other.
func fullNameOf(schema hambaavro.Schema) string {
	if named, ok := schema.(hambaavro.NamedSchema); ok {
		return named.FullName()
	}
	return ""
}

// specificType returns the Go struct type for a SPECIFIC_RECORD message. The
// writer schema full name selects it. AvroSpecificType is the fallback.
func (d *AvroDeserializer) specificType(fullName string) (reflect.Type, error) {
	t, ok := d.config.AvroSpecificTypes[fullName]
	if !ok {
		t = d.config.AvroSpecificType
	}
	if t == nil {
		if len(d.config.AvroSpecificTypes) == 0 {
			return nil, fmt.Errorf("%w: AvroSpecificType must be set on Configuration when AvroRecordType == SPECIFIC_RECORD", ErrMissingAvroSpecificType)
		}
		return nil, fmt.Errorf("%w: %q", ErrAvroSpecificTypeNotRegistered, fullName)
	}
	// Every pointer level is removed so reflect.New yields a single-level
	// pointer, whatever the depth of the configured type.
	for t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	return t, nil
}

// writer returns the decode plan for the writer schema text, building and
// caching it on first use.
func (d *AvroDeserializer) writer(text string) (*writerSchema, error) {
	if w, ok := d.schemas.Get(text); ok {
		return w, nil
	}
	parsed, containsArray, err := parseSchema(text)
	if err != nil {
		return nil, &AvroDeserializationError{
			Message: "failed to parse AVRO schema",
			Cause:   err,
		}
	}
	w := &writerSchema{
		fullName:      fullNameOf(parsed),
		decode:        parsed,
		emptyBody:     zeroWidth(parsed, map[string]struct{}{}),
		containsArray: containsArray || d.readerContainsArray,
	}
	if d.parsedReaderSchema != nil {
		resolved, err := d.compat.Resolve(d.parsedReaderSchema, parsed)
		if err != nil {
			return nil, &AvroDeserializationError{
				Message: "reader schema is incompatible with writer schema",
				Cause:   err,
			}
		}
		w.decode = resolved
	}
	d.schemas.Add(text, w)
	return w, nil
}

// unmarshal decodes data into target. The hamba Unmarshal function reports
// success when the body ends early, and leaves the target part filled or
// empty. The Java reader fails with an end of stream error, so the reader
// error is returned here, io.EOF included.
//
// The Reader comes from a pool, as in hamba Unmarshal. Before it goes back,
// its buffer is emptied and its error is cleared. The next call then sees
// neither this payload nor this error. A Reader whose decode panics is not
// returned to the pool.
func (d *AvroDeserializer) unmarshal(schema hambaavro.Schema, data []byte, target interface{}) error {
	r := d.readers.Get().(*hambaavro.Reader)
	r.Reset(data)
	r.ReadVal(schema, target)
	err := r.Error
	clearReader(r)
	d.readers.Put(r)
	return err
}

// clearReader drops the payload and the error of r, so that r can go back to
// the pool.
func clearReader(r *hambaavro.Reader) {
	r.Reset(nil)
	r.Error = nil
}

// Deserialize decodes Avro binary data written with the given schema. This
// method matches the DataFormatDeserializer interface.
func (d *AvroDeserializer) Deserialize(data []byte, schema *gsrcore.Schema) (interface{}, error) {
	if schema == nil {
		return nil, &AvroDeserializationError{
			Message: "schema cannot be nil",
			Cause:   ErrInvalidSchema,
		}
	}

	if schema.SchemaDefinition == "" {
		return nil, &AvroDeserializationError{
			Message: "schema definition cannot be empty",
			Cause:   ErrInvalidSchema,
		}
	}

	writer, err := d.writer(schema.SchemaDefinition)
	if err != nil {
		return nil, err
	}

	// Null and records without fields encode to zero bytes. For any other
	// schema a zero-length body is missing data, which the decoder would
	// otherwise accept as zero values.
	if len(data) == 0 && !writer.emptyBody {
		return nil, &AvroDeserializationError{
			Message: "cannot deserialize empty data",
			Cause:   ErrNilData,
		}
	}

	var target interface{}
	var result interface{}
	if d.config.AvroRecordType == common.AvroRecordTypeSpecific {
		t, err := d.specificType(writer.fullName)
		if err != nil {
			return nil, err
		}
		target = reflect.New(t).Interface()
		result = target
	} else {
		// GENERIC_RECORD, also the default for an unset type.
		target = new(interface{})
	}

	err = d.unmarshal(writer.decode, data, target)
	if err == nil && writer.containsArray {
		err = checkArrayLengths(reflect.ValueOf(target))
	}
	if err != nil {
		return nil, &AvroDeserializationError{
			Message: "failed to deserialize AVRO data",
			Cause:   fmt.Errorf("%w: %w: %w: %w", gsrcore.ErrMalformedAvro, ErrDeserializationFailed, ErrInvalidAvroData, err),
		}
	}
	if result == nil {
		result = *(target.(*interface{}))
	}
	return result, nil
}
