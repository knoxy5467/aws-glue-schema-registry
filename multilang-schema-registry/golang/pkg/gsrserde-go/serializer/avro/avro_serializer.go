package avro

import (
	"fmt"
	"reflect"
	"sync/atomic"

	hambaavro "github.com/hamba/avro/v2"
	lru "github.com/hashicorp/golang-lru/v2"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

var (
	// ErrInvalidAvroData is returned when the data is not valid for AVRO serialization
	ErrInvalidAvroData = fmt.Errorf("data must be compatible with AVRO format")

	// ErrNilData is returned when a nil data is provided
	ErrNilData = fmt.Errorf("avro data cannot be nil")

	// ErrSchemaGeneration is returned when schema generation fails
	ErrSchemaGeneration = fmt.Errorf("failed to generate schema from avro data")

	// ErrSerialization is returned when AVRO serialization fails
	ErrSerialization = fmt.Errorf("avro serialization failed")

	// ErrValidation is returned when AVRO validation fails
	ErrValidation = fmt.Errorf("avro validation failed")

	// ErrInvalidSchema is returned when schema is invalid
	ErrInvalidSchema = fmt.Errorf("invalid avro schema")
)

const (
	writerSchemaCacheSize = 100
	maxByteSliceSize      = 1 << 20 // bytes and string values
	maxSliceAllocSize     = 1 << 20 // array items
)

// avroAPI is the frozen codec configuration used for every Marshal and
// Unmarshal call in this package.
var avroAPI = hambaavro.Config{
	MaxByteSliceSize:  maxByteSliceSize,
	MaxSliceAllocSize: maxSliceAllocSize,
}.Freeze()

// AvroSerializationError represents an error that occurred during AVRO serialization
type AvroSerializationError struct {
	Message string
	Cause   error
}

func (e *AvroSerializationError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("avro serialization error: %s: %v", e.Message, e.Cause)
	}
	return fmt.Sprintf("avro serialization error: %s", e.Message)
}

func (e *AvroSerializationError) Unwrap() error {
	return e.Cause
}

// Is reports true for gsrcore.ErrGSR and ErrSerialization. Other targets
// resolve through Unwrap.
func (e *AvroSerializationError) Is(target error) bool {
	return target == gsrcore.ErrGSR || target == ErrSerialization
}

// AvroValidationError represents an error that occurred during AVRO validation
type AvroValidationError struct {
	Message string
	Cause   error
}

func (e *AvroValidationError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("avro validation error: %s: %v", e.Message, e.Cause)
	}
	return fmt.Sprintf("avro validation error: %s", e.Message)
}

func (e *AvroValidationError) Unwrap() error {
	return e.Cause
}

// Is reports true for gsrcore.ErrGSR and ErrValidation. Other targets resolve
// through Unwrap.
func (e *AvroValidationError) Is(target error) bool {
	return target == gsrcore.ErrGSR || target == ErrValidation
}

// AvroSerializer serializes *AvroRecord values with hamba/avro. It is
// safe for concurrent use.
type AvroSerializer struct {
	config *common.Configuration

	// schemas caches, by schema text, the parsed schema and the Java text.
	schemas *lru.Cache[string, *schemaEntry]
	// last is the entry of the latest lookup, read without the cache lock.
	last atomic.Pointer[schemaEntry]
}

// schemaEntry holds what is known about one schema text. An entry is not
// changed once it is cached. A new entry replaces it to add a part.
type schemaEntry struct {
	text string
	// schema is the parsed schema. It is nil until a call parses the text.
	schema hambaavro.Schema
	// java is the text that the Java client registers. It is set when
	// hasJava is true.
	java    string
	hasJava bool
}

// NewAvroSerializer creates a new AVRO serializer instance. A nil
// configuration returns common.ErrNilConfig.
func NewAvroSerializer(config *common.Configuration) (*AvroSerializer, error) {
	if config == nil {
		return nil, common.ErrNilConfig
	}
	// lru.New fails only for a non-positive size.
	schemas, _ := lru.New[string, *schemaEntry](writerSchemaCacheSize)
	return &AvroSerializer{
		config:  config,
		schemas: schemas,
	}, nil
}

// entry returns the cached entry for text, or nil.
func (a *AvroSerializer) entry(text string) *schemaEntry {
	if e := a.last.Load(); e != nil && e.text == text {
		return e
	}
	e, ok := a.schemas.Get(text)
	if !ok {
		return nil
	}
	a.last.Store(e)
	return e
}

// store caches e under its text.
func (a *AvroSerializer) store(e *schemaEntry) {
	a.schemas.Add(e.text, e)
	a.last.Store(e)
}

// parseSchema returns the parsed form of the schema text, parsing it only
// when it is not cached.
func (a *AvroSerializer) parseSchema(text string) (hambaavro.Schema, error) {
	old := a.entry(text)
	if old != nil && old.schema != nil {
		return old.schema, nil
	}
	schema, err := hambaavro.Parse(text)
	if err != nil {
		return nil, err
	}
	e := &schemaEntry{text: text, schema: schema}
	if old != nil {
		e.java, e.hasJava = old.java, old.hasJava
	}
	a.store(e)
	return schema, nil
}

// javaText returns the schema text that the Java client registers for text,
// computing it only when it is not cached. See javaAvroSchemaText.
func (a *AvroSerializer) javaText(text string) (string, error) {
	old := a.entry(text)
	if old != nil && old.hasJava {
		return old.java, nil
	}
	javaText, err := javaAvroSchemaText(text)
	if err != nil {
		return "", &AvroSerializationError{
			Message: "failed to read AVRO schema",
			Cause:   fmt.Errorf("%w: %w: %w", ErrSchemaGeneration, ErrInvalidSchema, err),
		}
	}
	e := &schemaEntry{text: text, java: javaText, hasJava: true}
	if old != nil {
		e.schema = old.schema
	}
	a.store(e)
	return javaText, nil
}

// Serialize encodes data, which must be an *AvroRecord, to Avro binary.
func (a *AvroSerializer) Serialize(data interface{}) ([]byte, error) {
	if data == nil {
		return nil, &AvroSerializationError{
			Message: "cannot serialize nil data",
			Cause:   ErrNilData,
		}
	}

	// Extract AvroRecord
	record, ok := data.(*AvroRecord)
	if !ok {
		return nil, &AvroSerializationError{
			Message: fmt.Sprintf("expected *avro.AvroRecord, got %T", data),
			Cause:   ErrInvalidAvroData,
		}
	}
	if record == nil {
		return nil, &AvroSerializationError{
			Message: "cannot serialize nil data",
			Cause:   ErrNilData,
		}
	}

	// Parse AVRO schema using hamba/avro
	schema, err := a.parseSchema(record.Schema())
	if err != nil {
		return nil, &AvroSerializationError{
			Message: "failed to parse AVRO schema",
			Cause:   err,
		}
	}

	// Marshal the data using hamba/avro
	serializedData, err := avroAPI.Marshal(schema, record.Data())
	if err != nil {
		return nil, &AvroSerializationError{
			Message: "failed to serialize AVRO data",
			Cause:   err,
		}
	}

	return serializedData, nil
}

// GetSchemaDefinition returns the schema text to register for data, which must
// be an *AvroRecord. It is the text the Java client registers for the same
// schema, Avro's Schema.toString().
func (a *AvroSerializer) GetSchemaDefinition(data interface{}) (string, error) {
	if data == nil {
		return "", &AvroSerializationError{
			Message: "cannot get schema from nil data",
			Cause:   fmt.Errorf("%w: %w", ErrSchemaGeneration, ErrNilData),
		}
	}

	// Extract AvroRecord
	record, ok := data.(*AvroRecord)
	if !ok {
		return "", &AvroSerializationError{
			Message: fmt.Sprintf("expected *avro.AvroRecord, got %T", data),
			Cause:   fmt.Errorf("%w: %w", ErrSchemaGeneration, ErrInvalidAvroData),
		}
	}
	if record == nil {
		return "", &AvroSerializationError{
			Message: "cannot get schema from nil data",
			Cause:   fmt.Errorf("%w: %w", ErrSchemaGeneration, ErrNilData),
		}
	}

	return a.javaText(record.Schema())
}

// Validate validates serialized AVRO data against a schema definition.
// This validates that the data can be deserialized using the provided schema.
//
// Parameters:
//
//	schemaDefinition: The AVRO schema definition as JSON string
//	data: The serialized AVRO data to validate
//
// Returns:
//
//	error: Any validation error, nil if valid
func (a *AvroSerializer) Validate(schemaDefinition string, data []byte) error {
	if schemaDefinition == "" {
		return &AvroValidationError{
			Message: "schema definition cannot be empty",
			Cause:   ErrInvalidSchema,
		}
	}

	if data == nil {
		return &AvroValidationError{
			Message: "data cannot be nil",
			Cause:   ErrNilData,
		}
	}
	// Empty bytes are valid Avro for some schemas, such as null or a record
	// whose fields all have no encoding, so the schema decides.

	// Parse the schema
	schema, err := a.parseSchema(schemaDefinition)
	if err != nil {
		return &AvroValidationError{
			Message: "failed to parse schema definition",
			Cause:   err,
		}
	}

	// Try to unmarshal the data to validate it
	var result interface{}
	if err := avroAPI.Unmarshal(schema, data, &result); err != nil {
		return &AvroValidationError{
			Message: "failed to validate serialized data against schema",
			Cause:   err,
		}
	}

	return nil
}

// ValidateObject checks that data is a non-nil *AvroRecord whose schema parses.
func (a *AvroSerializer) ValidateObject(data interface{}) error {
	if data == nil {
		return &AvroValidationError{
			Message: "data cannot be nil",
			Cause:   ErrNilData,
		}
	}

	// Extract AvroRecord
	record, ok := data.(*AvroRecord)
	if !ok {
		return &AvroValidationError{
			Message: fmt.Sprintf("expected *avro.AvroRecord, got %T", data),
			Cause:   ErrInvalidAvroData,
		}
	}
	if record == nil {
		return &AvroValidationError{
			Message: "data cannot be nil",
			Cause:   ErrNilData,
		}
	}

	// Validate schema can be parsed
	if record.Schema() == "" {
		return &AvroValidationError{
			Message: "schema cannot be empty",
			Cause:   ErrInvalidSchema,
		}
	}

	// Try to parse the schema
	_, err := a.parseSchema(record.Schema())
	if err != nil {
		return &AvroValidationError{
			Message: "failed to parse AVRO schema",
			Cause:   err,
		}
	}

	// Data can be nil for some AVRO types, so this is a basic validation
	return nil
}

// SetAdditionalSchemaInfo sets additional schema information in the schema object.
// For AVRO, this includes the schema type information.
//
// Parameters:
//
//	data: The AVRO data object
//	schema: The schema object to update
//
// Returns:
//
//	error: Any error that occurred during schema update
func (a *AvroSerializer) SetAdditionalSchemaInfo(data interface{}, schema *gsrcore.Schema) error {
	if data == nil {
		return &AvroSerializationError{
			Message: "data cannot be nil",
			Cause:   ErrNilData,
		}
	}

	if schema == nil {
		return &AvroSerializationError{
			Message: "schema cannot be nil",
			Cause:   fmt.Errorf("schema is nil"),
		}
	}

	// Extract AvroRecord
	record, ok := data.(*AvroRecord)
	if !ok {
		return &AvroSerializationError{
			Message: fmt.Sprintf("expected *avro.AvroRecord, got %T", data),
			Cause:   ErrInvalidAvroData,
		}
	}
	if record == nil {
		return &AvroSerializationError{
			Message: "data cannot be nil",
			Cause:   ErrNilData,
		}
	}

	// Set the schema definition to the text that GetSchemaDefinition returns
	definition, err := a.javaText(record.Schema())
	if err != nil {
		return err
	}
	schema.SchemaDefinition = definition

	// Set the data type as additional info
	// A nil value is legal for a null schema and has no Go type.
	schema.AdditionalInfo = ""
	if record.Data() != nil {
		schema.AdditionalInfo = reflect.TypeOf(record.Data()).String()
	}

	// Ensure DataFormat is set correctly
	if schema.DataFormat == "" {
		schema.DataFormat = "AVRO"
	}

	return nil
}
