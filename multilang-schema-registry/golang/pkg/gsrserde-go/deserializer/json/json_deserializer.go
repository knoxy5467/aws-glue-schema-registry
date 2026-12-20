package json

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"unicode/utf8"

	lru "github.com/hashicorp/golang-lru/v2"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

var (
	// ErrInvalidJsonData is returned when the data is not valid JSON
	ErrInvalidJsonData = fmt.Errorf("data must be valid JSON")

	// ErrNilData is returned when a nil data is provided
	ErrNilData = fmt.Errorf("data cannot be nil")

	// ErrDeserialization is returned when JSON deserialization fails
	ErrDeserialization = fmt.Errorf("JSON deserialization failed")

	// ErrInvalidSchema is returned when schema is invalid
	ErrInvalidSchema = fmt.Errorf("invalid JSON schema")

	// ErrDeserializationFailed marks a malformed payload, as the Avro and
	// protobuf ErrDeserializationFailed do.
	ErrDeserializationFailed = fmt.Errorf("JSON deserializer: deserialization failed")

	// ErrClassTypeNotRegistered means an allowed className has no Go type,
	// where Java's Class.forName finds no class.
	ErrClassTypeNotRegistered = fmt.Errorf("JSON deserializer: no Go type is registered for the className")
)

// JsonDeserializationError represents an error that occurred during JSON deserialization
type JsonDeserializationError struct {
	Message string
	Cause   error
}

func (e *JsonDeserializationError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("JSON deserialization error: %s: %v", e.Message, e.Cause)
	}
	return fmt.Sprintf("JSON deserialization error: %s", e.Message)
}

func (e *JsonDeserializationError) Unwrap() error {
	return e.Cause
}

// Is matches gsrcore.ErrGSR and ErrDeserialization. Other targets resolve
// through Unwrap.
func (e *JsonDeserializationError) Is(target error) bool {
	return target == gsrcore.ErrGSR || target == ErrDeserialization
}

// classNameCacheSize bounds the schema texts whose className is remembered.
const classNameCacheSize = 100

// JsonDeserializer checks that bytes are well-formed UTF-8 JSON. It returns
// them as a string, or as the Go type registered for the schema className.
type JsonDeserializer struct {
	// This deserializer can be safely used concurrently
	config *common.Configuration

	// classNames remembers the className of each schema text. The empty
	// string stands for no className.
	classNames *lru.Cache[string, string]
}

// NewJsonDeserializer creates a new JSON deserializer instance.
func NewJsonDeserializer(config *common.Configuration) (*JsonDeserializer, error) {
	if config == nil {
		return nil, common.ErrNilConfig
	}
	// lru.New fails only for a non-positive size.
	classNames, _ := lru.New[string, string](classNameCacheSize)
	return &JsonDeserializer{
		config:     config,
		classNames: classNames,
	}, nil
}

// className returns the className of schemaDefinition, or "" when it has none.
// Schema text that is not JSON is an error, as in Java (JsonDeserializer.java:121).
func (j *JsonDeserializer) className(schemaDefinition string) (string, error) {
	if className, ok := j.classNames.Get(schemaDefinition); ok {
		return className, nil
	}
	if !json.Valid([]byte(schemaDefinition)) {
		return "", &JsonDeserializationError{
			Message: "schema definition is not valid JSON",
			Cause:   ErrInvalidSchema,
		}
	}
	var schema struct {
		ClassName *string `json:"className"`
	}
	var className string
	if json.Unmarshal([]byte(schemaDefinition), &schema) == nil && schema.ClassName != nil {
		className = *schema.ClassName
	}
	j.classNames.Add(schemaDefinition, className)
	return className, nil
}

// registeredType returns the Go type for className, or nil unless resolution
// is on and the className is allowed. An allowed className without a type is
// an error, as Class.forName fails in Java.
func (j *JsonDeserializer) registeredType(className string) (reflect.Type, error) {
	if !j.config.JsonClassNameResolutionEnabled || className == "" || !j.config.JsonClassNameAllowed(className) {
		return nil, nil
	}
	if t, ok := j.config.JsonClassTypes[className]; ok {
		return t, nil
	}
	return nil, &JsonDeserializationError{
		Message: fmt.Sprintf("className %q", className),
		Cause:   ErrClassTypeNotRegistered,
	}
}

// Deserialize checks that data is well-formed JSON and returns the payload as a
// string. The payload is not validated against the schema.
//
// Parameters:
//
//	data: The JSON data bytes to deserialize
//	schema: The schema object; it must carry a non-empty definition
//
// Returns:
//
//	interface{}: The JSON payload as a string, or a pointer to the registered
//	  Go type when the schema className selects one (nil for a null payload)
//	error: Any error that occurred during deserialization
func (j *JsonDeserializer) Deserialize(data []byte, schema *gsrcore.Schema) (interface{}, error) {
	if data == nil {
		return nil, &JsonDeserializationError{
			Message: "cannot deserialize nil data",
			Cause:   ErrNilData,
		}
	}

	if schema == nil {
		return nil, &JsonDeserializationError{
			Message: "schema cannot be nil",
			Cause:   ErrInvalidSchema,
		}
	}

	// Empty bytes are not a JSON document. Java reads them as a missing node
	// and returns an empty payload. Go rejects them on purpose.
	if len(data) == 0 {
		return nil, &JsonDeserializationError{
			Message: "data is not valid JSON: empty payload",
			Cause:   fmt.Errorf("%w: %w: %w", gsrcore.ErrMalformedJSON, ErrDeserializationFailed, ErrInvalidJsonData),
		}
	}

	// encoding/json would replace invalid UTF-8 with U+FFFD; reject it instead.
	//
	// Wrap the Cause with gsrcore.ErrMalformedJSON. Callers can then match
	// gsrcore.ErrMalformedJSON and gsrcore.ErrGSR with errors.Is through the
	// wrapper's Unwrap() chain. The pre-existing ErrInvalidJsonData sentinel is
	// preserved further down the chain for diagnostic continuity.
	if !utf8.Valid(data) {
		return nil, &JsonDeserializationError{
			Message: "data is not valid JSON: non-UTF-8 bytes",
			Cause:   fmt.Errorf("%w: %w: %w", gsrcore.ErrMalformedJSON, ErrDeserializationFailed, ErrInvalidJsonData),
		}
	}

	// Validate that data is valid JSON.
	//
	// Wrap the Cause with gsrcore.ErrMalformedJSON so the
	// per-format malformed sentinel resolves via errors.Is. The underlying
	// encoding/json error is preserved further down the chain so callers
	// can still drill into the parse-failure detail if needed.
	var jsonData interface{}
	if err := json.Unmarshal(data, &jsonData); err != nil {
		return nil, &JsonDeserializationError{
			Message: "data is not valid JSON",
			Cause:   fmt.Errorf("%w: %w: %w", gsrcore.ErrMalformedJSON, ErrDeserializationFailed, err),
		}
	}

	// Get schema definition from schema object
	schemaDefinition := schema.SchemaDefinition
	if strings.TrimSpace(schemaDefinition) == "" {
		return nil, &JsonDeserializationError{
			Message: "schema definition is empty",
			Cause:   ErrInvalidSchema,
		}
	}

	className, err := j.className(schemaDefinition)
	if err != nil {
		return nil, err
	}
	t, err := j.registeredType(className)
	if err != nil {
		return nil, err
	}
	if t == nil {
		return string(data), nil
	}
	// Java reads a null payload into a class as null (JsonDeserializer.java:130).
	if jsonData == nil {
		return nil, nil
	}
	// A pointer type is reduced to its element so reflect.New yields a
	// single-level pointer.
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	// Java fails on a field that the class lacks, because Jackson fails on
	// unknown properties by default, so the field is not dropped here.
	target := reflect.New(t).Interface()
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return nil, &JsonDeserializationError{
			Message: fmt.Sprintf("payload does not fit %v", t),
			Cause:   fmt.Errorf("%w: %w", ErrDeserializationFailed, err),
		}
	}
	return target, nil
}
