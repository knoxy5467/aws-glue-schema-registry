package json

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/santhosh-tekuri/jsonschema/v6"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/javajson"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

var (
	// ErrInvalidJsonData is returned when the data is not a JsonDataWithSchema wrapper
	ErrInvalidJsonData = fmt.Errorf("data must be JsonDataWithSchema wrapper")

	// ErrNilData is returned when a nil data is provided
	ErrNilData = fmt.Errorf("data cannot be nil")

	// ErrSchemaGeneration is returned when schema generation fails
	ErrSchemaGeneration = fmt.Errorf("failed to generate JSON schema")

	// ErrSerialization is returned when JSON serialization fails
	ErrSerialization = fmt.Errorf("JSON serialization failed")

	// ErrValidation is returned when JSON validation fails
	ErrValidation = fmt.Errorf("JSON validation failed")

	// ErrInvalidSchema is returned when schema is invalid
	ErrInvalidSchema = fmt.Errorf("invalid JSON schema")

	// ErrEmptyPayload is returned when the payload to serialize is empty
	ErrEmptyPayload = fmt.Errorf("payload cannot be empty")

	// ErrExternalSchemaRef is returned when a schema has a $ref that leaves the schema document.
	ErrExternalSchemaRef = fmt.Errorf("external schema references are not allowed")
)

// schemaCacheSize bounds the number of compiled schemas, and of schema texts, a
// serializer keeps.
const schemaCacheSize = 100

// JsonSerializationError represents an error that occurred during JSON serialization
type JsonSerializationError struct {
	Message string
	Cause   error
}

func (e *JsonSerializationError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("JSON serialization error: %s: %v", e.Message, e.Cause)
	}
	return fmt.Sprintf("JSON serialization error: %s", e.Message)
}

func (e *JsonSerializationError) Unwrap() error {
	return e.Cause
}

// Is reports whether target is gsrcore.ErrGSR or ErrSerialization. Every
// JsonSerializationError is both. Other targets are matched through Unwrap.
func (e *JsonSerializationError) Is(target error) bool {
	return target == gsrcore.ErrGSR || target == ErrSerialization
}

// JsonValidationError represents an error that occurred during JSON validation
type JsonValidationError struct {
	Message string
	Cause   error
}

func (e *JsonValidationError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("JSON validation error: %s: %v", e.Message, e.Cause)
	}
	return fmt.Sprintf("JSON validation error: %s", e.Message)
}

func (e *JsonValidationError) Unwrap() error {
	return e.Cause
}

// Is reports whether target is gsrcore.ErrGSR. Every JsonValidationError is a
// Glue Schema Registry error, so errors.Is(err, gsrcore.ErrGSR) holds. Other
// targets are matched through Unwrap.
func (e *JsonValidationError) Is(target error) bool {
	return target == gsrcore.ErrGSR
}

// JsonSchemaProvider is a Go value that supplies its own JSON Schema. The
// serializer writes it with encoding/json. Java generates the schema from the class.
type JsonSchemaProvider interface {
	JsonSchema() string
}

// providerValue returns data as a JsonSchemaProvider. A nil pointer that
// implements the interface is reported as nil, so that no method runs on it.
func providerValue(data interface{}) (provider JsonSchemaProvider, isProvider, isNil bool) {
	provider, isProvider = data.(JsonSchemaProvider)
	if !isProvider {
		return nil, false, false
	}
	v := reflect.ValueOf(data)
	return provider, true, v.Kind() == reflect.Ptr && v.IsNil()
}

// JsonSerializer handles serialization of JSON data with schema validation.
// It accepts JsonDataWithSchema wrapper objects and values that implement
// JsonSchemaProvider, so that every payload is checked against a schema.
// It keeps bounded caches of schema texts and compiled schemas and is safe for
// concurrent use.
type JsonSerializer struct {
	config  *common.Configuration
	schemas *schemaCache
	texts   *lru.Cache[string, string]
}

// NewJsonSerializer creates a new JSON serializer instance. A nil
// configuration returns common.ErrNilConfig.
func NewJsonSerializer(config *common.Configuration) (*JsonSerializer, error) {
	if config == nil {
		return nil, common.ErrNilConfig
	}
	draft, err := parseDefaultDraft(config.GsrConfig[gsrcore.ConfigKeyJSONSchemaDefaultDraft])
	if err != nil {
		return nil, err
	}
	texts, err := lru.New[string, string](schemaCacheSize)
	if err != nil {
		return nil, err
	}
	return &JsonSerializer{
		config:  config,
		schemas: newSchemaCache(schemaCacheSize, draft),
		texts:   texts,
	}, nil
}

// javaText returns the text that the Java client registers for schema. Java
// parses the schema with Jackson and writes it back with JsonNode.toString().
// The serializer registers this text and validates payloads against it.
func (j *JsonSerializer) javaText(schema string) (string, error) {
	if text, ok := j.texts.Get(schema); ok {
		return text, nil
	}
	text, err := javajson.Text(schema)
	if err != nil {
		return "", &JsonValidationError{Message: "validation failed: invalid schema JSON", Cause: fmt.Errorf("%w: %w", ErrInvalidSchema, err)}
	}
	j.texts.Add(schema, text)
	return text, nil
}

// parseDefaultDraft maps the value of jsonSchemaDefaultDraft to a draft. An
// empty value selects Draft 4, which is the draft that Java's everit library
// uses for a schema without `$schema`.
func parseDefaultDraft(value string) (*jsonschema.Draft, error) {
	switch value {
	case "", "4":
		return jsonschema.Draft4, nil
	case "6":
		return jsonschema.Draft6, nil
	case "7":
		return jsonschema.Draft7, nil
	case "2019-09":
		return jsonschema.Draft2019, nil
	case "2020-12":
		return jsonschema.Draft2020, nil
	}
	return nil, fmt.Errorf("%w: %q (want one of 4, 6, 7, 2019-09, 2020-12)", gsrcore.ErrInvalidJSONSchemaDraft, value)
}

// Serialize serializes a JsonDataWithSchema wrapper to JSON bytes.
// This method only accepts JsonDataWithSchema wrapper objects and returns an error for any other type.
//
// Parameters:
//
//	data: Must be a *JsonDataWithSchema wrapper object
//
// Returns:
//
//	[]byte: The serialized JSON data
//	error: Any error that occurred during serialization
func (j *JsonSerializer) Serialize(data interface{}) ([]byte, error) {
	if data == nil {
		return nil, &JsonSerializationError{
			Message: "cannot serialize nil data",
			Cause:   ErrNilData,
		}
	}

	if provider, isProvider, isNil := providerValue(data); isProvider {
		if isNil {
			return nil, &JsonSerializationError{Message: "cannot serialize nil data", Cause: ErrNilData}
		}
		return j.serializeProvided(provider)
	}

	// Runtime validation: ensure data is JsonDataWithSchema wrapper
	wrapper, ok := data.(*JsonDataWithSchema)
	if !ok {
		return nil, &JsonSerializationError{
			Message: fmt.Sprintf("JSON serializer only accepts JsonDataWithSchema wrapper objects, got %T", data),
			Cause:   ErrInvalidJsonData,
		}
	}
	if wrapper == nil {
		return nil, &JsonSerializationError{
			Message: "cannot serialize nil data",
			Cause:   ErrNilData,
		}
	}

	schema := wrapper.Schema()
	if strings.TrimSpace(schema) == "" {
		return nil, &JsonSerializationError{
			Message: "wrapper validation failed",
			Cause: &JsonValidationError{
				Message: "JsonDataWithSchema contains empty schema",
				Cause:   ErrInvalidSchema,
			},
		}
	}

	payload := wrapper.Payload()
	if payload == "" {
		return nil, &JsonSerializationError{
			Message: "payload is empty",
			Cause:   ErrEmptyPayload,
		}
	}

	// Decode the payload once; the same value is validated against the schema.
	doc, err := jsonschema.UnmarshalJSON(strings.NewReader(payload))
	if err != nil {
		return nil, &JsonSerializationError{
			Message: "payload is not valid JSON",
			Cause:   err,
		}
	}

	if err := j.validateText(schema, doc); err != nil {
		return nil, &JsonSerializationError{
			Message: "payload validation against schema failed",
			Cause:   err,
		}
	}

	// The payload is written exactly as the caller supplied it.
	return []byte(payload), nil
}

// serializeProvided writes a JsonSchemaProvider with encoding/json and checks
// the result against the schema that the value supplies.
func (j *JsonSerializer) serializeProvided(provider JsonSchemaProvider) ([]byte, error) {
	schema, err := j.providedSchema(provider)
	if err != nil {
		return nil, err
	}
	payload, doc, message, err := marshalProvided(provider)
	if err != nil {
		return nil, &JsonSerializationError{Message: message, Cause: err}
	}
	if err := j.validateDocument(schema, doc); err != nil {
		return nil, &JsonSerializationError{Message: "payload validation against schema failed", Cause: err}
	}
	return payload, nil
}

// providedSchema returns the Java text of the schema of a JsonSchemaProvider.
// A blank schema is an error, as it is for JsonDataWithSchema.
func (j *JsonSerializer) providedSchema(provider JsonSchemaProvider) (string, error) {
	schema := provider.JsonSchema()
	if strings.TrimSpace(schema) == "" {
		return "", &JsonSerializationError{
			Message: fmt.Sprintf("%T supplies an empty schema", provider),
			Cause:   fmt.Errorf("%w: %w", ErrSchemaGeneration, ErrInvalidSchema),
		}
	}
	text, err := j.javaText(schema)
	if err != nil {
		return "", &JsonSerializationError{
			Message: fmt.Sprintf("%T supplies an invalid JSON schema", provider),
			Cause:   fmt.Errorf("%w: %w", ErrSchemaGeneration, err),
		}
	}
	return text, nil
}

// validateProvided checks the marshalled value against the schema that the
// value supplies.
func (j *JsonSerializer) validateProvided(provider JsonSchemaProvider) error {
	schema := provider.JsonSchema()
	if strings.TrimSpace(schema) == "" {
		return &JsonValidationError{Message: fmt.Sprintf("%T supplies an empty schema", provider), Cause: ErrInvalidSchema}
	}
	text, err := j.javaText(schema)
	if err != nil {
		return &JsonValidationError{Message: fmt.Sprintf("%T supplies an invalid JSON schema", provider), Cause: err}
	}
	_, doc, message, err := marshalProvided(provider)
	if err != nil {
		return &JsonValidationError{Message: message, Cause: err}
	}
	return j.validateDocument(text, doc)
}

// marshalProvided writes a JsonSchemaProvider with encoding/json and decodes
// the result for validation. On failure it returns the step that failed.
func marshalProvided(provider JsonSchemaProvider) (payload []byte, doc any, message string, err error) {
	payload, err = json.Marshal(provider)
	if err != nil {
		return nil, nil, "value cannot be marshalled to JSON", err
	}
	doc, err = jsonschema.UnmarshalJSON(bytes.NewReader(payload))
	if err != nil {
		return nil, nil, "payload is not valid JSON", err
	}
	return payload, doc, "", nil
}

// GetSchemaDefinition returns the schema text to register for data, a
// *JsonDataWithSchema or a JsonSchemaProvider. The Java client registers the
// same text for the same schema. It is the schema parsed and written back
// compact, as Jackson's JsonNode.toString() writes it.
//
// Parameters:
//
//	data: A *JsonDataWithSchema wrapper object or a JsonSchemaProvider
//
// Returns:
//
//	string: The JSON schema definition
//	error: Any error that occurred during schema extraction
func (j *JsonSerializer) GetSchemaDefinition(data interface{}) (string, error) {
	if data == nil {
		return "", &JsonSerializationError{
			Message: "cannot get schema from nil data",
			Cause:   fmt.Errorf("%w: %w", ErrSchemaGeneration, ErrNilData),
		}
	}

	if provider, isProvider, isNil := providerValue(data); isProvider {
		if isNil {
			return "", &JsonSerializationError{
				Message: "cannot get schema from nil data",
				Cause:   fmt.Errorf("%w: %w", ErrSchemaGeneration, ErrNilData),
			}
		}
		return j.providedSchema(provider)
	}

	// Runtime validation: ensure data is JsonDataWithSchema wrapper
	wrapper, ok := data.(*JsonDataWithSchema)
	if !ok {
		return "", &JsonSerializationError{
			Message: fmt.Sprintf("JSON serializer only accepts JsonDataWithSchema wrapper objects, got %T", data),
			Cause:   fmt.Errorf("%w: %w", ErrSchemaGeneration, ErrInvalidJsonData),
		}
	}
	if wrapper == nil {
		return "", &JsonSerializationError{
			Message: "cannot get schema from nil data",
			Cause:   fmt.Errorf("%w: %w", ErrSchemaGeneration, ErrNilData),
		}
	}

	schema := wrapper.Schema()
	if strings.TrimSpace(schema) == "" {
		return "", &JsonSerializationError{
			Message: "wrapper contains empty schema",
			Cause:   fmt.Errorf("%w: %w", ErrSchemaGeneration, ErrInvalidSchema),
		}
	}
	text, err := j.javaText(schema)
	if err != nil {
		return "", &JsonSerializationError{
			Message: "wrapper contains invalid JSON schema",
			Cause:   fmt.Errorf("%w: %w", ErrSchemaGeneration, err),
		}
	}
	return text, nil
}

// Validate validates JSON data against a schema definition. The draft comes
// from the schema's `$schema` field. Without one it is the jsonSchemaDefaultDraft
// key, which defaults to Draft 4. External $ref values are rejected.
func (j *JsonSerializer) Validate(schemaDefinition string, data []byte) error {
	if data == nil {
		return &JsonValidationError{
			Message: "data cannot be nil",
			Cause:   ErrNilData,
		}
	}

	if len(data) == 0 {
		// Java reads empty bytes as a missing node and rejects them.
		return &JsonValidationError{
			Message: "data cannot be empty",
			Cause:   ErrEmptyPayload,
		}
	}

	if strings.TrimSpace(schemaDefinition) == "" {
		return &JsonValidationError{
			Message: "schema definition cannot be empty",
			Cause:   ErrInvalidSchema,
		}
	}

	doc, err := jsonschema.UnmarshalJSON(strings.NewReader(string(data)))
	if err != nil {
		return &JsonValidationError{
			Message: "validation failed: parsing document",
			Cause:   err,
		}
	}

	return j.validateText(schemaDefinition, doc)
}

// validateText validates a decoded document against the Java text of schema,
// the text that GetSchemaDefinition registers.
func (j *JsonSerializer) validateText(schema string, doc any) error {
	text, err := j.javaText(schema)
	if err != nil {
		return err
	}
	return j.validateDocument(text, doc)
}

// validateDocument validates an already decoded document against the schema.
func (j *JsonSerializer) validateDocument(schemaDefinition string, doc any) error {
	sch, err := j.schemas.get(schemaDefinition)
	if err != nil {
		return err
	}
	if err := sch.Validate(doc); err != nil {
		return &JsonValidationError{
			Message: fmt.Sprintf("validation errors: %s", err.Error()),
			Cause:   ErrValidation,
		}
	}
	return nil
}

// schemaCache is a bounded cache of compiled schemas keyed by schema text.
type schemaCache struct {
	mu      sync.Mutex
	entries *lru.Cache[string, *jsonschema.Schema]
	compile func(schemaDefinition string) (*jsonschema.Schema, error)
}

func newSchemaCache(size int, defaultDraft *jsonschema.Draft) *schemaCache {
	entries, err := lru.New[string, *jsonschema.Schema](size)
	if err != nil {
		// lru.New fails only for a non-positive size.
		panic(err)
	}
	return &schemaCache{entries: entries, compile: func(schemaDefinition string) (*jsonschema.Schema, error) {
		return compileSchema(defaultDraft, schemaDefinition)
	}}
}

// get returns the compiled schema for schemaDefinition, compiling it on the
// first use. Failed compilations are not cached.
func (c *schemaCache) get(schemaDefinition string) (*jsonschema.Schema, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if sch, ok := c.entries.Get(schemaDefinition); ok {
		return sch, nil
	}
	sch, err := c.compile(schemaDefinition)
	if err != nil {
		return nil, err
	}
	c.entries.Add(schemaDefinition, sch)
	return sch, nil
}

// refLoader refuses every load request. The schema is registered in memory,
// so the compiler only asks for references that leave it. The loader never
// opens a file or dials a host.
type refLoader struct {
	rejected string
}

func (l *refLoader) Load(url string) (any, error) {
	if l.rejected == "" {
		l.rejected = url
	}
	return nil, fmt.Errorf("%w: %s", ErrExternalSchemaRef, url)
}

// findExternalRef walks a decoded schema and returns the first reference
// keyword whose value does not point inside the document.
func findExternalRef(node any) (string, bool) {
	switch v := node.(type) {
	case map[string]any:
		for key, child := range v {
			switch key {
			case "$ref", "$dynamicRef", "$recursiveRef":
				if ref, ok := child.(string); ok && !strings.HasPrefix(ref, "#") {
					return ref, true
				}
			}
			if ref, found := findExternalRef(child); found {
				return ref, true
			}
		}
	case []any:
		for _, child := range v {
			if ref, found := findExternalRef(child); found {
				return ref, true
			}
		}
	}
	return "", false
}

// compileSchema compiles a schema definition. Schemas without a `$schema`
// field use defaultDraft. Schemas that declare one use the declared draft.
func compileSchema(defaultDraft *jsonschema.Draft, schemaDefinition string) (*jsonschema.Schema, error) {
	schemaRaw, err := jsonschema.UnmarshalJSON(strings.NewReader(schemaDefinition))
	if err != nil {
		return nil, &JsonValidationError{
			Message: "validation failed: invalid schema JSON",
			Cause:   err,
		}
	}

	// The compiler resolves bundled meta-schema URLs without consulting the
	// loader, so external references are rejected up front as well.
	if ref, found := findExternalRef(schemaRaw); found {
		return nil, &JsonValidationError{
			Message: "validation failed: compiling schema",
			Cause:   fmt.Errorf("%w: %s", ErrExternalSchemaRef, ref),
		}
	}

	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(defaultDraft)
	loader := &refLoader{}
	compiler.UseLoader(loader)
	const schemaURL = "inmem:///schema.json"
	if err := compiler.AddResource(schemaURL, schemaRaw); err != nil {
		return nil, &JsonValidationError{
			Message: "validation failed: adding schema resource",
			Cause:   err,
		}
	}
	sch, err := compiler.Compile(schemaURL)
	if err != nil {
		if loader.rejected != "" {
			// The compiler flattens the loader's error, so restore the sentinel.
			err = fmt.Errorf("%w: %s: %w", ErrExternalSchemaRef, loader.rejected, err)
		}
		return nil, &JsonValidationError{
			Message: "validation failed: compiling schema",
			Cause:   err,
		}
	}
	return sch, nil
}

// ValidateObject checks the payload of a JsonDataWithSchema wrapper, or the
// value of a JsonSchemaProvider, against its schema, as Java's validate(Object)
// does (JsonSerializer.java:182-186). It runs the checks of Serialize.
//
// Parameters:
//
//	data: A *JsonDataWithSchema wrapper object or a JsonSchemaProvider
//
// Returns:
//
//	error: Any validation error, nil if valid
func (j *JsonSerializer) ValidateObject(data interface{}) error {
	if data == nil {
		return &JsonValidationError{
			Message: "data cannot be nil",
			Cause:   ErrNilData,
		}
	}

	if provider, isProvider, isNil := providerValue(data); isProvider {
		if isNil {
			return &JsonValidationError{Message: "data cannot be nil", Cause: ErrNilData}
		}
		return j.validateProvided(provider)
	}

	// Runtime validation: ensure data is JsonDataWithSchema wrapper
	wrapper, ok := data.(*JsonDataWithSchema)
	if !ok {
		return &JsonValidationError{
			Message: fmt.Sprintf("JSON serializer only accepts JsonDataWithSchema wrapper objects, got %T", data),
			Cause:   ErrInvalidJsonData,
		}
	}
	if wrapper == nil {
		return &JsonValidationError{
			Message: "data cannot be nil",
			Cause:   ErrNilData,
		}
	}

	// Validate schema is not empty
	schema := wrapper.Schema()
	if strings.TrimSpace(schema) == "" {
		return &JsonValidationError{
			Message: "JsonDataWithSchema contains empty schema",
			Cause:   ErrInvalidSchema,
		}
	}

	// Validate schema is valid JSON
	text, err := j.javaText(schema)
	if err != nil {
		return &JsonValidationError{
			Message: "JsonDataWithSchema contains invalid JSON schema",
			Cause:   err,
		}
	}

	// Java reads an empty payload as a missing node and rejects it
	// (JsonValidator.java:68-70).
	payload := wrapper.Payload()
	if payload == "" {
		return &JsonValidationError{Message: "payload is empty", Cause: ErrEmptyPayload}
	}
	doc, err := jsonschema.UnmarshalJSON(strings.NewReader(payload))
	if err != nil {
		return &JsonValidationError{
			Message: "JsonDataWithSchema payload is not valid JSON",
			Cause:   err,
		}
	}
	return j.validateDocument(text, doc)
}

// SetAdditionalSchemaInfo sets additional schema information in the schema object.
// For JSON, this includes metadata about the JsonDataWithSchema wrapper.
//
// Parameters:
//
//	data: Must be a *JsonDataWithSchema wrapper object
//	schema: The schema object to update
//
// Returns:
//
//	error: Any error that occurred during schema update
func (j *JsonSerializer) SetAdditionalSchemaInfo(data interface{}, schema *gsrcore.Schema) error {
	if data == nil {
		return &JsonSerializationError{
			Message: "data cannot be nil",
			Cause:   ErrNilData,
		}
	}

	if schema == nil {
		return &JsonSerializationError{
			Message: "schema cannot be nil",
			Cause:   fmt.Errorf("schema is nil"),
		}
	}

	if _, isProvider, isNil := providerValue(data); isProvider {
		if isNil {
			return &JsonSerializationError{Message: "data cannot be nil", Cause: ErrNilData}
		}
		schema.AdditionalInfo = "JsonSchemaProvider"
		if schema.DataFormat == "" {
			schema.DataFormat = "JSON"
		}
		return nil
	}

	// Runtime validation: ensure data is JsonDataWithSchema wrapper
	wrapper, ok := data.(*JsonDataWithSchema)
	if !ok {
		return &JsonSerializationError{
			Message: fmt.Sprintf("JSON serializer only accepts JsonDataWithSchema wrapper objects, got %T", data),
			Cause:   ErrInvalidJsonData,
		}
	}
	if wrapper == nil {
		return &JsonSerializationError{
			Message: "data cannot be nil",
			Cause:   ErrNilData,
		}
	}

	// Set additional info for JSON data with schema
	schema.AdditionalInfo = "JsonDataWithSchema"

	// Ensure DataFormat is set correctly
	if schema.DataFormat == "" {
		schema.DataFormat = "JSON"
	}

	return nil
}
