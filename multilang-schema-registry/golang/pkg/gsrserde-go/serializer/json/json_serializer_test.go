package json

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// Schemas and payloads that several tests share.
const (
	nameSchema = `{"type": "object", "properties": {"name": {"type": "string"}}}`
	// javaNameSchema is the text that the Java client registers for nameSchema.
	javaNameSchema = `{"type":"object","properties":{"name":{"type":"string"}}}`
	namePayload    = `{"name": "x"}`
)

func mustNewJsonSerializer(t testing.TB, config *common.Configuration) *JsonSerializer {
	t.Helper()
	return testkit.MustNew(t, NewJsonSerializer, config)
}

// wrap builds a wrapper without the constructor check, so that rows can hold
// the schemas and payloads the constructor rejects.
func wrap(schema, payload string) *JsonDataWithSchema {
	return newJsonDataWithSchema(schema, payload)
}

// knownDeviation maps a leaf name to the reason its Java outcome is not met.
// The leaf asserts today's outcome, so a fix fails it and removes the entry.
var knownDeviation = map[string]string{
	// A reference that no draft reads, or that Java never loads, is refused by the scan.
	"TestExternalRefGrid/keyword=$ref/location=definition/target=http/draft=06":                            refDefinitionUnloaded,
	"TestExternalRefGrid/keyword=$dynamicRef/location=property/target=file/draft=06":                       refKeywordUnknown,
	"TestExternalRefGrid/keyword=$dynamicRef/location=allOf/target=relative/draft=07":                      refKeywordUnknown,
	"TestExternalRefGrid/keyword=$dynamicRef/location=definition/target=https/draft=absent":                refKeywordUnknown,
	"TestExternalRefGrid/keyword=$recursiveRef/location=property/target=http/draft=04":                     refKeywordUnknown,
	"TestExternalRefGrid/keyword=$recursiveRef/location=allOf/target=https/draft=06":                       refKeywordUnknown,
	"TestExternalRefGrid/keyword=$dynamicRef/location=allOf/target=http/draft=2019-09":                     refKeywordUnknown,
	"TestExternalRefGrid/keyword=$recursiveRef/location=definition/target=file/draft=07":                   refKeywordUnknown,
	"TestExternalRefGrid/keyword=$recursiveRef/location=definition/target=bundled-metaschema/draft=absent": refKeywordUnknown,
	"TestExternalRefGrid/keyword=$dynamicRef/location=definition/target=relative/draft=04":                 refKeywordUnknown,
	"TestExternalRefGrid/keyword=$recursiveRef/location=definition/target=file/draft=2020-12":              refKeywordUnknown,

	// The scan reads every keyword, so a reference in data is refused.
	"TestExternalRefPositions/data=const":           refInDataIgnored,
	"TestExternalRefPositions/data=enum":            refInDataIgnored,
	"TestExternalRefPositions/data=examples":        refInDataIgnored,
	"TestExternalRefPositions/data=default":         refInDataIgnored,
	"TestExternalRefPositions/data=unknown-keyword": refInDataIgnored,

	// The scan follows the keywords of every draft, so a reference below an unknown keyword is refused.
	"TestExternalRefDraftPositions/draft=absent/location=if/ref=http":               refPositionUnknown,
	"TestExternalRefDraftPositions/draft=absent/location=contains/ref=http":         refPositionUnknown,
	"TestExternalRefDraftPositions/draft=absent/location=propertyNames/ref=http":    refPositionUnknown,
	"TestExternalRefDraftPositions/draft=absent/location=$defs/ref=http":            refPositionUnknown,
	"TestExternalRefDraftPositions/draft=absent/location=dependentSchemas/ref=http": refPositionUnknown,
	"TestExternalRefDraftPositions/draft=absent/location=prefixItems/ref=http":      refPositionUnknown,
	"TestExternalRefDraftPositions/draft=04/location=if/ref=http":                   refPositionUnknown,
	"TestExternalRefDraftPositions/draft=04/location=contains/ref=http":             refPositionUnknown,
	"TestExternalRefDraftPositions/draft=04/location=propertyNames/ref=http":        refPositionUnknown,
	"TestExternalRefDraftPositions/draft=04/location=$defs/ref=http":                refPositionUnknown,
	"TestExternalRefDraftPositions/draft=04/location=dependentSchemas/ref=http":     refPositionUnknown,
	"TestExternalRefDraftPositions/draft=04/location=prefixItems/ref=http":          refPositionUnknown,
	"TestExternalRefDraftPositions/draft=06/location=if/ref=http":                   refPositionUnknown,
	"TestExternalRefDraftPositions/draft=06/location=$defs/ref=http":                refPositionUnknown,
	"TestExternalRefDraftPositions/draft=06/location=dependentSchemas/ref=http":     refPositionUnknown,
	"TestExternalRefDraftPositions/draft=06/location=prefixItems/ref=http":          refPositionUnknown,
	"TestExternalRefDraftPositions/draft=07/location=$defs/ref=http":                refPositionUnknown,
	"TestExternalRefDraftPositions/draft=07/location=dependentSchemas/ref=http":     refPositionUnknown,
	"TestExternalRefDraftPositions/draft=07/location=prefixItems/ref=http":          refPositionUnknown,
	"TestExternalRefDraftPositions/draft=2019-09/location=prefixItems/ref=http":     refPositionUnknown,
}

const (
	refPositionUnknown    = "The draft does not know the keyword that holds the reference, so the reference is not in a schema position and is ignored. Java loads drafts 4, 6 and 7 the same way (JsonValidator.java:42 passes the schema to SchemaLoader.load). The scan refuses it."
	refInDataIgnored      = "Java loads keywords only (JsonValidator.java:42), so a $ref inside const, enum, examples, default or an unknown keyword is data. The scan refuses it."
	refKeywordUnknown     = "The draft does not read the keyword, so it is unknown and ignored. Java ignores $dynamicRef and $recursiveRef in drafts 4, 6 and 7 (JsonValidator.java:42 loads with SchemaLoader.load). The scan refuses it in every draft."
	refDefinitionUnloaded = "Java loads an entry of definitions only when a reference points at it, so an external reference inside an unreferenced entry is never fetched or refused. The scan refuses it."
)

// requirePinned fails unless knownDeviation holds n cells under the running
// test, so that no entry outlives its cell and no cell lacks its entry.
func requirePinned(t *testing.T, n int) {
	t.Helper()
	got := 0
	for cell := range knownDeviation {
		if strings.HasPrefix(cell, t.Name()+"/") {
			got++
		}
	}
	assert.Equal(t, n, got, "knownDeviation entries under %s", t.Name())
}

// pinned says whether the running leaf has a knownDeviation entry.
func pinned(t *testing.T) bool {
	t.Helper()
	_, ok := knownDeviation[t.Name()]
	return ok
}

func TestNewJsonSerializer(t *testing.T) {
	t.Run("ValidConfiguration", func(t *testing.T) {
		config := &common.Configuration{}
		serializer := mustNewJsonSerializer(t, config)
		assert.NotNil(t, serializer)
		assert.Equal(t, config, serializer.config)
	})

	t.Run("NilConfiguration", func(t *testing.T) {
		serializer, err := NewJsonSerializer(nil)
		assert.Nil(t, serializer)
		assert.ErrorIs(t, err, common.ErrNilConfig)
	})
}

// guardInput is a value that the wrapper methods refuse. class names the
// refusal: nil data, a value of the wrong type, or a wrapper with a blank
// schema. is is the sentinel that every method must carry for it.
type guardInput struct {
	name, class, got string
	data             any
	is               error
}

var guardInputs = []guardInput{
	{"data=nil", "nil", "", nil, ErrNilData},
	{"data=typed-nil", "nil", "", (*JsonDataWithSchema)(nil), ErrNilData},
	{"data=string", "type", "string", "text", ErrInvalidJsonData},
	{"data=struct", "type", "struct", struct{ Name string }{"x"}, ErrInvalidJsonData},
	{"data=wrapper-value", "type", "json.JsonDataWithSchema", *wrap(nameSchema, namePayload), ErrInvalidJsonData},
	{"data=schema-empty", "schema", "", wrap("", namePayload), ErrInvalidSchema},
	{"data=schema-whitespace", "schema", "", wrap("  \t\n", namePayload), ErrInvalidSchema},
}

// guardMethod is one wrapper method with the text of its refusals by class.
// validation says the error is a JsonValidationError. Otherwise it is a
// JsonSerializationError. generation says the error also carries
// ErrSchemaGeneration. nested says a blank schema is a JsonValidationError
// inside the error.
type guardMethod struct {
	name       string
	call       func(s *JsonSerializer, data any) (any, error)
	validation bool
	generation bool
	nested     bool
	prefix     string
	texts      map[string]string
}

var guardMethods = []guardMethod{
	{name: "Serialize", prefix: "JSON serialization error", nested: true,
		call:  func(s *JsonSerializer, d any) (any, error) { return s.Serialize(d) },
		texts: map[string]string{"nil": "cannot serialize nil data", "schema": "wrapper validation failed"}},
	{name: "GetSchemaDefinition", prefix: "JSON serialization error", generation: true,
		call:  func(s *JsonSerializer, d any) (any, error) { return s.GetSchemaDefinition(d) },
		texts: map[string]string{"nil": "cannot get schema from nil data", "schema": "wrapper contains empty schema"}},
	{name: "ValidateObject", prefix: "JSON validation error", validation: true,
		call:  func(s *JsonSerializer, d any) (any, error) { return nil, s.ValidateObject(d) },
		texts: map[string]string{"nil": "data cannot be nil", "schema": "JsonDataWithSchema contains empty schema"}},
}

const wrongTypeText = "JSON serializer only accepts JsonDataWithSchema wrapper objects"

// Every method refuses every guard input with its own error type, the
// sentinel of the class and a text that names the cause.
func TestWrapperGuardGrid(t *testing.T) {
	for _, m := range guardMethods {
		for _, in := range guardInputs {
			t.Run("method="+m.name+"/"+in.name, func(t *testing.T) {
				s := mustNewJsonSerializer(t, &common.Configuration{})
				text := m.texts[in.class]
				if in.class == "type" {
					text = wrongTypeText
				}

				res, err := m.call(s, in.data)

				require.Error(t, err)
				assert.Zero(t, res, "no result with an error")
				assert.ErrorIs(t, err, in.is)
				assert.ErrorIs(t, err, gsrcore.ErrGSR)
				assert.Contains(t, err.Error(), text)
				assert.Contains(t, err.Error(), m.prefix)
				assert.NotNil(t, errors.Unwrap(err))
				if in.got != "" {
					assert.Contains(t, err.Error(), "got "+in.got, "the message names the type")
				}
				if m.validation {
					var valErr *JsonValidationError
					assert.ErrorAs(t, err, &valErr)
					assert.NotErrorIs(t, err, ErrSerialization)
				} else {
					var serErr *JsonSerializationError
					assert.ErrorAs(t, err, &serErr)
					assert.ErrorIs(t, err, ErrSerialization)
				}
				if m.generation {
					assert.ErrorIs(t, err, ErrSchemaGeneration)
				}
				if m.nested && in.class == "schema" {
					var valErr *JsonValidationError
					assert.ErrorAs(t, err, &valErr, "a blank schema is a validation error inside the serialization error")
				}
			})
		}
	}
}

// SetAdditionalSchemaInfo reads the type and nilness of data, never the
// schema text, so a wrapper with a blank schema is accepted. A nil schema
// argument is refused. When both are wrong, the error names one of them.
func TestSetAdditionalSchemaInfoGuardGrid(t *testing.T) {
	for _, in := range guardInputs {
		for _, nilSchema := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/schema-arg-nil=%t", in.name, nilSchema), func(t *testing.T) {
				s := mustNewJsonSerializer(t, &common.Configuration{})
				schema := &gsrcore.Schema{SchemaName: "n", SchemaDefinition: "d"}
				var arg *gsrcore.Schema
				if !nilSchema {
					arg = schema
				}

				err := s.SetAdditionalSchemaInfo(in.data, arg)

				if in.class == "schema" && !nilSchema {
					require.NoError(t, err, "the schema text is never read")
					assert.Equal(t, "JsonDataWithSchema", schema.AdditionalInfo)
					assert.Equal(t, "JSON", schema.DataFormat)
					return
				}
				require.Error(t, err)
				var serErr *JsonSerializationError
				assert.ErrorAs(t, err, &serErr)
				assert.ErrorIs(t, err, gsrcore.ErrGSR)
				assert.Equal(t, gsrcore.Schema{SchemaName: "n", SchemaDefinition: "d"}, *schema, "no field changes on an error")
				switch {
				case in.data == nil:
					assert.ErrorIs(t, err, ErrNilData, "the data error is checked first")
				case nilSchema:
					assert.True(t, errors.Is(err, in.is) || strings.Contains(err.Error(), "schema cannot be nil"), "%v", err)
				case in.class == "type":
					assert.ErrorIs(t, err, ErrInvalidJsonData)
					assert.Contains(t, err.Error(), wrongTypeText)
				default:
					assert.ErrorIs(t, err, ErrNilData)
				}
			})
		}
	}
}

// A schema and a payload are each one value of their dimension.
type matrixSchema struct{ name, text string }

type matrixPayload struct{ name, text string }

var matrixSchemas = []matrixSchema{
	{"S=valid", nameSchema},
	{"S=empty", ""},
	{"S=blank", "  \t\n"},
	{"S=malformed", `{"type":`},
	{"S=compile-invalid", `{"type":"invalid"}`},
}

var matrixPayloads = []matrixPayload{
	{"P=matches", `{"name":"x"}`},
	{"P=violates", `{"name":5}`},
	{"P=empty", ""},
	{"P=malformed", `{"name":`},
	{"P=trailing", `{"name":"x"} x`},
}

// matrixEntries are the three ways to ask whether a payload fits a schema.
var matrixEntries = []struct {
	name string
	call func(s *JsonSerializer, schema, payload string) ([]byte, error)
}{
	{"Serialize", func(s *JsonSerializer, schema, payload string) ([]byte, error) {
		return s.Serialize(wrap(schema, payload))
	}},
	{"Validate", func(s *JsonSerializer, schema, payload string) ([]byte, error) {
		return nil, s.Validate(schema, []byte(payload))
	}},
	{"ValidateObject", func(s *JsonSerializer, schema, payload string) ([]byte, error) {
		return nil, s.ValidateObject(wrap(schema, payload))
	}},
}

// result is the outcome of one entry point for one cell.
type result string

const (
	resOK              result = "ok"
	resViolation       result = "violation"
	resEmptyPayload    result = "empty-payload"
	resPayloadSyntax   result = "payload-syntax"
	resSchemaBlank     result = "schema-blank"
	resSchemaMalformed result = "schema-malformed"
	resSchemaCompile   result = "schema-compile"
)

// resultShape holds what an error of a result carries. text is a part of the
// message for Serialize, Validate and ValidateObject, and empty means any.
// is is the sentinel that the error matches.
var resultShape = map[result]struct {
	text [3]string
	is   error
}{
	resViolation:       {[3]string{"payload validation against schema failed", "validation errors", ""}, ErrValidation},
	resEmptyPayload:    {[3]string{"payload is empty", "data cannot be empty", ""}, ErrEmptyPayload},
	resPayloadSyntax:   {[3]string{"payload is not valid JSON", "parsing document", "payload is not valid JSON"}, nil},
	resSchemaBlank:     {[3]string{"wrapper validation failed", "schema definition cannot be empty", "contains empty schema"}, ErrInvalidSchema},
	resSchemaMalformed: {[3]string{"invalid schema JSON", "invalid schema JSON", "contains invalid JSON schema"}, ErrInvalidSchema},
	resSchemaCompile:   {[3]string{"compiling schema", "compiling schema", ""}, nil},
}

// matrixWant is the outcome of each cell for Serialize, Validate and
// ValidateObject. In every entry point, Java and Go reject a payload that
// breaks the schema, an empty payload and a schema that does not compile.
var matrixWant = map[string][3]result{
	"S=valid/P=matches":   {resOK, resOK, resOK},
	"S=valid/P=violates":  {resViolation, resViolation, resViolation},
	"S=valid/P=empty":     {resEmptyPayload, resEmptyPayload, resEmptyPayload},
	"S=valid/P=malformed": {resPayloadSyntax, resPayloadSyntax, resPayloadSyntax},
	"S=valid/P=trailing":  {resPayloadSyntax, resPayloadSyntax, resPayloadSyntax},

	"S=empty/P=matches":   {resSchemaBlank, resSchemaBlank, resSchemaBlank},
	"S=empty/P=violates":  {resSchemaBlank, resSchemaBlank, resSchemaBlank},
	"S=empty/P=empty":     {resSchemaBlank, resEmptyPayload, resSchemaBlank},
	"S=empty/P=malformed": {resSchemaBlank, resSchemaBlank, resSchemaBlank},
	"S=empty/P=trailing":  {resSchemaBlank, resSchemaBlank, resSchemaBlank},

	"S=blank/P=matches":   {resSchemaBlank, resSchemaBlank, resSchemaBlank},
	"S=blank/P=violates":  {resSchemaBlank, resSchemaBlank, resSchemaBlank},
	"S=blank/P=empty":     {resSchemaBlank, resEmptyPayload, resSchemaBlank},
	"S=blank/P=malformed": {resSchemaBlank, resSchemaBlank, resSchemaBlank},
	"S=blank/P=trailing":  {resSchemaBlank, resSchemaBlank, resSchemaBlank},

	"S=malformed/P=matches":   {resSchemaMalformed, resSchemaMalformed, resSchemaMalformed},
	"S=malformed/P=violates":  {resSchemaMalformed, resSchemaMalformed, resSchemaMalformed},
	"S=malformed/P=empty":     {resEmptyPayload, resEmptyPayload, resSchemaMalformed},
	"S=malformed/P=malformed": {resPayloadSyntax, resPayloadSyntax, resSchemaMalformed},
	"S=malformed/P=trailing":  {resPayloadSyntax, resPayloadSyntax, resSchemaMalformed},

	"S=compile-invalid/P=matches":   {resSchemaCompile, resSchemaCompile, resSchemaCompile},
	"S=compile-invalid/P=violates":  {resSchemaCompile, resSchemaCompile, resSchemaCompile},
	"S=compile-invalid/P=empty":     {resEmptyPayload, resEmptyPayload, resEmptyPayload},
	"S=compile-invalid/P=malformed": {resPayloadSyntax, resPayloadSyntax, resPayloadSyntax},
	"S=compile-invalid/P=trailing":  {resPayloadSyntax, resPayloadSyntax, resPayloadSyntax},
}

// The schema by payload matrix. Each leaf is one cell and one entry point with
// its own serializer, and it asserts the outcome that matrixWant holds for the
// cell. ErrValidation marks a well-formed payload that a valid schema rejects
// and nothing else.
func TestSchemaPayloadMatrix(t *testing.T) {
	for _, sc := range matrixSchemas {
		for _, pl := range matrixPayloads {
			t.Run(sc.name+"/"+pl.name, func(t *testing.T) {
				for i, entry := range matrixEntries {
					t.Run("entry="+entry.name, func(t *testing.T) {
						want := matrixWant[sc.name+"/"+pl.name][i]
						if pinned(t) {
							require.NotEqual(t, resOK, want, "a pinned cell must differ from today's success")
							want = resOK
						}
						s := mustNewJsonSerializer(t, &common.Configuration{})

						out, err := entry.call(s, sc.text, pl.text)

						if want == resOK {
							assert.NoError(t, err)
							if entry.name == "Serialize" {
								assert.Equal(t, pl.text, string(out), "the payload is written as given")
							}
							return
						}
						require.Error(t, err)
						assert.Nil(t, out)
						assert.ErrorIs(t, err, gsrcore.ErrGSR)
						assert.NotNil(t, errors.Unwrap(err))
						if entry.name == "Serialize" {
							var serErr *JsonSerializationError
							assert.ErrorAs(t, err, &serErr)
							assert.Contains(t, err.Error(), "JSON serialization error")
						} else {
							var valErr *JsonValidationError
							assert.ErrorAs(t, err, &valErr)
							assert.Contains(t, err.Error(), "JSON validation error")
						}
						shape := resultShape[want]
						assert.Contains(t, err.Error(), shape.text[i])
						if shape.is != nil {
							assert.ErrorIs(t, err, shape.is)
						}
						assert.Equal(t, want == resViolation, errors.Is(err, ErrValidation), "ErrValidation only for a rejected payload")
					})
				}
			})
		}
	}
	requirePinned(t, 0)
}

// A number that float64 cannot hold is still a JSON number. Java reads
// numbers exactly, so every entry point accepts these payloads.
func TestPayloadNumberLiterals(t *testing.T) {
	for _, literal := range []string{"1e999", "-1E400", "9007199254740993", "30.0", "0.1"} {
		for _, entry := range matrixEntries {
			t.Run("n="+literal+"/entry="+entry.name, func(t *testing.T) {
				s := mustNewJsonSerializer(t, &common.Configuration{})

				_, err := entry.call(s, `{"type":"object"}`, `{"n":`+literal+`}`)

				assert.NoError(t, err)
			})
		}
	}
	requirePinned(t, 0)
}

func TestGetSchemaDefinition_Wrapper(t *testing.T) {
	tests := []struct {
		name, schema, want string
	}{
		// The Java client registers the compact text of the schema.
		{"schema=spaced", nameSchema, javaNameSchema},
		{"schema=malformed", `{"type": "object", "properties":}`, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := mustNewJsonSerializer(t, &common.Configuration{})

			got, err := s.GetSchemaDefinition(wrap(tt.schema, namePayload))

			if tt.want == "" {
				require.Error(t, err)
				assert.Empty(t, got)
				assert.Contains(t, err.Error(), "wrapper contains invalid JSON schema")
				assert.ErrorIs(t, err, ErrSchemaGeneration)
				assert.ErrorIs(t, err, ErrInvalidSchema)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// A schema with nested objects, arrays, formats and patterns accepts a
// matching payload as written, and rejects a payload that breaks a bound.
func TestSerialize_RealisticSchemas(t *testing.T) {
	const schema = `{
		"$schema": "http://json-schema.org/draft-07/schema#",
		"type": "object",
		"properties": {
			"user": {"type": "object", "properties": {"name": {"type": "string"}, "age": {"type": "integer", "minimum": 0},
				"email": {"type": "string", "format": "email"}}, "required": ["name", "email"]},
			"addresses": {"type": "array", "items": {"type": "object", "required": ["street", "city"],
				"properties": {"street": {"type": "string"}, "city": {"type": "string"}, "zipCode": {"type": "string", "pattern": "^[0-9]{5}$"}}}}
		},
		"required": ["user"]
	}`
	tests := []struct {
		name, payload string
		wantErr       bool
	}{
		{"payload=nested", `{"user": {"name": "John", "age": 30, "email": "j@example.com"},
			"addresses": [{"street": "1 Main St", "city": "Anytown", "zipCode": "12345"}, {"street": "2 Oak Ave", "city": "Other"}]}`, false},
		{"payload=negative-age", `{"user": {"name": "John", "age": -5, "email": "j@example.com"}}`, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := mustNewJsonSerializer(t, &common.Configuration{})

			result, err := s.Serialize(wrap(schema, tt.payload))

			if tt.wantErr {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "payload validation against schema failed")
				return
			}
			require.NoError(t, err)
			assert.JSONEq(t, tt.payload, string(result))
		})
	}
}

// SetAdditionalSchemaInfo always sets the additional info. It keeps a data
// format that is already set and fills an empty one with JSON.
func TestSetAdditionalSchemaInfoOverwriteGrid(t *testing.T) {
	holders := []struct {
		name, info string
		data       any
	}{
		{"holder=wrapper", "JsonDataWithSchema", wrap(nameSchema, namePayload)},
		{"holder=provider", "JsonSchemaProvider", textProvider{nameSchema}},
	}
	for _, h := range holders {
		for _, format := range []string{"", "JSON", "AVRO"} {
			for _, info := range []string{"", "stale"} {
				t.Run(fmt.Sprintf("%s/format=%s/info=%s", h.name, format, info), func(t *testing.T) {
					s := mustNewJsonSerializer(t, &common.Configuration{})
					schema := &gsrcore.Schema{DataFormat: format, AdditionalInfo: info}

					err := s.SetAdditionalSchemaInfo(h.data, schema)

					require.NoError(t, err)
					assert.Equal(t, h.info, schema.AdditionalInfo)
					wantFormat := format
					if format == "" {
						wantFormat = "JSON"
					}
					assert.Equal(t, wantFormat, schema.DataFormat, "a set format is kept")
				})
			}
		}
	}
}

func TestJsonSerializer_ConcurrentAccess(t *testing.T) {
	config := &common.Configuration{}
	serializer := mustNewJsonSerializer(t, config)

	schema := `{"type": "object", "properties": {"id": {"type": "integer"}}}`

	// Test concurrent access to serializer
	const numGoroutines = 10
	done := make(chan bool, numGoroutines)

	for i := 0; i < numGoroutines; i++ {
		go func(id int) {
			defer func() { done <- true }()

			payload := fmt.Sprintf(`{"id": %d}`, id)
			wrapper, err := NewJsonDataWithSchema(schema, payload)
			if err != nil {
				t.Errorf("Failed to create wrapper: %v", err)
				return
			}

			result, err := serializer.Serialize(wrapper)
			if err != nil {
				t.Errorf("Failed to serialize: %v", err)
				return
			}

			assert.JSONEq(t, payload, string(result))
		}(i)
	}

	// Wait for all goroutines to complete
	for i := 0; i < numGoroutines; i++ {
		<-done
	}
}
