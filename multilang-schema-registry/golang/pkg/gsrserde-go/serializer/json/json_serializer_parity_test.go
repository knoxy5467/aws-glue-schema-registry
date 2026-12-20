package json

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/pairwise"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

// countingServer answers every request with a string schema and counts them.
func countingServer(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte(`{"type": "string"}`))
	}))
	t.Cleanup(server.Close)
	return server, &requests
}

var (
	refKeywordsUnderTest = []string{"$ref", "$dynamicRef", "$recursiveRef"}
	refLocations         = []struct{ name, format string }{
		{"location=property", `{"type":"object","properties":{"name":{%s}}}`},
		{"location=allOf", `{"allOf":[{%s}]}`},
		{"location=definition", `{"definitions":{"d":{%s}}}`},
	}
	refTargets = []string{"target=relative", "target=file", "target=http", "target=https", "target=bundled-metaschema"}
	refDrafts  = []struct{ name, uri, effective string }{
		{"draft=absent", "", "04"},
		{"draft=04", "http://json-schema.org/draft-04/schema#", "04"},
		{"draft=06", "http://json-schema.org/draft-06/schema#", "06"},
		{"draft=07", "http://json-schema.org/draft-07/schema#", "07"},
		{"draft=2019-09", "https://json-schema.org/draft/2019-09/schema", "2019"},
		{"draft=2020-12", "https://json-schema.org/draft/2020-12/schema", "2020"},
	}
	// refReadIn lists, for each reference keyword, the drafts that read it.
	// In the others the keyword is unknown and ignored.
	refReadIn = map[string][]string{
		"$ref":          {"04", "06", "07", "2019", "2020"},
		"$dynamicRef":   {"2020"},
		"$recursiveRef": {"2019"},
	}
)

// refTargetURL returns the reference for a target. The http target is a
// server that must not be called.
func refTargetURL(target, serverURL string) string {
	return map[string]string{
		"target=relative":           "other.json",
		"target=file":               "file:///etc/hostname",
		"target=http":               serverURL + "/schema.json",
		"target=https":              "https://127.0.0.1:1/schema.json",
		"target=bundled-metaschema": "https://json-schema.org/draft/2020-12/schema",
	}[target]
}

// javaLoadsDraft says that Java loads a schema of the draft. The Java loader
// knows drafts 4, 6 and 7. It fails with "could not determine version" for
// the two newer ones, so those cells have no Java outcome.
func javaLoadsDraft(effective string) bool {
	return effective == "04" || effective == "06" || effective == "07"
}

// The reference grid is a pairwise cover of keyword, location, target and
// draft. A reference that leaves the document is refused with
// ErrExternalSchemaRef when the draft reads the keyword and the location is
// loaded. No request is sent. Otherwise the reference is ignored. Java ignores
// a keyword that the draft does not know, and it never loads an entry of
// definitions that nothing references. Today every such cell is refused, so
// knownDeviation names them.
func TestExternalRefGrid(t *testing.T) {
	deviating := 0
	for _, row := range pairwise.Generate(len(refKeywordsUnderTest), len(refLocations), len(refTargets), len(refDrafts)) {
		keyword, location, target, draft := refKeywordsUnderTest[row[0]], refLocations[row[1]], refTargets[row[2]], refDrafts[row[3]]
		read := false
		for _, effective := range refReadIn[keyword] {
			read = read || effective == draft.effective
		}
		refused := read && !(javaLoadsDraft(draft.effective) && location.name == "location=definition")
		if !refused {
			deviating++
		}
		t.Run(fmt.Sprintf("keyword=%s/%s/%s/%s", keyword, location.name, target, draft.name), func(t *testing.T) {
			if pinned(t) {
				require.False(t, refused, "a pinned cell must differ from today's refusal")
				refused = true
			}
			for _, entry := range serializeAndValidate {
				t.Run("entry="+entry.name, func(t *testing.T) {
					s := mustNewJsonSerializer(t, &common.Configuration{})
					server, requests := countingServer(t)
					member := fmt.Sprintf(`%q:%q`, keyword, refTargetURL(target, server.URL))
					schema := fmt.Sprintf(location.format, member)
					if draft.uri != "" {
						schema = `{"$schema":"` + draft.uri + `",` + schema[1:]
					}

					_, err := entry.call(s, schema, `{}`)

					if refused {
						require.Error(t, err)
						assert.ErrorIs(t, err, ErrExternalSchemaRef)
						assert.NotErrorIs(t, err, ErrValidation)
					} else {
						assert.NoError(t, err, "the reference is ignored")
					}
					assert.Zero(t, requests.Load(), "no reference is fetched")
				})
			}
		})
	}
	requirePinned(t, deviating)
}

// References that stay in the document resolve. A reference in a place that is
// not a schema is data, and Java reads it as data. Today the scan refuses it,
// and knownDeviation names those rows. A name that looks like a keyword is a name.
func TestExternalRefPositions(t *testing.T) {
	const ref = `{"$ref":"a.json"}`
	tests := []struct {
		name, schema, payload string
		is                    error
	}{
		{"internal=definitions", `{"definitions":{"s":{"type":"string"}},"properties":{"a":{"$ref":"#/definitions/s"}}}`, `{"a":5}`, ErrValidation},
		{"internal=self", `{"properties":{"a":{"$ref":"#"}}}`, `{"a":{"a":{}}}`, nil},
		{"internal=defs-2019", `{"$schema":"https://json-schema.org/draft/2019-09/schema","$defs":{"s":{"type":"string"}},"properties":{"a":{"$ref":"#/$defs/s"}}}`, `{"a":5}`, ErrValidation},
		{"internal=defs-2020", `{"$schema":"https://json-schema.org/draft/2020-12/schema","$defs":{"s":{"type":"string"}},"properties":{"a":{"$ref":"#/$defs/s"}}}`, `{"a":5}`, ErrValidation},
		{"data=const", `{"const":` + ref + `}`, ref, nil},
		{"data=enum", `{"enum":[` + ref + `]}`, ref, nil},
		{"data=examples", `{"type":"object","examples":[` + ref + `]}`, `{}`, nil},
		{"data=default", `{"type":"object","default":` + ref + `}`, `{}`, nil},
		{"data=unknown-keyword", `{"type":"object","x-meta":` + ref + `}`, `{}`, nil},
		{"name=property-called-$ref", `{"type":"object","properties":{"$ref":{"type":"string"}}}`, `{}`, nil},
		{"name=property-called-const", `{"properties":{"const":` + ref + `}}`, `{}`, ErrExternalSchemaRef},
		{"schema=custom-meta-schema-url", `{"$schema":"SERVER/meta","type":"object"}`, `{}`, ErrExternalSchemaRef},
		{"schema=ref-is-not-a-string", `{"properties":{"a":{"$ref":5}}}`, `{}`, errNotCompilable},
	}
	data := 0
	for _, tt := range tests {
		if strings.HasPrefix(tt.name, "data=") {
			data++
		}
		t.Run(tt.name, func(t *testing.T) {
			is := tt.is
			if pinned(t) {
				require.Nil(t, is, "a pinned cell must differ from today's refusal")
				is = ErrExternalSchemaRef
			}
			for _, entry := range serializeAndValidate {
				t.Run("entry="+entry.name, func(t *testing.T) {
					s := mustNewJsonSerializer(t, &common.Configuration{})
					server, requests := countingServer(t)

					_, err := entry.call(s, strings.ReplaceAll(tt.schema, "SERVER", server.URL), tt.payload)

					assert.Zero(t, requests.Load(), "no reference is fetched")
					switch is {
					case nil:
						assert.NoError(t, err)
					case errNotCompilable:
						require.Error(t, err)
						assert.NotErrorIs(t, err, ErrExternalSchemaRef)
						assert.NotErrorIs(t, err, ErrValidation)
					default:
						require.Error(t, err)
						assert.ErrorIs(t, err, is)
					}
				})
			}
		})
	}
	requirePinned(t, data)
}

// positionKnownIn lists, for each keyword that holds a schema, the drafts
// that know it. Below a keyword that the draft does not know, a reference is
// not in a schema position, and it is ignored.
var positionKnownIn = map[string][]string{
	"if":               {"07", "2019", "2020"},
	"contains":         {"06", "07", "2019", "2020"},
	"propertyNames":    {"06", "07", "2019", "2020"},
	"$defs":            {"2019", "2020"},
	"dependentSchemas": {"2019", "2020"},
	"prefixItems":      {"2020"},
}

var positionShapes = []struct{ name, format string }{
	{"location=if", `{"if":{"$ref":%q}}`},
	{"location=contains", `{"contains":{"$ref":%q}}`},
	{"location=propertyNames", `{"propertyNames":{"$ref":%q}}`},
	{"location=$defs", `{"$defs":{"x":{"$ref":%q}}}`},
	{"location=dependentSchemas", `{"dependentSchemas":{"x":{"$ref":%q}}}`},
	{"location=prefixItems", `{"prefixItems":[{"$ref":%q}]}`},
}

// Whether an external reference is refused depends on the draft and on the
// keyword that holds it. It is refused when the draft knows the keyword and
// ignored otherwise. A reference inside the document is accepted in every
// cell. Java ignores the unknown keyword the same way for drafts 4, 6 and 7.
// Today the scan follows every keyword of every draft, so knownDeviation
// names the cells below an unknown keyword.
func TestExternalRefDraftPositions(t *testing.T) {
	deviating := 0
	for _, draft := range refDrafts {
		for _, position := range positionShapes {
			keyword := strings.TrimPrefix(position.name, "location=")
			known := false
			for _, effective := range positionKnownIn[keyword] {
				known = known || effective == draft.effective
			}
			for _, ref := range []string{"ref=http", "ref=internal"} {
				refused := known && ref == "ref=http"
				if !refused && ref == "ref=http" {
					deviating++
				}
				t.Run(draft.name+"/"+position.name+"/"+ref, func(t *testing.T) {
					if pinned(t) {
						require.False(t, refused, "a pinned cell must differ from today's refusal")
						refused = true
					}
					for _, entry := range serializeAndValidate {
						t.Run("entry="+entry.name, func(t *testing.T) {
							s := mustNewJsonSerializer(t, &common.Configuration{})
							server, requests := countingServer(t)
							target := "#"
							if ref == "ref=http" {
								target = server.URL + "/schema.json"
							}
							schema := fmt.Sprintf(position.format, target)
							if draft.uri != "" {
								schema = `{"$schema":"` + draft.uri + `",` + schema[1:]
							}

							_, err := entry.call(s, schema, `{}`)

							if refused {
								require.Error(t, err)
								assert.ErrorIs(t, err, ErrExternalSchemaRef)
							} else {
								assert.NoError(t, err)
							}
							assert.Zero(t, requests.Load(), "no reference is fetched")
						})
					}
				})
			}
		}
	}
	requirePinned(t, deviating)
}

var errNotCompilable = errors.New("the schema does not compile")

func TestJsonSerializer_PayloadWrittenVerbatim(t *testing.T) {
	s := mustNewJsonSerializer(t, &common.Configuration{})
	payload := "{\n  \"name\" :  \"John\",\n\t\"age\": 30.0\n}\n"
	wrapper, err := NewJsonDataWithSchema(`{"type": "object", "required": ["name"]}`, payload)
	require.NoError(t, err)

	out, err := s.Serialize(wrapper)
	require.NoError(t, err)
	assert.Equal(t, []byte(payload), out)
}

// Payloads in other layouts are written as given, byte for byte. A byte
// order mark is not JSON and is refused.
func TestJsonSerializer_PayloadFormatsWrittenVerbatim(t *testing.T) {
	tests := []struct {
		name, payload string
		refused       bool
	}{
		{"layout=compact", `{"name":"John","age":30}`, false},
		{"layout=pretty", "{\n    \"name\": \"John\",\n    \"age\": 30\n}", false},
		{"layout=tabs", "{\t\"name\":\t\"John\"}", false},
		{"layout=trailing-newline", "{\"name\":\"John\"}\n\n", false},
		{"layout=leading-whitespace", " \r\n {\"name\":\"John\"}", false},
		{"layout=unicode-escape", `{"name":"Jos\u00e9 \u4e16"}`, false},
		{"layout=byte-order-mark", "\ufeff{\"name\":\"John\"}", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := mustNewJsonSerializer(t, &common.Configuration{})

			out, err := s.Serialize(wrap(`{"type": "object", "required": ["name"]}`, tt.payload))

			if tt.refused {
				require.Error(t, err)
				assert.Nil(t, out)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, []byte(tt.payload), out)
		})
	}
}

func TestJsonSerializer_SchemaCompiledOnce(t *testing.T) {
	s := mustNewJsonSerializer(t, &common.Configuration{})
	var compiles int
	s.schemas.compile = func(def string) (*jsonschema.Schema, error) {
		compiles++
		return compileSchema(jsonschema.Draft4, def)
	}

	schema := `{"type": "object"}`
	for i := 0; i < 5; i++ {
		wrapper, err := NewJsonDataWithSchema(schema, `{"a": 1}`)
		require.NoError(t, err)
		_, err = s.Serialize(wrapper)
		require.NoError(t, err)
	}
	require.NoError(t, s.Validate(schema, []byte(`{"a": 1}`)))
	assert.Equal(t, 1, compiles)

	other, err := NewJsonDataWithSchema(`{"type": "object", "minProperties": 1}`, `{"a": 1}`)
	require.NoError(t, err)
	_, err = s.Serialize(other)
	require.NoError(t, err)
	assert.Equal(t, 2, compiles)
}

func TestJsonSerializer_SchemaCacheBounded(t *testing.T) {
	c := newSchemaCache(2, jsonschema.Draft4)
	for _, def := range []string{`{"type":"object"}`, `{"type":"array"}`, `{"type":"string"}`} {
		_, err := c.get(def)
		require.NoError(t, err)
	}
	assert.Equal(t, 2, c.entries.Len())
}

// A top-level className is the shape Java's POJO generator writes. The compiler
// accepts it as an unknown keyword, and payloads are still validated.
func TestJsonSerializer_SchemaWithClassNameKeyword(t *testing.T) {
	const schema = `{
		"type": "object",
		"className": "com.example.Car",
		"properties": {"make": {"type": "string"}, "wheels": {"type": "integer"}},
		"required": ["make"]
	}`
	s := mustNewJsonSerializer(t, &common.Configuration{
		GsrConfig: map[string]string{
			"jsonClassNameResolutionEnabled": "true",
			"jsonClassNameAllowlist":         "com.example.*",
		},
	})

	valid, err := NewJsonDataWithSchema(schema, `{"make": "x", "wheels": 4}`)
	require.NoError(t, err)
	out, err := s.Serialize(valid)
	require.NoError(t, err)
	assert.Equal(t, `{"make": "x", "wheels": 4}`, string(out))

	invalid, err := NewJsonDataWithSchema(schema, `{"wheels": "four"}`)
	require.NoError(t, err)
	_, err = s.Serialize(invalid)
	require.Error(t, err)
	var validation *JsonValidationError
	assert.ErrorAs(t, err, &validation)
}
