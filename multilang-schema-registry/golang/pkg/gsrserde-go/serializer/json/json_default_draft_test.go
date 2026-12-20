package json

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// Java loads a schema without `$schema` as Draft 4, in the everit library that
// JsonValidator uses. A Draft 4 schema holds a boolean exclusiveMinimum.
const (
	draft4Schema = `{"type":"object","properties":{"n":{"type":"number","minimum":0,"exclusiveMinimum":true}}}`
	draft7Schema = `{"type":"object","properties":{"n":{"type":"number","exclusiveMinimum":0}}}`
	constSchema  = `{"type":"object","properties":{"n":{"const":5}}}`
)

func serializerWithDraft(t *testing.T, draft string) *JsonSerializer {
	t.Helper()
	gsr := map[string]string{}
	if draft != "" {
		gsr["jsonSchemaDefaultDraft"] = draft
	}
	return mustNewJsonSerializer(t, common.NewConfiguration(map[string]any{common.GSRConfigPathKey: gsr}))
}

// draftWant is what a draft cell expects of a call.
type draftWant int

const (
	wantAccepted  draftWant = iota
	wantRejected            // ErrValidation: the payload breaks the schema.
	wantNoCompile           // The schema does not compile, which is no ErrValidation.
)

func assertDraftWant(t *testing.T, err error, want draftWant) {
	t.Helper()
	switch want {
	case wantAccepted:
		assert.NoError(t, err)
	case wantRejected:
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrValidation)
	case wantNoCompile:
		require.Error(t, err)
		assert.NotErrorIs(t, err, ErrValidation)
	}
}

// draftCall is one schema, payload and entry point with the outcome that the
// default draft of the serializer gives.
type draftCall struct {
	name, schema, payload string
	entry                 int
	want                  draftWant
}

// entryIndex of Validate and Serialize in serializeAndValidate.
const (
	entrySerialize = 0
	entryValidate  = 1
)

func runDraftCalls(t *testing.T, key string, calls []draftCall) {
	t.Helper()
	for _, c := range calls {
		t.Run(c.name+"/entry="+serializeAndValidate[c.entry].name, func(t *testing.T) {
			s := serializerWithDraft(t, key)

			_, err := serializeAndValidate[c.entry].call(s, c.schema, c.payload)

			assertDraftWant(t, err, c.want)
		})
	}
}

// Without the key, a schema is read as Draft 4. The Draft 7 form of
// exclusiveMinimum does not compile, and Draft 4 ignores const.
func TestJsonSerializer_DefaultDraft4AcceptsBooleanExclusiveMinimum(t *testing.T) {
	runDraftCalls(t, "", []draftCall{
		{"schema=draft4-form/payload=1", draft4Schema, `{"n":1}`, entryValidate, wantAccepted},
		{"schema=draft4-form/payload=0", draft4Schema, `{"n":0}`, entryValidate, wantRejected},
		{"schema=draft7-form/payload=1", draft7Schema, `{"n":1}`, entryValidate, wantNoCompile},
		{"schema=const/payload=4", constSchema, `{"n":4}`, entryValidate, wantAccepted},
		{"schema=draft4-form/payload=1", draft4Schema, `{"n":1}`, entrySerialize, wantAccepted},
	})
}

// A key of 6, 7, 2019-09 or 2020-12 reads a schema without `$schema` in that
// draft or a later one. Const is enforced, and the Draft 4 form fails.
func TestJsonSerializer_DefaultDraftKeySelectsDraft7(t *testing.T) {
	for _, key := range []string{"7", "2019-09", "2020-12"} {
		runDraftCalls(t, key, []draftCall{
			{"key=" + key + "/schema=draft7-form/payload=1", draft7Schema, `{"n":1}`, entryValidate, wantAccepted},
			{"key=" + key + "/schema=draft7-form/payload=0", draft7Schema, `{"n":0}`, entryValidate, wantRejected},
			{"key=" + key + "/schema=const/payload=4", constSchema, `{"n":4}`, entryValidate, wantRejected},
			{"key=" + key + "/schema=draft4-form/payload=1", draft4Schema, `{"n":1}`, entryValidate, wantNoCompile},
		})
	}
	runDraftCalls(t, "6", []draftCall{
		{"key=6/schema=const/payload=4", constSchema, `{"n":4}`, entryValidate, wantRejected},
	})
}

// A `$schema` value wins over the key.
func TestJsonSerializer_DeclaredSchemaDraftWins(t *testing.T) {
	declared7 := `{"$schema":"http://json-schema.org/draft-07/schema#",` + draft7Schema[1:]
	declared4 := `{"$schema":"http://json-schema.org/draft-04/schema#",` + draft4Schema[1:]
	runDraftCalls(t, "4", []draftCall{
		{"key=4/schema=declared-07/payload=1", declared7, `{"n":1}`, entryValidate, wantAccepted},
		{"key=4/schema=declared-07/payload=0", declared7, `{"n":0}`, entryValidate, wantRejected},
	})
	runDraftCalls(t, "2020-12", []draftCall{
		{"key=2020-12/schema=declared-04/payload=1", declared4, `{"n":1}`, entryValidate, wantAccepted},
		{"key=2020-12/schema=declared-04/payload=0", declared4, `{"n":0}`, entryValidate, wantRejected},
	})
}

func TestNewJsonSerializer_InvalidDefaultDraft(t *testing.T) {
	tests := []struct{ name, draft string }{
		{"draft=5", "5"}, {"draft=07", "07"}, {"draft=draft-07", "draft-07"}, {"draft=2020", "2020"},
		{"draft=2019-9", "2019-9"}, {"draft=four", "four"}, {"draft=leading-space", " 4"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := common.NewConfiguration(map[string]any{
				common.GSRConfigPathKey: map[string]string{"jsonSchemaDefaultDraft": tt.draft},
			})

			s, err := NewJsonSerializer(cfg)

			assert.Nil(t, s)
			assert.ErrorIs(t, err, gsrcore.ErrInvalidJSONSchemaDraft)
		})
	}
}

// The core configuration and the serializer accept the same five values.
func TestDefaultDraft_CoreAndSerializerAgree(t *testing.T) {
	tests := []struct {
		name, draft string
		valid       bool
	}{
		{"draft=4", "4", true}, {"draft=6", "6", true}, {"draft=7", "7", true},
		{"draft=2019-09", "2019-09", true}, {"draft=2020-12", "2020-12", true},
		{"draft=8", "8", false}, {"draft=2021-01", "2021-01", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("AWS_REGION", "us-east-1")
			t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
			t.Setenv("AWS_CONFIG_FILE", t.TempDir()+"/none")
			t.Setenv("AWS_SHARED_CREDENTIALS_FILE", t.TempDir()+"/none")
			t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "fake-secret")

			_, coreErr := gsrcore.LoadConfigFromMap(map[string]string{"jsonSchemaDefaultDraft": tt.draft})
			_, err := parseDefaultDraft(tt.draft)

			assert.Equal(t, tt.valid, coreErr == nil, "core configuration")
			assert.Equal(t, tt.valid, err == nil, "serializer")
		})
	}
}

// serializeAndValidate are the entry points that take a schema and a payload
// as text.
var serializeAndValidate = matrixEntries[:2]

// draftCase is one place that a schema can get its draft: a `$schema` value,
// or the jsonSchemaDefaultDraft key. effective is the draft that the schema
// must be read as. The unsupported draft 3 has no keyword to test.
type draftCase struct {
	name, uri, key, effective string
}

var draftCases = []draftCase{
	{"draft=absent", "", "", "04"},
	{"draft=04/via=schema", "http://json-schema.org/draft-04/schema#", "", "04"},
	{"draft=06/via=schema", "http://json-schema.org/draft-06/schema#", "", "06"},
	{"draft=07/via=schema", "http://json-schema.org/draft-07/schema#", "", "07"},
	{"draft=2019-09/via=schema", "https://json-schema.org/draft/2019-09/schema", "", "2019"},
	{"draft=2020-12/via=schema", "https://json-schema.org/draft/2020-12/schema", "", "2020"},
	{"draft=04/via=key", "", "4", "04"},
	{"draft=06/via=key", "", "6", "06"},
	{"draft=07/via=key", "", "7", "07"},
	{"draft=2019-09/via=key", "", "2019-09", "2019"},
	{"draft=2020-12/via=key", "", "2020-12", "2020"},
	{"draft=03/via=schema", "http://json-schema.org/draft-03/schema#", "", "03"},
}

// draftKeywords are schemas that only some drafts enforce. body writes the
// members of the schema for a draft. pass fits the schema in every draft. fail
// breaks it where the keyword counts. rejectedIn lists those drafts.
var draftKeywords = []struct {
	name       string
	body       func(effective string) string
	pass, fail string
	rejectedIn []string
}{
	{"keyword=exclusive-minimum", func(effective string) string {
		if effective == "04" {
			return `"type":"number","minimum":5,"exclusiveMinimum":true`
		}
		return `"type":"number","exclusiveMinimum":5`
	}, "6", "5", []string{"04", "06", "07", "2019", "2020"}},
	{"keyword=if-then", func(string) string { return `"if":{"minLength":1},"then":{"minLength":3}` },
		`"abc"`, `"ab"`, []string{"07", "2019", "2020"}},
	{"keyword=dependent-required", func(string) string { return `"dependentRequired":{"a":["b"]}` },
		`{"a":1,"b":2}`, `{"a":1}`, []string{"2019", "2020"}},
	{"keyword=prefix-items", func(string) string { return `"prefixItems":[{"type":"string"},{"type":"integer"}]` },
		`["x",1]`, `["x","y"]`, []string{"2020"}},
}

// schemaIn writes a schema whose draft comes from the case.
func (d draftCase) schemaIn(body string) string {
	if d.uri == "" {
		return "{" + body + "}"
	}
	return fmt.Sprintf(`{"$schema":%q,%s}`, d.uri, body)
}

// Each draft case is crossed with each keyword and with a payload that fits
// the schema and one that breaks it. The draft decides whether the keyword is
// enforced. A `$schema` value and the key give the same answer. Draft 3 does
// not compile.
func TestDraftKeywordMatrix(t *testing.T) {
	for _, d := range draftCases {
		for _, k := range draftKeywords {
			rejected := false
			for _, draft := range k.rejectedIn {
				rejected = rejected || draft == d.effective
			}
			for _, payload := range []string{"payload=pass", "payload=fail"} {
				for _, entry := range serializeAndValidate {
					t.Run(d.name+"/"+k.name+"/"+payload+"/entry="+entry.name, func(t *testing.T) {
						s := serializerWithDraft(t, d.key)
						text := k.pass
						if payload == "payload=fail" {
							text = k.fail
						}

						_, err := entry.call(s, d.schemaIn(k.body(d.effective)), text)

						switch {
						case d.effective == "03":
							require.Error(t, err)
							assert.ErrorIs(t, err, ErrExternalSchemaRef, "the loader refuses the draft 3 meta-schema")
							assert.NotErrorIs(t, err, ErrValidation)
							assert.Contains(t, err.Error(), "compiling schema")
						case rejected && payload == "payload=fail":
							require.Error(t, err)
							assert.ErrorIs(t, err, ErrValidation)
						default:
							assert.NoError(t, err, "the payload fits, or the keyword is ignored in this draft")
						}
					})
				}
			}
		}
	}
}

// The two forms of exclusiveMinimum do not mix across drafts, and the two
// schemas below were the first round trips of this package. A schema that
// does not compile is not a validation error.
func TestDraftSchemasThatDoNotMix(t *testing.T) {
	type payload struct{ name, text string }
	tests := []struct {
		name, schema string
		pass, fail   []payload
		compile      bool
	}{
		{"schema=numeric-exclusive-minimum-under-default", `{"type":"number","exclusiveMinimum":5}`,
			nil, []payload{{"payload=six", "6"}}, true},
		{"schema=boolean-exclusive-minimum-under-07",
			`{"$schema":"http://json-schema.org/draft-07/schema#","type":"number","minimum":5,"exclusiveMinimum":true}`,
			nil, []payload{{"payload=six", "6"}}, true},
		{"schema=draft-07-required-minimum", `{"$schema":"http://json-schema.org/draft-07/schema#","type":"object",
			"properties":{"id":{"type":"string"},"n":{"type":"integer","minimum":0}},"required":["id"]}`,
			[]payload{{"payload=fits", `{"id":"x","n":5}`}},
			[]payload{{"payload=missing-id", `{"n":5}`}, {"payload=negative-n", `{"id":"x","n":-1}`}}, false},
		{"schema=draft-2020-12-prefix-items-closed", `{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"array",
			"prefixItems":[{"type":"string"},{"type":"integer"}],"items":false}`,
			[]payload{{"payload=fits", `["x",5]`}},
			[]payload{{"payload=wrong-type", `["x","y"]`}, {"payload=extra-item", `["x",5,"extra"]`}}, false},
	}
	for _, tt := range tests {
		for _, entry := range serializeAndValidate {
			for _, p := range tt.pass {
				t.Run(tt.name+"/entry="+entry.name+"/"+p.name, func(t *testing.T) {
					s := serializerWithDraft(t, "")

					_, err := entry.call(s, tt.schema, p.text)

					assert.NoError(t, err)
				})
			}
			for _, p := range tt.fail {
				t.Run(tt.name+"/entry="+entry.name+"/"+p.name, func(t *testing.T) {
					s := serializerWithDraft(t, "")

					_, err := entry.call(s, tt.schema, p.text)

					require.Error(t, err)
					assert.Equal(t, !tt.compile, errors.Is(err, ErrValidation), "%v", err)
					var valErr *JsonValidationError
					assert.ErrorAs(t, err, &valErr)
				})
			}
		}
	}
}
