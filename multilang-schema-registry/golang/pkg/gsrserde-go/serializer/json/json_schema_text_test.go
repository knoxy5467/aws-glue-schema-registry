package json

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

// javaTextDir holds schema inputs, <case>.json, and the text that the Java
// client registers for each, <case>.java.txt. See its README.
const javaTextDir = "../testdata/javatext/json"

type javaTextCase struct {
	name   string
	schema string
	java   string
}

// javaTextCases returns one case per input file in javaTextDir.
func javaTextCases(t *testing.T) []javaTextCase {
	t.Helper()
	inputs, err := filepath.Glob(filepath.Join(javaTextDir, "*.json"))
	require.NoError(t, err)
	require.NotEmpty(t, inputs)
	var cases []javaTextCase
	for _, input := range inputs {
		schema, err := os.ReadFile(input)
		require.NoError(t, err)
		java, err := os.ReadFile(strings.TrimSuffix(input, ".json") + ".java.txt")
		require.NoError(t, err)
		name := strings.TrimSuffix(filepath.Base(input), ".json")
		cases = append(cases, javaTextCase{name: name, schema: string(schema), java: string(java)})
	}
	return cases
}

type textProvider struct{ schema string }

func (p textProvider) JsonSchema() string { return p.schema }

// The serializer reads a schema from a JsonDataWithSchema or from a
// JsonSchemaProvider. Both must register the text that Java registers.
var schemaPaths = []struct {
	name string
	data func(schema string) interface{}
}{
	{"wrapper", func(schema string) interface{} { return newJsonDataWithSchema(schema, "{}") }},
	{"provider", func(schema string) interface{} { return textProvider{schema: schema} }},
}

func TestGetSchemaDefinition_MatchesJavaText(t *testing.T) {
	s := mustNewJsonSerializer(t, &common.Configuration{})
	for _, c := range javaTextCases(t) {
		for _, path := range schemaPaths {
			t.Run(c.name+"/"+path.name, func(t *testing.T) {
				got, err := s.GetSchemaDefinition(path.data(c.schema))
				require.NoError(t, err)
				assert.Equal(t, c.java, got)
			})
		}
	}
}

// Java returns its own text unchanged. Go must too, so that a schema
// registered by either client is found again by both.
func TestGetSchemaDefinition_JavaTextIsUnchanged(t *testing.T) {
	s := mustNewJsonSerializer(t, &common.Configuration{})
	for _, c := range javaTextCases(t) {
		for _, path := range schemaPaths {
			t.Run(c.name+"/"+path.name, func(t *testing.T) {
				got, err := s.GetSchemaDefinition(path.data(c.java))
				require.NoError(t, err)
				assert.Equal(t, c.java, got)
			})
		}
	}
}

// Serialize and Validate compile the text that GetSchemaDefinition registers,
// not the caller's string.
func TestSerialize_CompilesJavaText(t *testing.T) {
	for _, c := range javaTextCases(t) {
		t.Run(c.name, func(t *testing.T) {
			s := mustNewJsonSerializer(t, &common.Configuration{})
			// The payload need not match the schema. Only the compiled text counts.
			_, _ = s.Serialize(newJsonDataWithSchema(c.schema, "{}"))
			_ = s.Validate(c.schema, []byte("{}"))
			assert.Equal(t, []string{c.java}, s.schemas.entries.Keys())
		})
	}
}
