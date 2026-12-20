package avro

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// javaTextDir holds schema inputs, <case>.avsc. For each, <case>.java.txt is
// the text that the Java client registers. Where Java rejects the input,
// <case>.error holds its exception. See its README.
const javaTextDir = "../testdata/javatext/avro"

type javaTextCase struct {
	name   string
	schema string
	java   string // empty where Java rejects the schema
}

// javaTextCases returns one case per input file in javaTextDir.
func javaTextCases(t *testing.T) []javaTextCase {
	t.Helper()
	inputs, err := filepath.Glob(filepath.Join(javaTextDir, "*.avsc"))
	require.NoError(t, err)
	require.NotEmpty(t, inputs)
	var cases []javaTextCase
	for _, input := range inputs {
		base := strings.TrimSuffix(input, ".avsc")
		schema, err := os.ReadFile(input)
		require.NoError(t, err)
		java, err := os.ReadFile(base + ".java.txt")
		if os.IsNotExist(err) {
			_, err = os.Stat(base + ".error")
		}
		require.NoError(t, err, "each input needs a .java.txt or an .error file")
		cases = append(cases, javaTextCase{name: filepath.Base(base), schema: string(schema), java: string(java)})
	}
	return cases
}

// The serializer gives the schema text in GetSchemaDefinition and in
// SetAdditionalSchemaInfo. Both must give the text that Java registers.
var schemaPaths = []struct {
	name string
	text func(s *AvroSerializer, schema string) (string, error)
}{
	{"GetSchemaDefinition", func(s *AvroSerializer, schema string) (string, error) {
		return s.GetSchemaDefinition(NewAvroRecord(schema, nil))
	}},
	{"SetAdditionalSchemaInfo", func(s *AvroSerializer, schema string) (string, error) {
		info := &gsrcore.Schema{}
		err := s.SetAdditionalSchemaInfo(NewAvroRecord(schema, 0), info)
		return info.SchemaDefinition, err
	}},
}

func TestSchemaText_MatchesJavaText(t *testing.T) {
	s := mustNewAvroSerializer(t, createAvroConfig())
	for _, c := range javaTextCases(t) {
		for _, path := range schemaPaths {
			t.Run(c.name+"/"+path.name, func(t *testing.T) {
				got, err := path.text(s, c.schema)
				if c.java == "" {
					require.ErrorIs(t, err, ErrSchemaGeneration)
					require.ErrorIs(t, err, ErrInvalidSchema)
					return
				}
				require.NoError(t, err)
				assert.Equal(t, c.java, got)
			})
		}
	}
}

// Java returns its own text unchanged. Go must too, so that a schema
// registered by either client is found again by both.
func TestSchemaText_JavaTextIsUnchanged(t *testing.T) {
	s := mustNewAvroSerializer(t, createAvroConfig())
	for _, c := range javaTextCases(t) {
		if c.java == "" {
			continue
		}
		t.Run(c.name, func(t *testing.T) {
			got, err := s.GetSchemaDefinition(NewAvroRecord(c.java, nil))
			require.NoError(t, err)
			assert.Equal(t, c.java, got)
		})
	}
}

// The text is computed once per schema string and kept by that string.
func TestSchemaText_IsCachedBySchemaString(t *testing.T) {
	for _, c := range javaTextCases(t) {
		if c.java == "" {
			continue
		}
		t.Run(c.name, func(t *testing.T) {
			s := mustNewAvroSerializer(t, createAvroConfig())
			for range 2 {
				_, err := s.GetSchemaDefinition(NewAvroRecord(c.schema, nil))
				require.NoError(t, err)
			}
			assert.Equal(t, []string{c.schema}, s.schemas.Keys())
			cached, _ := s.schemas.Peek(c.schema)
			require.NotNil(t, cached)
			assert.True(t, cached.hasJava)
			assert.Equal(t, c.java, cached.java)
		})
	}
}
