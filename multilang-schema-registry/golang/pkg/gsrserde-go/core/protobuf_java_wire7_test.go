package gsrserde

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema"
)

// java_protobuf_schema_wire7.proto is the schema text that Java
// ProtobufSerializer.getSchemaDefinition produces for the wire7.fixture
// package. It was generated once with schema-registry-serde 3.0.1, which
// builds the text with Wire 7.0.1. Version 1.1.27 (Wire 5.2.0) produced the same
// bytes for this fixture, so the newer Wire release changes nothing here.
//
// Java writes every field type with a leading dot, and writes a map field as
// a nested entry message with an explicit map_entry option. The expected
// indices come from Java MessageIndexFinder.getAll on the same descriptor.
var javaWire7MessageIndex = []string{
	"wire7.fixture.Alpha",
	"wire7.fixture.Alpha.Inner",
	"wire7.fixture.Alpha.LabelsEntry",
	"wire7.fixture.Beta",
	"wire7.fixture.Beta.Deep",
	"wire7.fixture.Beta.Deep.Deeper",
	"wire7.fixture.Zeta",
}

func readJavaWire7Text(t *testing.T) string {
	t.Helper()
	text, err := os.ReadFile("testdata/java_protobuf_schema_wire7.proto")
	require.NoError(t, err)
	return string(text)
}

func TestParseDescriptor_JavaWire7Text(t *testing.T) {
	file, err := protoschema.Parse(readJavaWire7Text(t))
	require.NoError(t, err)
	require.NotNil(t, file)

	assert.Equal(t, "wire7.fixture", file.GetPackage())
	topLevel := make([]string, 0, len(file.GetMessageTypes()))
	for _, m := range file.GetMessageTypes() {
		topLevel = append(topLevel, m.GetFullyQualifiedName())
	}
	assert.Equal(t, []string{"wire7.fixture.Zeta", "wire7.fixture.Alpha", "wire7.fixture.Beta"}, topLevel)

	alpha := file.FindMessage("wire7.fixture.Alpha")
	require.NotNil(t, alpha)
	assert.Len(t, alpha.GetOneOfs(), 1)
	assert.Equal(t, "wire7.fixture.Alpha.Inner", alpha.FindFieldByName("inner").GetMessageType().GetFullyQualifiedName())
	assert.True(t, alpha.FindFieldByName("labels").IsMap())
	assert.NotNil(t, alpha.FindFieldByName("kind").GetEnumType())
}

func TestMessageIndex_JavaWire7Text(t *testing.T) {
	text := readJavaWire7Text(t)

	for want, name := range javaWire7MessageIndex {
		got, err := getMessageIndexFromProtoDefinition(text, name)
		require.NoError(t, err, name)
		assert.Equal(t, uint32(want), got, "index of %s", name)
	}

	entry, err := protoschema.Lookup(text)
	require.NoError(t, err)
	assert.Equal(t, javaWire7MessageIndex, entry.Names())

	_, err = getMessageIndexFromProtoDefinition(text, "wire7.fixture.Missing")
	assert.ErrorIs(t, err, ErrMessageTypeNotFound)
}
