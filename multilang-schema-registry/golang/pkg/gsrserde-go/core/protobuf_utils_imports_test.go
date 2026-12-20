package gsrserde

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Java indexes a message whose file imports a file of the caller's own and
// writes the record. Encode must index the text Java registers for it.
func TestPrefixMessageIndex_SchemaImportingAUserFile(t *testing.T) {
	dir := filepath.Join("..", "serializer", "testdata", "userimport", "rich")
	definition, err := os.ReadFile(filepath.Join(dir, "java-schema.txt"))
	require.NoError(t, err)
	record, err := os.ReadFile(filepath.Join(dir, "java-record.bin"))
	require.NoError(t, err)

	// The fixture message is uses.rich.Other with payload "\x01\x02".
	got, err := prefixMessageIndexToBytes([]byte{0x0a, 0x02, 0x01, 0x02}, string(definition), "uses.rich.Other")
	require.NoError(t, err)
	assert.Equal(t, record[WireFormatHeaderSize:], got)

	_, err = prefixMessageIndexToBytes(nil, string(definition), "uses.rich.Missing")
	assert.ErrorIs(t, err, ErrMessageTypeNotFound)
}
