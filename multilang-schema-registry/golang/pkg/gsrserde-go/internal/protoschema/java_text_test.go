package protoschema

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// readRows returns the files that match pattern, keyed by row name.
func readRows(t *testing.T, pattern string, name func(path string) string) map[string]string {
	t.Helper()
	paths, err := filepath.Glob(pattern)
	require.NoError(t, err)
	require.NotEmpty(t, paths, pattern)
	rows := map[string]string{}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		rows[name(path)] = string(data)
	}
	return rows
}

// testdata/javatext holds the texts the Java client registers that the parser
// rejected before: bare metadata option names, option php_generic_services
// and an unquoted bytes default.
func TestParse_JavaText(t *testing.T) {
	rows := readRows(t, filepath.Join("testdata", "javatext", "*.txt"), func(path string) string {
		return strings.TrimSuffix(filepath.Base(path), ".txt")
	})
	for name, text := range rows {
		t.Run(name, func(t *testing.T) {
			entry, err := NewCache(2).Get(text)
			require.NoError(t, err)
			unlinked, err := parseUnlinked(text)
			require.NoError(t, err)
			assert.Equal(t, MessageNames(unlinked), entry.Names())
		})
	}
}

// Java's text for a file that imports a file of the caller's own cannot be linked.
// But its message index must still be read from the text.
func TestGetIndex_JavaTextWithUserImport(t *testing.T) {
	rows := readRows(t, filepath.Join("..", "..", "serializer", "testdata", "userimport", "*", "java-schema.txt"),
		func(path string) string { return filepath.Base(filepath.Dir(path)) })
	for name, text := range rows {
		t.Run(name, func(t *testing.T) {
			c := NewCache(2)
			entry, err := c.GetIndex(text)
			require.NoError(t, err)
			assert.NotEmpty(t, entry.Names())
			_, err = c.Get(text)
			assert.True(t, errors.Is(err, ErrUnsupportedImport), "%v", err)
		})
	}
}

// Text that parses as written must reach the parser unchanged.
func TestJavaTextFixes_LeaveParsableTextUnchanged(t *testing.T) {
	rows := readRows(t, filepath.Join("..", "..", "..", "..", "..", "shared", "test", "protos", "*.proto"), filepath.Base)
	for name, text := range rows {
		t.Run(name, func(t *testing.T) {
			if _, err := parseFixedText(text); err != nil {
				t.Skipf("does not parse as written: %v", err)
			}
			fixed, php := javaTextFixes(text)
			assert.Equal(t, text, fixed)
			assert.Nil(t, php)
		})
	}
}
