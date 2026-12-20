package protoschema

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	pst "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema/protoschematest"
)

// userImportText is what Java registers for a message whose file imports a
// file of the caller's own. The map is written as an explicit entry message.
const userImportText = `syntax = "proto3";

package uses;

import "acme/custom.proto";

message Holder {
  repeated .uses.Holder.ByKeyEntry by_key = 2;

  .acme.Custom c = 1;

  message ByKeyEntry {
    option map_entry = true;
  
    string key = 1;
  
    .acme.Custom value = 2;
  }
}

message Alpha {
  message Beta {}
}
`

var userImportNames = []string{"uses.Alpha", "uses.Alpha.Beta", "uses.Holder", "uses.Holder.ByKeyEntry"}

func TestGetIndex_UserImportText(t *testing.T) {
	c := NewCache(4)
	entry, err := c.GetIndex(userImportText)
	require.NoError(t, err)
	assert.Equal(t, userImportNames, entry.Names())
	index, ok := entry.IndexOf("uses.Holder")
	require.True(t, ok)
	assert.Equal(t, uint32(2), index)
	assert.Nil(t, entry.File)
	assert.Equal(t, 4, entry.Len())
	_, ok = entry.ByName("uses.Holder")
	assert.False(t, ok)
	_, ok = entry.MessageDescriptor("uses.Holder")
	assert.False(t, ok)

	// Decoding still fails and names the import, from the cache as well.
	for i := 0; i < 2; i++ {
		_, err = c.Get(userImportText)
		require.Error(t, err)
		assert.True(t, errors.Is(err, ErrUnsupportedImport))
		assert.Contains(t, err.Error(), "acme/custom.proto: file does not exist")
	}
	assert.Equal(t, 1, c.Len())
}

func TestGetIndex_UserImportBase64(t *testing.T) {
	encoded := pst.EncodeFile(t, pst.ImportingFile("acme/custom.proto", ".acme.Custom"))
	c := NewCache(4)
	entry, err := c.GetIndex(encoded)
	require.NoError(t, err)
	assert.Equal(t, []string{"uses.Holder"}, entry.Names())

	_, err = c.Get(encoded)
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrUnsupportedImport))
	assert.Contains(t, err.Error(), `import "acme/custom.proto" cannot be resolved`)
}

func TestGetIndex_OtherFailuresAreNotIndexed(t *testing.T) {
	c := NewCache(4)
	_, err := c.GetIndex("syntax = \"proto3\";\nmessage M { Missing m = 1; }\n")
	require.Error(t, err)
	assert.False(t, errors.Is(err, ErrUnsupportedImport))
	assert.Zero(t, c.Len())
}

// AddIndex takes the index from the compiled file. The entry serves Get only
// when the text parses to the same messages.
func TestAddIndex_IndexFromCompiledFile(t *testing.T) {
	javaText := func(t *testing.T, path ...string) string {
		data, err := os.ReadFile(filepath.Join(path...))
		require.NoError(t, err)
		return string(data)
	}
	decimal := javaText(t, "testdata", "javatext", "kconnect_DecimalTypeSyntax3.txt")
	userImport := javaText(t, "..", "..", "serializer", "testdata", "userimport", "proto2", "java-schema.txt")
	unlinked := func(t *testing.T, text string) *descriptorpb.FileDescriptorProto {
		file, err := parseUnlinked(text)
		require.NoError(t, err)
		return file
	}
	other := &descriptorpb.FileDescriptorProto{
		Name:        proto.String("other.proto"),
		MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("Other")}},
	}
	tests := []struct {
		name    string
		text    string
		file    func(t *testing.T, text string) *descriptorpb.FileDescriptorProto
		wantGet func(t *testing.T, err error)
	}{
		{
			name:    "text that parses to the same messages",
			text:    decimal,
			file:    unlinked,
			wantGet: func(t *testing.T, err error) { assert.NoError(t, err) },
		},
		{
			name:    "text that parses to other messages",
			text:    decimal,
			file:    func(*testing.T, string) *descriptorpb.FileDescriptorProto { return other },
			wantGet: func(t *testing.T, err error) { assert.ErrorContains(t, err, "differ from the compiled file's") },
		},
		{
			name:    "text with an import outside the supported set",
			text:    userImport,
			file:    unlinked,
			wantGet: func(t *testing.T, err error) { assert.True(t, errors.Is(err, ErrUnsupportedImport), "%v", err) },
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := NewCache(4)
			file := tc.file(t, tc.text)
			for i := 0; i < 2; i++ {
				c.AddIndex(tc.text, file)
			}
			assert.Equal(t, 1, c.Len())
			entry, err := c.GetIndex(tc.text)
			require.NoError(t, err)
			assert.Equal(t, MessageNames(file), entry.Names())
			_, err = c.Get(tc.text)
			tc.wantGet(t, err)
		})
	}
}

// The unlinked index must number messages as the linked one does.
func TestMessageNames_MatchesLinkedOrderOverSharedFixtures(t *testing.T) {
	dir := filepath.Join("..", "..", "..", "..", "..", "shared", "test", "protos")
	paths, err := filepath.Glob(filepath.Join(dir, "*.proto"))
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	compared := 0
	for _, path := range paths {
		text, err := os.ReadFile(path)
		require.NoError(t, err)
		entry, err := NewCache(2).Get(string(text))
		if err != nil {
			continue
		}
		unlinked, err := parseUnlinked(string(text))
		require.NoError(t, err, path)
		assert.Equal(t, entry.Names(), MessageNames(unlinked), path)
		compared++
	}
	t.Logf("compared %d of %d fixtures", compared, len(paths))
	assert.Greater(t, compared, len(paths)/2)

	javaText, err := os.ReadFile(filepath.Join("..", "..", "core", "testdata", "java_protobuf_schema_wire7.proto"))
	require.NoError(t, err)
	entry, err := NewCache(2).Get(string(javaText))
	require.NoError(t, err)
	unlinked, err := parseUnlinked(string(javaText))
	require.NoError(t, err)
	assert.Equal(t, entry.Names(), MessageNames(unlinked))
	assert.True(t, strings.HasPrefix(entry.Names()[0], "wire7.fixture."))
}
