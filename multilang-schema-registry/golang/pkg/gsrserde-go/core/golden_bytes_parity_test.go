package gsrserde

import (
	"bytes"
	"compress/zlib"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// goldenFixedUUID is the canonical UUID used across all golden-byte
// fixtures so diffs across fixtures are never attributable to UUID
// changes (see testdata/golden/README.md).
const goldenFixedUUID = "01020304-0506-0708-090a-0b0c0d0e0f10"

// goldenJavaGreeting is the plaintext the Java-produced zlib fixture inflates to.
const goldenJavaGreeting = "Hello, Glue Schema Registry! Hello, Glue Schema Registry! " +
	"Hello, Glue Schema Registry! Hello, Glue Schema Registry! " +
	"Hello, Glue Schema Registry! Hello, Glue Schema Registry! " +
	"Hello, Glue Schema Registry! Hello, Glue Schema Registry! "

// TestGolden_WireOnly_NoCompression locks down the bare wire-format header
// bytes against testdata/golden/wire-only__none__fixed-uuid__hello.bin:
// version 0x03, compression 0x00, the fixed UUID and the payload "Hello".
func TestGolden_WireOnly_NoCompression(t *testing.T) {
	got, err := EncodeWireFormat(goldenFixedUUID, CompressionByteNone, []byte("Hello"))
	require.NoError(t, err)

	AssertGoldenBytes(t, "wire-only__none__fixed-uuid__hello", got)
}

// TestGolden_WireOnly_Zlib checks the zlib path without pinning the deflate
// stream, which no Go or Java release guarantees.
func TestGolden_WireOnly_Zlib(t *testing.T) {
	input := []byte("Hello")

	compressed, err := ZlibCompressionHandler{}.Compress(input)
	require.NoError(t, err)

	got, err := EncodeWireFormat(goldenFixedUUID, CompressionByteZlib, compressed)
	require.NoError(t, err)

	wantHeader := []byte{
		0x03, 0x05,
		0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,
		0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10,
	}
	require.GreaterOrEqual(t, len(got), WireFormatHeaderSize+2)
	require.Equal(t, wantHeader, got[:WireFormatHeaderSize])

	// CMF 0x78 is deflate with a 32 KiB window; FLG makes CMF*256+FLG a multiple
	// of 31. 0x9c is the default-compression level flag.
	require.Equal(t, []byte{0x78, 0x9c}, got[WireFormatHeaderSize:WireFormatHeaderSize+2])

	r, err := zlib.NewReader(bytes.NewReader(got[WireFormatHeaderSize:]))
	require.NoError(t, err)
	inflated, err := io.ReadAll(r)
	require.NoError(t, err)
	require.NoError(t, r.Close())
	require.Equal(t, input, inflated)
}

// TestGolden_JavaDeflaterFixtureDecodes decodes a frame whose zlib body came
// from java.util.zip.Deflater at its default level. Go must recover the
// original payload.
func TestGolden_JavaDeflaterFixtureDecodes(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "golden", "wire-only__zlib-java__fixed-uuid__repeated-greeting.bin"))
	require.NoError(t, err)

	id, compressionByte, payload, err := DecodeWireFormat(data)
	require.NoError(t, err)
	require.Equal(t, goldenFixedUUID, id)
	require.Equal(t, CompressionByteZlib, compressionByte)

	got, err := ZlibCompressionHandler{}.Decompress(payload)
	require.NoError(t, err)
	require.Equal(t, goldenJavaGreeting, string(got))
}
