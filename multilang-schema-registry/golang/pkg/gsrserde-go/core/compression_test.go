package gsrserde

import (
	"bytes"
	"compress/zlib"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
)

func TestZlib_RoundTrip(t *testing.T) {
	h := ZlibCompressionHandler{}
	original := []byte("this is a meaningful round-trip test for zlib compression")

	compressed, err := h.Compress(original)
	require.NoError(t, err)
	assert.NotEqual(t, original, compressed)

	decompressed, err := h.Decompress(compressed)
	require.NoError(t, err)
	assert.Equal(t, original, decompressed)
}

func TestZlib_LevelPinning_SameInputDeterministicallyCompresses(t *testing.T) {
	// Two compresses of the same input must produce byte-identical output.
	h := ZlibCompressionHandler{}
	input := bytes.Repeat([]byte("0123456789ABCDEF"), 64)

	a, err := h.Compress(input)
	require.NoError(t, err)
	b, err := h.Compress(input)
	require.NoError(t, err)
	assert.Equal(t, a, b, "zlib level must be pinned so same input → same bytes")
}

func TestZlib_CompressedSmallerThanInput_ForCompressibleInput(t *testing.T) {
	h := ZlibCompressionHandler{}
	// Highly compressible: 4 KiB of repeated bytes.
	input := bytes.Repeat([]byte("aaaaaaaa"), 512)
	compressed, err := h.Compress(input)
	require.NoError(t, err)
	assert.Less(t, len(compressed), len(input),
		"compressed=%d input=%d — zlib should shrink trivially compressible input",
		len(compressed), len(input))
}

// zlibOfZeros returns a zlib stream that inflates to n zero bytes.
func zlibOfZeros(t *testing.T, n int) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := zlib.NewWriter(&buf)
	chunk := make([]byte, 1<<20)
	for left := n; left > 0; {
		c := min(left, len(chunk))
		_, err := w.Write(chunk[:c])
		require.NoError(t, err)
		left -= c
	}
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func TestZlibDecompress_AtCapSucceeds(t *testing.T) {
	out, err := ZlibCompressionHandler{}.Decompress(zlibOfZeros(t, maxDecompressedSize))
	require.NoError(t, err)
	assert.Len(t, out, maxDecompressedSize)
}

// compressionByteFor is the oracle for a configured compression name. The
// accepted set {NONE, ZLIB} in any letter case is a literal here.
func compressionByteFor(name string) (byte, bool) {
	switch {
	case strings.EqualFold(name, "NONE"):
		return 0x00, true
	case strings.EqualFold(name, "ZLIB"):
		return 0x05, true
	}
	return 0, false
}

// compressionNames are the non-empty spellings that the three readers of a
// compression name must agree on.
var compressionNames = []string{"NONE", "none", "ZLIB", "zlib", "Zlib", " ZLIB", "GZIP", "LZ4", "GZip", "snappy", "zlib\n"}

// compressionReaders are the three functions that read a compression name.
// Each returns the compression byte it would write, or an error.
var compressionReaders = map[string]func(t *testing.T, name string, payload []byte) (byte, []byte, error){
	"validateCompressionType": func(_ *testing.T, name string, _ []byte) (byte, []byte, error) {
		b, _ := compressionByteFor(name)
		return b, nil, validateCompressionType(name)
	},
	"compress": func(_ *testing.T, name string, payload []byte) (byte, []byte, error) {
		out, b, err := compress(CompressionType(name), payload)
		return b, out, err
	},
	"Encode": func(t *testing.T, name string, payload []byte) (byte, []byte, error) {
		glue := &gluefake.Scripted{OnGetSchemaByDefinition: gluefake.ServesVersion(testUUIDString)}
		enc, err := NewGsrEncoderForTest(glue, GsrEncoderOptions{RegistryName: "test-registry", CompressionType: name})
		require.NoError(t, err, "encoder fixture")
		frame, err := enc.Encode(payload, "", &Schema{SchemaName: "s", DataFormat: "JSON", SchemaDefinition: opaqueDefinition})
		if err != nil {
			return 0, nil, err
		}
		f := wire.Parse(t, frame)
		return f.Compression, f.Body, nil
	},
}

// TestCompressionNames_Agree runs every non-empty spelling through the
// config validator, compress and Encode. All three must accept exactly the
// literal set and write the same compression byte.
func TestCompressionNames_Agree(t *testing.T) {
	payload := []byte("payload")
	for _, name := range compressionNames {
		for reader, read := range compressionReaders {
			t.Run(fmt.Sprintf("name=%q/%s", name, reader), func(t *testing.T) {
				checkCompressionName(t, reader, name, payload, read)
			})
		}
	}
}

// TestCompressionNames_SingleByteSweep feeds every one-byte name to the
// three readers. No one-byte name is in the accepted set.
func TestCompressionNames_SingleByteSweep(t *testing.T) {
	for b := 0; b < 256; b++ {
		name := string([]byte{byte(b)})
		for reader, read := range compressionReaders {
			t.Run(fmt.Sprintf("byte=0x%02x/%s", b, reader), func(t *testing.T) {
				checkCompressionName(t, reader, name, []byte("payload"), read)
			})
		}
	}
}

func checkCompressionName(t *testing.T, reader, name string, payload []byte,
	read func(*testing.T, string, []byte) (byte, []byte, error)) {
	t.Helper()
	wantByte, accepted := compressionByteFor(name)
	gotByte, body, err := read(t, name, payload)
	if !accepted {
		require.Error(t, err, "%q is not a compression name", name)
		assert.ErrorIs(t, err, ErrGSR)
		if reader == "validateCompressionType" {
			assert.ErrorIs(t, err, ErrInvalidCompressionType)
			return
		}
		assert.Contains(t, err.Error(), fmt.Sprintf("unsupported compression type %q (want one of NONE, ZLIB)", name))
		assert.Contains(t, err.Error(), "compression handler")
		return
	}
	require.NoError(t, err, "%q is a compression name", name)
	assert.Equal(t, wantByte, gotByte, "compression byte")
	switch {
	case reader == "validateCompressionType":
	case wantByte == 0x05:
		assert.Equal(t, payload, wire.Unzlib(t, body), "the body inflates to the payload")
	default:
		assert.Equal(t, payload, body, "the body is the payload as is")
	}
}

// TestCompressionNames_EmptyName covers the empty name, which is outside the
// agreement set. The validator rejects it. compress and Encode take it as no
// compression. LoadConfigFromMap rejects a present but empty value, because
// Java checks that the key is present and then validates the value
// (GlueSchemaRegistryConfiguration.java:172-187, :542-550). An absent key
// keeps the default.
func TestCompressionNames_EmptyName(t *testing.T) {
	payload := []byte("payload")
	t.Run("validateCompressionType", func(t *testing.T) {
		err := validateCompressionType("")
		assert.ErrorIs(t, err, ErrInvalidCompressionType)
	})
	for _, reader := range []string{"compress", "Encode"} {
		t.Run(reader, func(t *testing.T) {
			b, body, err := compressionReaders[reader](t, "", payload)
			require.NoError(t, err, "the empty name means no compression")
			assert.Equal(t, byte(0x00), b, "compression byte")
			assert.Equal(t, payload, body, "the body is the payload as is")
		})
	}
	t.Run("LoadConfigFromMap", func(t *testing.T) {
		useTestRegion(t)
		cfg, err := LoadConfigFromMap(map[string]string{ConfigKeyCompressionType: ""})
		require.Error(t, err, "a present but empty value is invalid")
		assert.Nil(t, cfg, "no config on error")
		assert.ErrorIs(t, err, ErrInvalidCompressionType)
		assert.ErrorIs(t, err, ErrGSR)
		assert.Contains(t, err.Error(), "invalid compression type")
	})
	t.Run("LoadConfigFromMap_absent_key", func(t *testing.T) {
		useTestRegion(t)
		cfg, err := LoadConfigFromMap(map[string]string{})
		require.NoError(t, err, "an absent key keeps the default")
		assert.Equal(t, "NONE", cfg.CompressionType)
	})
}

// TestDecompress_ByteSweep feeds every compression byte to decompress.
// 0x00 returns the payload as is and 0x05 inflates it. Every other byte is
// ErrIncompatibleData.
func TestDecompress_ByteSweep(t *testing.T) {
	payload := []byte("payload")
	for b := 0; b < 256; b++ {
		t.Run(fmt.Sprintf("byte=0x%02x", b), func(t *testing.T) {
			in := payload
			if b == 0x05 {
				in = wire.Zlib(t, payload)
			}
			out, err := decompress(byte(b), in, 0)
			if b == 0x00 || b == 0x05 {
				require.NoError(t, err, "accepted byte")
				assert.Equal(t, payload, out, "payload")
				return
			}
			require.Error(t, err, "unknown byte")
			assert.ErrorIs(t, err, ErrIncompatibleData)
			assert.Contains(t, err.Error(), "unsupported compression byte")
			assert.Nil(t, out, "no output")
		})
	}
}
