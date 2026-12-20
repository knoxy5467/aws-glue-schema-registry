package gsrserde

import (
	"bytes"
	"compress/zlib"
	"fmt"
	"io"
	"math"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
)

// corruptZlib is one corruption of a zlib stream and the stdlib error that
// causes it. An empty input fails while the two header bytes are read.
type corruptZlib struct {
	name  string
	body  []byte
	cause error
}

func corruptZlibInputs(t *testing.T) []corruptZlib {
	t.Helper()
	stream := wire.Zlib(t, bytes.Repeat([]byte("abcdefgh"), 100))
	badChecksum := bytes.Clone(stream)
	badChecksum[len(badChecksum)-1] ^= 0xff
	return []corruptZlib{
		{"bad-header", []byte("not a zlib stream"), zlib.ErrHeader},
		{"truncated", stream[:len(stream)/2], io.ErrUnexpectedEOF},
		{"bad-checksum", badChecksum, zlib.ErrChecksum},
		{"empty", []byte{}, io.ErrUnexpectedEOF},
	}
}

// inflateEntries are the three ways a zlib body is inflated. limit is the
// inflate cap; zero keeps the default of the entry.
var inflateEntries = map[string]func(t *testing.T, body []byte, limit int) ([]byte, error){
	"handler": func(_ *testing.T, body []byte, limit int) ([]byte, error) {
		if limit > 0 {
			return ZlibCompressionHandler{}.decompressLimit(body, limit)
		}
		return ZlibCompressionHandler{}.Decompress(body)
	},
	"DecodeWithSchema": func(t *testing.T, body []byte, limit int) ([]byte, error) {
		out, schema, err := newCappedDecoder(t, limit).DecodeWithSchema(wire.Build(t, testUUIDString, wire.CompressionZlib, body))
		assert.Nil(t, schema, "no schema on failure")
		return out, err
	},
	"Decode": func(t *testing.T, body []byte, limit int) ([]byte, error) {
		return newCappedDecoder(t, limit).Decode(wire.Build(t, testUUIDString, wire.CompressionZlib, body))
	},
}

// newCappedDecoder builds a decoder through NewGsrDecoder over a Glue fake
// that serves one JSON schema. A positive limit sets maxDecompressedBytes.
func newCappedDecoder(t *testing.T, limit int) *GsrDecoder {
	t.Helper()
	useTestRegion(t)
	config := map[string]string{}
	if limit > 0 {
		config[ConfigKeyMaxDecompressedBytes] = fmt.Sprint(limit)
	}
	glue := &gluefake.Scripted{OnGetSchemaVersion: gluefake.ServesSchema(types.DataFormatJson, opaqueDefinition)}
	dec, err := NewGsrDecoder(config, WithGlueClient(glue))
	require.NoError(t, err, "decoder fixture")
	t.Cleanup(func() { _ = dec.Close() })
	return dec
}

// TestCorruptZlib crosses four corruptions with three entry points. Every
// cell fails with ErrGSR, the stdlib cause and "failed to decompress data",
// and returns no output.
func TestCorruptZlib(t *testing.T) {
	for _, c := range corruptZlibInputs(t) {
		for entry, inflate := range inflateEntries {
			t.Run(c.name+"/"+entry, func(t *testing.T) {
				out, err := inflate(t, c.body, 0)
				require.Error(t, err, "corrupt zlib must fail")
				assert.ErrorIs(t, err, ErrGSR)
				assert.ErrorIs(t, err, c.cause)
				assert.Contains(t, err.Error(), "failed to decompress data")
				assert.Nil(t, out, "no output")
			})
		}
	}
}

// TestCorruptZlib_OverCap inflates a stream one byte over the cap. The
// handler row uses the default cap of 64 MiB. The decoder rows set
// maxDecompressedBytes to 1024, so they inflate little.
func TestCorruptZlib_OverCap(t *testing.T) {
	cases := []struct {
		entry string
		limit int
		size  int
		text  string
	}{
		{"handler", 0, maxDecompressedSize + 1, "exceeds 67108864 bytes"},
		{"DecodeWithSchema", 1024, 1025, "exceeds 1024 bytes"},
		{"Decode", 1024, 1025, "exceeds 1024 bytes"},
	}
	for _, c := range cases {
		t.Run(c.entry, func(t *testing.T) {
			bomb := zlibOfZeros(t, c.size)
			require.Less(t, len(bomb), 1<<20, "the bomb must stay small on the wire")
			out, err := inflateEntries[c.entry](t, bomb, c.limit)
			require.Error(t, err, "over the cap")
			assert.ErrorIs(t, err, ErrGSR)
			assert.Contains(t, err.Error(), c.text)
			assert.Nil(t, out, "no output")
		})
	}
}

// TestCorruptZlib_PoolSequences runs failures in a fixed order through the
// handler and its reader pool. After each sequence a good stream must
// still inflate to its text.
func TestCorruptZlib_PoolSequences(t *testing.T) {
	good := wire.Zlib(t, []byte("a payload that must survive a failed neighbour"))
	overCap := zlibOfZeros(t, 2048)
	h := ZlibCompressionHandler{}
	sequences := []struct {
		name  string
		steps func(t *testing.T)
	}{
		{"corrupt-forms-five-times", func(t *testing.T) {
			for i := 0; i < 5; i++ {
				for _, c := range corruptZlibInputs(t) {
					_, err := h.Decompress(c.body)
					require.Error(t, err, "round %d %s", i, c.name)
					assert.ErrorIs(t, err, c.cause, "round %d %s", i, c.name)
				}
				out, err := h.Decompress(good)
				require.NoError(t, err, "round %d good stream", i)
				assert.Equal(t, "a payload that must survive a failed neighbour", string(out))
			}
		}},
		{"good-then-over-cap", func(t *testing.T) {
			_, err := h.Decompress(good)
			require.NoError(t, err, "warm the pool")
			out, err := h.decompressLimit(overCap, 1024)
			require.Error(t, err, "over the cap after reuse")
			assert.ErrorIs(t, err, ErrGSR)
			assert.Nil(t, out, "no output over the cap")
		}},
		{"limit-is-max-int64", func(t *testing.T) {
			out, err := h.decompressLimit(good, math.MaxInt)
			require.NoError(t, err, "a limit that cannot take the extra byte")
			assert.NotEmpty(t, out)
		}},
		{"over-cap-then-bad-header", func(t *testing.T) {
			_, err := h.decompressLimit(overCap, 1024)
			require.Error(t, err, "over the cap")
			_, err = h.Decompress([]byte("not a zlib stream"))
			assert.ErrorIs(t, err, zlib.ErrHeader, "bad header after over the cap")
		}},
	}
	for _, s := range sequences {
		t.Run(s.name, func(t *testing.T) {
			s.steps(t)
			out, err := h.Decompress(good)
			require.NoError(t, err, "a good stream after the sequence")
			assert.Equal(t, "a payload that must survive a failed neighbour", string(out))
		})
	}
}
