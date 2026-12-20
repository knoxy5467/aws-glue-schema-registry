package gsrserde

import (
	"bytes"
	"compress/zlib"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
)

// CompressionType is the configuration-level name for a compression scheme.
// Anchored to Java GlueSchemaRegistryConfiguration.compressionType (string),
// which accepts "NONE" and "ZLIB".
type CompressionType string

const (
	CompressionTypeNone CompressionType = "NONE"
	CompressionTypeZlib CompressionType = "ZLIB"
)

// ZlibCompressionHandler compresses zlib payloads at level 6, as Java's
// `new Deflater()` does, so the golden-byte fixtures match Java.
type ZlibCompressionHandler struct{}

// maxPooledBufferCap is the largest output buffer a pooled writer keeps.
const maxPooledBufferCap = 1 << 20

// zlibWriterState pairs a reusable zlib writer with the buffer it writes to.
// A zlib.Writer allocates about 1 MB of compressor state when created, which
// dominates the cost of compressing a small payload, so writers are reused.
type zlibWriterState struct {
	w   *zlib.Writer
	buf bytes.Buffer
}

var zlibWriterPool = sync.Pool{
	New: func() any {
		st := &zlibWriterState{}
		// NewWriter uses zlib.DefaultCompression, which the writer interprets
		// as Z_DEFAULT_COMPRESSION (level 6). Same default as Java's Deflater.
		st.w = zlib.NewWriter(&st.buf)
		return st
	},
}

func (ZlibCompressionHandler) Compress(data []byte) ([]byte, error) {
	st := zlibWriterPool.Get().(*zlibWriterState)
	st.buf.Reset()
	// Reset restores the writer to the state of a fresh writer at the same
	// level, so the output is byte-identical to an unpooled writer.
	st.w.Reset(&st.buf)
	if _, err := st.w.Write(data); err != nil {
		// A writer that failed mid-stream is not returned to the pool.
		return nil, fmt.Errorf("zlib write: %w", err)
	}
	if err := st.w.Close(); err != nil {
		return nil, fmt.Errorf("zlib close: %w", err)
	}
	// The buffer is reused by the next caller, so hand back a copy.
	out := bytes.Clone(st.buf.Bytes())
	if st.buf.Cap() > maxPooledBufferCap {
		// Do not keep an oversized buffer alive in the pool.
		st.buf = bytes.Buffer{}
	}
	zlibWriterPool.Put(st)
	return out, nil
}

// maxDecompressedSize is the default cap on one inflate, for every format.
// The maxDecompressedBytes key raises or lowers it for one decoder.
const maxDecompressedSize = 64 << 20

// errDecompress wraps a zlib failure in ErrGSR and keeps the cause reachable.
func errDecompress(cause error) error {
	return fmt.Errorf("%w: failed to decompress data: %w", ErrGSR, cause)
}

// zlibReaderState is a reusable zlib reader and the input it reads from.
type zlibReaderState struct {
	r  io.ReadCloser
	in bytes.Reader
}

var zlibReaderPool sync.Pool

// acquireZlibReader returns a reader positioned at the start of data. A pooled
// reader is re-targeted with zlib.Resetter, which keeps its 32 KiB window and
// decoder tables. The returned error is the zlib header error, unwrapped.
func acquireZlibReader(data []byte) (*zlibReaderState, error) {
	if st, ok := zlibReaderPool.Get().(*zlibReaderState); ok {
		st.in.Reset(data)
		if rs, ok := st.r.(zlib.Resetter); ok {
			if err := rs.Reset(&st.in, nil); err != nil {
				releaseZlibReader(st, false)
				return nil, err
			}
			return st, nil
		}
	}
	st := &zlibReaderState{}
	st.in.Reset(data)
	r, err := zlib.NewReader(&st.in)
	if err != nil {
		return nil, err
	}
	st.r = r
	return st, nil
}

// releaseZlibReader drops the reference to the input and, when reusable,
// returns the reader to the pool.
func releaseZlibReader(st *zlibReaderState, reuse bool) {
	st.in.Reset(nil)
	if reuse {
		zlibReaderPool.Put(st)
	}
}

// Decompress inflates data. Every failure, including output larger than
// maxDecompressedSize, returns an error wrapping ErrGSR.
func (h ZlibCompressionHandler) Decompress(data []byte) ([]byte, error) {
	return h.decompressLimit(data, maxDecompressedSize)
}

// decompressLimit inflates data and fails when the output is over limit bytes.
func (ZlibCompressionHandler) decompressLimit(data []byte, limit int) (out []byte, err error) {
	st, err := acquireZlibReader(data)
	if err != nil {
		return nil, errDecompress(fmt.Errorf("zlib NewReader: %w", err))
	}
	defer func() {
		cerr := st.r.Close()
		if cerr != nil && err == nil {
			out, err = nil, errDecompress(fmt.Errorf("zlib close: %w", cerr))
		}
		// Only a reader that inflated cleanly and closed cleanly is reused.
		releaseZlibReader(st, cerr == nil && err == nil)
	}()

	// Read one byte past the limit to tell an overrun from an exact fit. The
	// extra byte is skipped when it would overflow.
	readLimit := int64(limit)
	if readLimit < math.MaxInt64 {
		readLimit++
	}
	out, err = io.ReadAll(io.LimitReader(st.r, readLimit))
	if err != nil {
		return nil, errDecompress(fmt.Errorf("zlib read: %w", err))
	}
	if len(out) > limit {
		return nil, fmt.Errorf("%w: decompressed payload exceeds %d bytes", ErrGSR, limit)
	}
	return out, nil
}

// compress compresses payload as the configured type asks and returns the
// compression byte for the wire header. NONE and the empty name leave the
// payload as it is. Errors are serialization failures.
func compress(t CompressionType, payload []byte) ([]byte, byte, error) {
	switch CompressionType(strings.ToUpper(string(t))) {
	case "", CompressionTypeNone:
		return payload, CompressionByteNone, nil
	case CompressionTypeZlib:
		out, err := ZlibCompressionHandler{}.Compress(payload)
		if err != nil {
			return nil, 0, serializationFailure("compress payload", err)
		}
		return out, CompressionByteZlib, nil
	default:
		return nil, 0, serializationFailure("compression handler",
			fmt.Errorf("unsupported compression type %q (want one of NONE, ZLIB)", t))
	}
}

// decompress undoes the compression that the header byte names. An unknown
// byte is ErrIncompatibleData. A limit of zero or less selects the default.
func decompress(b byte, payload []byte, limit int) ([]byte, error) {
	if limit <= 0 {
		limit = maxDecompressedSize
	}
	switch b {
	case CompressionByteNone:
		return payload, nil
	case CompressionByteZlib:
		out, err := ZlibCompressionHandler{}.decompressLimit(payload, limit)
		if err != nil {
			return nil, fmt.Errorf("decompress payload: %w", err)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("%w: unsupported compression byte %#x", ErrIncompatibleData, b)
	}
}
