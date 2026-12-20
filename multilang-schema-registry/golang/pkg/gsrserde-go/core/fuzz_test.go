package gsrserde

import (
	"os"
	"path/filepath"
	"testing"
)

// addGoldenSeeds adds every golden fixture to the fuzz corpus. If keepHeader
// is false the 18-byte wire header is removed first.
func addGoldenSeeds(f *testing.F, keepHeader bool) {
	f.Helper()
	paths, err := filepath.Glob(filepath.Join("testdata", "golden", "*.bin"))
	if err != nil || len(paths) == 0 {
		f.Fatalf("no golden fixtures found: %v", err)
	}
	for _, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			f.Fatalf("read %s: %v", p, err)
		}
		if !keepHeader {
			if len(data) < WireFormatHeaderSize {
				continue
			}
			data = data[WireFormatHeaderSize:]
		}
		f.Add(data)
	}
}

func FuzzDecodeWireFormat(f *testing.F) {
	addGoldenSeeds(f, true)
	f.Add([]byte{})
	f.Add([]byte{WireFormatVersionByte})
	f.Add([]byte{0x04, 0x00, 0x01})

	f.Fuzz(func(t *testing.T, data []byte) {
		id, compressionByte, payload, err := DecodeWireFormat(data)
		if err != nil {
			return
		}
		// A frame that parses must re-encode to the same bytes.
		again, err := EncodeWireFormat(id, compressionByte, payload)
		if err != nil {
			t.Fatalf("re-encode of parsed frame failed: %v", err)
		}
		if string(again) != string(data) {
			t.Fatalf("re-encode mismatch:\n got % x\nwant % x", again, data)
		}
	})
}

func FuzzZlibDecompress(f *testing.F) {
	addGoldenSeeds(f, false)
	f.Add([]byte{})
	f.Add([]byte{0x78, 0x9c})
	if compressed, err := (ZlibCompressionHandler{}).Compress([]byte("seed payload")); err == nil {
		f.Add(compressed)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		out, err := ZlibCompressionHandler{}.Decompress(data)
		if err == nil && len(out) > maxDecompressedSize {
			t.Fatalf("decompressed %d bytes, over the %d cap", len(out), maxDecompressedSize)
		}

		// Whatever the input is, compressing it and inflating again is lossless.
		packed, err := ZlibCompressionHandler{}.Compress(data)
		if err != nil {
			t.Fatalf("compress: %v", err)
		}
		back, err := ZlibCompressionHandler{}.Decompress(packed)
		if err != nil {
			t.Fatalf("decompress of own output: %v", err)
		}
		if string(back) != string(data) {
			t.Fatalf("round trip mismatch for %d input bytes", len(data))
		}
	})
}

func FuzzStripMessageIndex(f *testing.F) {
	addGoldenSeeds(f, false)
	f.Add([]byte{})
	f.Add([]byte{0x00})
	f.Add([]byte{0x80, 0x01, 'h', 'i'})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0x0f})
	f.Add([]byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80})

	f.Fuzz(func(t *testing.T, data []byte) {
		_, rest, err := stripMessageIndex(data)
		if err != nil {
			return
		}
		// On success the remainder is a strict suffix of the input.
		if len(rest) >= len(data) {
			t.Fatalf("remainder of %d bytes is not shorter than input of %d", len(rest), len(data))
		}
		if string(rest) != string(data[len(data)-len(rest):]) {
			t.Fatalf("remainder is not a suffix of the input")
		}
	})
}
