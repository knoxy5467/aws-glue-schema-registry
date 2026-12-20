// Package wire builds and reads Glue Schema Registry frames for test
// oracles. It writes the header bytes as literals and never calls the
// library, so a test that checks the library against it checks two
// independent codecs.
//
// A frame is the version byte 0x03, a compression byte (0x00 for none, 0x05
// for zlib), the 16 bytes of the schema version UUID. The frame ends with the body.
package wire

import (
	"bytes"
	"compress/zlib"
	"io"
	"testing"

	"github.com/google/uuid"
)

// Header bytes and length, written out as literals on purpose.
const (
	Version         byte = 0x03
	CompressionNone byte = 0x00
	CompressionZlib byte = 0x05
	HeaderLen            = 18
)

// Frame is a parsed frame.
type Frame struct {
	Version     byte
	Compression byte
	VersionID   string
	Body        []byte
}

// Build returns the frame for a version id, a compression byte and a body.
// It writes the body as given; zlib frames take Zlib(body).
func Build(t testing.TB, versionID string, compression byte, body []byte) []byte {
	t.Helper()
	id, err := uuid.Parse(versionID)
	if err != nil {
		t.Fatalf("wire.Build: version id %q: %v", versionID, err)
	}
	out := make([]byte, 0, HeaderLen+len(body))
	out = append(out, Version, compression)
	out = append(out, id[:]...)
	return append(out, body...)
}

// Parse splits a frame into its parts. It fails the test when the frame is
// shorter than the header. It does not check the version or compression
// byte; the caller compares them.
func Parse(t testing.TB, frame []byte) Frame {
	t.Helper()
	if len(frame) < HeaderLen {
		t.Fatalf("wire.Parse: frame has %d bytes, want at least %d", len(frame), HeaderLen)
	}
	id, err := uuid.FromBytes(frame[2:HeaderLen])
	if err != nil {
		t.Fatalf("wire.Parse: %v", err)
	}
	return Frame{
		Version:     frame[0],
		Compression: frame[1],
		VersionID:   id.String(),
		Body:        append([]byte{}, frame[HeaderLen:]...),
	}
}

// Zlib compresses data with the standard library at the default level.
func Zlib(t testing.TB, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := zlib.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		t.Fatalf("wire.Zlib: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("wire.Zlib: %v", err)
	}
	return buf.Bytes()
}

// Unzlib inflates a zlib stream with the standard library.
func Unzlib(t testing.TB, data []byte) []byte {
	t.Helper()
	r, err := zlib.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("wire.Unzlib: %v", err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("wire.Unzlib: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("wire.Unzlib: %v", err)
	}
	return out
}
