package wire

import (
	"bytes"
	"compress/zlib"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

// The header is written out by hand, so a change to the constants or to Build
// shows up here.
func TestBuild_WritesTheHeaderLiterally(t *testing.T) {
	frame := Build(t, "11223344-5566-7788-99aa-bbccddeeff00", 0x05, []byte("body"))
	want := []byte{0x03, 0x05,
		0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00,
		'b', 'o', 'd', 'y'}
	require.Equal(t, want, frame)
	require.Equal(t, 18, HeaderLen)
	require.Equal(t, []byte{0x03, 0x00, 0x05}, []byte{Version, CompressionNone, CompressionZlib})
}

func TestParse_ReadsWhatBuildWrote(t *testing.T) {
	bodies := []struct {
		name string
		body []byte
	}{
		{"body=nil", nil}, {"body=empty", []byte{}}, {"body=5-bytes", []byte("hello")}, {"body=300-bytes", bytes.Repeat([]byte{0xff}, 300)},
	}
	for _, tc := range bodies {
		t.Run(tc.name, func(t *testing.T) {
			frame := Build(t, "00000000-0000-0000-0000-000000000042", CompressionNone, tc.body)
			got := Parse(t, frame)
			require.Equal(t, Frame{Version: 0x03, Compression: 0x00, VersionID: "00000000-0000-0000-0000-000000000042", Body: append([]byte{}, tc.body...)}, got)
		})
	}
}

func TestZlib_RoundTripsThroughTheStandardLibrary(t *testing.T) {
	data := bytes.Repeat([]byte("abc"), 1000)
	compressed := Zlib(t, data)
	r, err := zlib.NewReader(bytes.NewReader(compressed))
	require.NoError(t, err)
	inflated, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, data, inflated)
	require.Equal(t, data, Unzlib(t, compressed))
	require.Less(t, len(compressed), len(data)/10)
}
