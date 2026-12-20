package gsrserde

import (
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
)

// opaqueDefinition is the JSON schema the decode fixtures serve. Core never
// parses a JSON or Avro definition, so one opaque text stands for both.
const opaqueDefinition = `{"type":"object"}`

// newServingDecoder returns a decoder whose Glue fake serves one schema for
// every version id. Any other Glue call fails with ErrUnexpectedCall.
func newServingDecoder(t *testing.T, format types.DataFormat, definition string) (*GsrDecoder, *gluefake.Scripted) {
	t.Helper()
	glue := &gluefake.Scripted{OnGetSchemaVersion: gluefake.ServesSchema(format, definition)}
	dec, err := NewGsrDecoderForTest(glue, GsrDecoderOptions{RegistryName: "test-registry"})
	require.NoError(t, err, "decoder fixture")
	return dec, glue
}

// headerFrame is one input of the header product.
type headerFrame struct {
	name string
	data []byte
	body []byte // the body a valid frame decodes to
}

// headerFrames builds the 30 frames of the header product. Short frames are
// cut to 0, 1 or 17 bytes after the version and compression bytes are
// written. Full frames have an 18-byte header and a body. A 0x05 frame
// carries a real zlib stream of its body.
func headerFrames(t *testing.T) []headerFrame {
	t.Helper()
	versions := []byte{0x03, 0x02}
	compressions := []byte{0x00, 0x05, 0x01}
	var out []headerFrame
	for _, n := range []int{0, 1, 17} {
		for _, v := range versions {
			for _, c := range compressions {
				full := append([]byte{v, c}, make([]byte, 16)...)
				out = append(out, headerFrame{fmt.Sprintf("len=%d/version=0x%02x/compression=0x%02x", n, v, c), full[:n], nil})
			}
		}
	}
	for _, v := range versions {
		for _, c := range compressions {
			for _, body := range []string{"empty", "x"} {
				plain := []byte(strings.TrimPrefix(body, "empty"))
				payload := plain
				if c == 0x05 {
					payload = wire.Zlib(t, payload)
				}
				frame := wire.Build(t, testUUIDString, c, payload)
				frame[0] = v
				out = append(out, headerFrame{fmt.Sprintf("len=18+/version=0x%02x/compression=0x%02x/body=%s", v, c, body), frame, plain})
			}
		}
	}
	return out
}

// javaHeaderCheck is the check of Java isDataCompatible, written out: at
// least 18 bytes, version 3, compression 0 or 5, in that order. It returns
// the text of the first failing check, or "" for a valid header.
func javaHeaderCheck(f []byte) string {
	switch {
	case len(f) < 18:
		return fmt.Sprintf("size %d below minimum 18", len(f))
	case f[0] != 0x03:
		return "header version byte"
	case f[1] != 0x00 && f[1] != 0x05:
		return "compression byte"
	}
	return ""
}

// TestHeaderProduct runs every frame through every decode entry point. Each
// entry point gets a fresh decoder and Glue fake.
func TestHeaderProduct(t *testing.T) {
	for _, f := range headerFrames(t) {
		t.Run(f.name, func(t *testing.T) {
			bad := javaHeaderCheck(f.data)
			t.Run("DecodeWireFormat", func(t *testing.T) {
				id, c, payload, err := DecodeWireFormat(f.data)
				if bad != "" {
					checkHeaderRejected(t, err, bad, payload, 0, 0)
					return
				}
				require.NoError(t, err, "valid header")
				assert.Equal(t, testUUIDString, id, "version id")
				assert.Equal(t, f.data[1], c, "compression byte")
				assert.Equal(t, f.data[18:], payload, "payload left as written")
			})
			t.Run("CanDecodeData", func(t *testing.T) {
				dec, _ := newServingDecoder(t, types.DataFormatJson, opaqueDefinition)
				assert.Equal(t, bad == "", dec.CanDecodeData(f.data), "CanDecodeData")
			})
			t.Run("agreement", func(t *testing.T) {
				dec, _ := newServingDecoder(t, types.DataFormatJson, opaqueDefinition)
				_, _, _, err := DecodeWireFormat(f.data)
				assert.Equal(t, err == nil, dec.CanDecodeData(f.data), "CanDecodeData must agree with DecodeWireFormat")
			})
			t.Run("Decode", func(t *testing.T) {
				dec, glue := newServingDecoder(t, types.DataFormatJson, opaqueDefinition)
				got, err := dec.Decode(f.data)
				if bad != "" {
					checkHeaderRejected(t, err, bad, got, glue.Count("GetSchemaVersion"), 0)
					return
				}
				require.NoError(t, err, "Decode")
				assert.Equal(t, f.body, got, "decoded body")
				assert.Equal(t, 1, glue.Count("GetSchemaVersion"), "one Glue call")
			})
			t.Run("DecodeSchema", func(t *testing.T) {
				dec, glue := newServingDecoder(t, types.DataFormatJson, opaqueDefinition)
				schema, err := dec.DecodeSchema(f.data)
				if bad != "" {
					assert.Nil(t, schema, "schema of a bad frame")
					checkHeaderRejected(t, err, bad, nil, glue.Count("GetSchemaVersion"), 0)
					return
				}
				require.NoError(t, err, "DecodeSchema")
				assert.Equal(t, opaqueDefinition, schema.SchemaDefinition, "definition")
				assert.Equal(t, "JSON", schema.DataFormat, "data format")
				assert.Equal(t, testUUIDString, schema.SchemaVersionID, "version id")
				assert.Equal(t, "contract", schema.SchemaName, "schema name from the ARN")
				assert.Equal(t, 1, glue.Count("GetSchemaVersion"), "one Glue call")
			})
			t.Run("DecodeWithSchema", func(t *testing.T) {
				dec, glue := newServingDecoder(t, types.DataFormatJson, opaqueDefinition)
				got, schema, err := dec.DecodeWithSchema(f.data)
				if bad != "" {
					assert.Nil(t, schema, "schema of a bad frame")
					checkHeaderRejected(t, err, bad, got, glue.Count("GetSchemaVersion"), 0)
					return
				}
				require.NoError(t, err, "DecodeWithSchema")
				assert.Equal(t, f.body, got, "decoded body")
				assert.Equal(t, "JSON", schema.DataFormat, "data format")
				assert.Equal(t, 1, glue.Count("GetSchemaVersion"), "one Glue call")
			})
		})
	}
}

// checkHeaderRejected checks the error of a bad frame: ErrIncompatibleData
// and ErrGSR, the text of the first failing check, no output and no Glue
// call.
func checkHeaderRejected(t *testing.T, err error, text string, out []byte, calls, wantCalls int) {
	t.Helper()
	require.Error(t, err, "a bad header must fail")
	assert.ErrorIs(t, err, ErrIncompatibleData)
	assert.ErrorIs(t, err, ErrGSR)
	assert.Contains(t, err.Error(), text)
	assert.Nil(t, out, "no output for a bad header")
	assert.Equal(t, wantCalls, calls, "a bad header must not reach Glue")
}
