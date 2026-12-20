package gsrserde

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecodeWithSchema_ProtobufSchemaCopyIsPerCall(t *testing.T) {
	dec, _ := newDecodeTestDecoder(t, decodeTestProtoSchema, types.DataFormatProtobuf)
	frame := createValidGSRData(t, testUUIDString, []byte{0x02, 0x0a, 0x01, 'x'})

	_, first, err := dec.DecodeWithSchema(frame)
	require.NoError(t, err)
	_, second, err := dec.DecodeWithSchema(frame)
	require.NoError(t, err)
	require.NotSame(t, first, second)

	first.AdditionalInfo = "changed by the caller"
	assert.Equal(t, "demo.Zeta", second.AdditionalInfo)
}

// Decode drops the schema, so it must not pay for the copy that
// DecodeWithSchema makes for PROTOBUF. Its allocations match those of a
// format that returns the cached schema as is.
func TestDecode_ProtobufMakesNoSchemaCopy(t *testing.T) {
	protoDec, _ := newDecodeTestDecoder(t, decodeTestProtoSchema, types.DataFormatProtobuf)
	jsonDec, _ := newDecodeTestDecoder(t, `{"type":"object"}`, types.DataFormatJson)
	protoFrame := createValidGSRData(t, testUUIDString, []byte{0x00, 0x0a, 0x01, 'x'})
	jsonFrame := createValidGSRData(t, testUUIDString, []byte(`{"a":1}`))

	// Fill both caches before counting.
	_, err := protoDec.Decode(protoFrame)
	require.NoError(t, err)
	_, err = jsonDec.Decode(jsonFrame)
	require.NoError(t, err)

	run := func(dec *GsrDecoder, frame []byte) float64 {
		return testing.AllocsPerRun(200, func() {
			if _, err := dec.Decode(frame); err != nil {
				t.Fatal(err)
			}
		})
	}
	assert.Equal(t, run(jsonDec, jsonFrame), run(protoDec, protoFrame))
}
