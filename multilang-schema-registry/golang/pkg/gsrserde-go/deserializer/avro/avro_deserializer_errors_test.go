package avro

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

const malformedSchema = `{"type":"record","name":"TestRecord","fields":[{"name":"message","type":"string"}]}`

// malformedBody is a varint that decodes to a string length near 2^31,
// beyond the byte limit.
var malformedBody = []byte{0xFE, 0xFF, 0xFF, 0xFF, 0x0F}

// decodeMalformed is the fixture of the malformed-payload cells. It builds
// its own deserializer.
func decodeMalformed(t *testing.T) (interface{}, error) {
	t.Helper()
	d, err := NewAvroDeserializer(&common.Configuration{})
	require.NoError(t, err)
	return d.Deserialize(malformedBody, schemaOf(malformedSchema))
}

// The four legacy tests keep their names as subtests. Each one calls the
// fixture and checks its own result, wrapper and error chain, one nested
// subtest for each sentinel.
func TestAvroDeserializer_MalformedPayload(t *testing.T) {
	rows := []struct {
		name string
		// result and wrapper select the result and wrapper checks.
		result, wrapper bool
		is              map[string]error
	}{
		{"TestAvroDeserializer_MalformedBytes_SurfacesTypedError", true, true, nil},
		{"TestAvroDeserializer_Malformed_PreservesErrDeserializationFailed", false, false, map[string]error{
			"ErrDeserializationFailed": ErrDeserializationFailed, "ErrMalformedAvro": gsrcore.ErrMalformedAvro, "ErrGSR": gsrcore.ErrGSR}},
		{"TestAvroDeserializer_Malformed_SurfacesMalformedAvroSentinel", true, true, map[string]error{
			"ErrMalformedAvro": gsrcore.ErrMalformedAvro, "ErrGSR": gsrcore.ErrGSR}},
		{"TestAvroDeserializer_MalformedPayloadReachesEverySentinel", false, false, map[string]error{
			"ErrDeserialization": ErrDeserialization, "ErrDeserializationFailed": ErrDeserializationFailed,
			"ErrInvalidAvroData": ErrInvalidAvroData, "ErrMalformedAvro": gsrcore.ErrMalformedAvro}},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			got, err := decodeMalformed(t)
			require.Error(t, err, "malformed Avro must surface as an error")
			if tc.result {
				assert.Nil(t, got, "no result on a decode failure")
			}
			if tc.wrapper {
				var typed *AvroDeserializationError
				require.ErrorAs(t, err, &typed)
				assert.NotNil(t, typed.Cause, "the hamba error stays for diagnostics")
			}
			for name, target := range tc.is {
				t.Run("is="+name, func(t *testing.T) {
					assert.ErrorIs(t, err, target)
				})
			}
		})
	}
}
