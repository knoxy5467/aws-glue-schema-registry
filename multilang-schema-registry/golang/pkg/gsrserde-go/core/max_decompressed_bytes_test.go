package gsrserde

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecode_MaxDecompressedBytesRaisesCap(t *testing.T) {
	useTestRegion(t)
	_, endpoint := newCountingGlue(t)
	size := maxDecompressedSize + 1
	frame, err := EncodeWireFormat(countingGlueVersionID, CompressionByteZlib, zlibOfZeros(t, size))
	require.NoError(t, err)

	t.Run("the default cap rejects the payload", func(t *testing.T) {
		dec, err := NewGsrDecoder(map[string]string{ConfigKeyEndpoint: endpoint})
		require.NoError(t, err)
		defer dec.Close()
		_, err = dec.Decode(frame)
		assert.ErrorIs(t, err, ErrGSR)
		assert.Contains(t, err.Error(), "exceeds 67108864 bytes")
	})

	t.Run("a larger cap accepts it", func(t *testing.T) {
		dec, err := NewGsrDecoder(map[string]string{
			ConfigKeyEndpoint:             endpoint,
			ConfigKeyMaxDecompressedBytes: "70000000",
		})
		require.NoError(t, err)
		defer dec.Close()
		out, err := dec.Decode(frame)
		require.NoError(t, err)
		assert.Len(t, out, size)
	})

	t.Run("a smaller cap rejects a small payload", func(t *testing.T) {
		small, err := EncodeWireFormat(countingGlueVersionID, CompressionByteZlib, zlibOfZeros(t, 2048))
		require.NoError(t, err)
		dec, err := NewGsrDecoder(map[string]string{
			ConfigKeyEndpoint:             endpoint,
			ConfigKeyMaxDecompressedBytes: "1024",
		})
		require.NoError(t, err)
		defer dec.Close()
		_, err = dec.Decode(small)
		assert.ErrorIs(t, err, ErrGSR)
		assert.Contains(t, err.Error(), "exceeds 1024 bytes")
	})
}

func TestConfig_MaxDecompressedBytesInvalid(t *testing.T) {
	useTestRegion(t)
	for _, value := range []string{"0", "-1", "abc", "1.5", "99999999999999999999"} {
		_, err := LoadConfigFromMap(map[string]string{ConfigKeyMaxDecompressedBytes: value})
		assert.ErrorIs(t, err, ErrInvalidMaxDecompressedBytes, value)
		assert.ErrorIs(t, err, ErrGSR, value)
	}

	cfg, err := LoadConfigFromMap(map[string]string{})
	require.NoError(t, err)
	assert.Equal(t, maxDecompressedSize, cfg.MaxDecompressedBytes)

	cfg, err = LoadConfigFromMap(map[string]string{ConfigKeyMaxDecompressedBytes: "4096"})
	require.NoError(t, err)
	assert.Equal(t, 4096, cfg.MaxDecompressedBytes)
}
