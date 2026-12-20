package gsrserde

import (
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The constructors build a client from a region key alone.
func TestNewGsrClients_Succeed(t *testing.T) {
	config := map[string]string{ConfigKeyRegion: "us-east-1"}
	for _, tc := range []struct {
		name  string
		build func() (io.Closer, error)
	}{
		{"decoder", func() (io.Closer, error) { return NewGsrDecoder(config) }},
		{"encoder", func() (io.Closer, error) { return NewGsrEncoder(config) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			useTestRegion(t)
			client, err := tc.build()
			require.NoError(t, err)
			assert.NotNil(t, client)
			assert.NoError(t, client.Close())
		})
	}
}
