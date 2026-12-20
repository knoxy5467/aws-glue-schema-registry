package gsrserde

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The Java client adds autoreg, compress, secdeser and app flags and the
// library version to the User-Agent header of every Glue request. Each cell
// reads the header off the wire at a local endpoint. It does so for the
// encoder and for the decoder. The literals below are what Java prints.
func TestUserAgent_CarriesJavaTelemetryFlags(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config map[string]string
		token  string
		app    string
	}{
		{
			name:   "defaults",
			config: map[string]string{},
			token:  "autoreg/0:compress/0:secdeser/0:app/default/3.0.1",
			app:    "glue-schema-registry-go/default",
		},
		{
			name:   "auto registration on",
			config: map[string]string{ConfigKeySchemaAutoRegistration: "true"},
			token:  "autoreg/1:compress/0:secdeser/0:app/default/3.0.1",
			app:    "glue-schema-registry-go/default",
		},
		{
			name:   "auto registration not true",
			config: map[string]string{ConfigKeySchemaAutoRegistration: "yes"},
			token:  "autoreg/0:compress/0:secdeser/0:app/default/3.0.1",
			app:    "glue-schema-registry-go/default",
		},
		{
			name:   "zlib in any letter case",
			config: map[string]string{ConfigKeyCompressionType: "zlib"},
			token:  "autoreg/0:compress/1:secdeser/0:app/default/3.0.1",
			app:    "glue-schema-registry-go/default",
		},
		{
			name:   "compression NONE",
			config: map[string]string{ConfigKeyCompressionType: "NONE"},
			token:  "autoreg/0:compress/0:secdeser/0:app/default/3.0.1",
			app:    "glue-schema-registry-go/default",
		},
		{
			name:   "retired compressionType key",
			config: map[string]string{"compressionType": "ZLIB"},
			token:  "autoreg/0:compress/0:secdeser/0:app/default/3.0.1",
			app:    "glue-schema-registry-go/default",
		},
		{
			name:   "named application",
			config: map[string]string{ConfigKeyUserAgentApp: "orders-service"},
			token:  "autoreg/0:compress/0:secdeser/0:app/orders-service/3.0.1",
			app:    "glue-schema-registry-go/orders-service",
		},
		{
			name:   "secondary deserializer key set",
			config: map[string]string{"secondaryDeserializer": "x.Y"},
			token:  "autoreg/0:compress/0:secdeser/1:app/default/3.0.1",
			app:    "glue-schema-registry-go/default",
		},
		{
			name:   "all flags",
			config: map[string]string{ConfigKeySchemaAutoRegistration: "TRUE", ConfigKeyCompressionType: "ZLIB", "secondaryDeserializer": "x.Y", ConfigKeyUserAgentApp: "a"},
			token:  "autoreg/1:compress/1:secdeser/1:app/a/3.0.1",
			app:    "glue-schema-registry-go/a",
		},
		{
			name:   "characters a header cannot carry",
			config: map[string]string{ConfigKeyUserAgentApp: "my app\r\n"},
			token:  "autoreg/0:compress/0:secdeser/0:app/my_app__/3.0.1",
			app:    "glue-schema-registry-go/",
		},
	} {
		for _, e := range injectedEntries {
			t.Run("entry="+e.name+"/config="+tc.name, func(t *testing.T) {
				useTestRegion(t)
				glue, endpoint := newCountingGlue(t)
				config := map[string]string{ConfigKeyEndpoint: endpoint}
				for k, v := range tc.config {
					config[k] = v
				}
				run, closeIt, err := e.open(t, config)
				require.NoError(t, err)
				defer closeIt()
				_, err = run()
				require.NoError(t, err)

				agents := glue.userAgents()
				require.Len(t, agents, 1, "one request reaches Glue")
				assert.Contains(t, agents[0], tc.app)
				assert.Contains(t, agents[0], tc.token, "the header carries the token")
				tokens := strings.Count(agents[0], tc.token)
				assert.Equal(t, 1, tokens, "the token is added once")
				assert.True(t, strings.HasSuffix(agents[0], tc.token), "the token ends the header")
				assert.NotContains(t, agents[0], "\n")
			})
		}
	}
}
