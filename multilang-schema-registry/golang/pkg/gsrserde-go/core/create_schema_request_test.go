package gsrserde

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const createdVersionID = "66666666-6666-6666-6666-666666666666"

// fakeGlueService answers the calls that a first encode of a new schema makes.
// It keeps the JSON body of every CreateSchema request.
type fakeGlueService struct {
	mu            sync.Mutex
	createSchemas []map[string]any
}

func (f *fakeGlueService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	switch r.Header.Get("X-Amz-Target") {
	case "AWSGlue.GetSchemaByDefinition":
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"__type":"EntityNotFoundException","Message":"Schema is not found."}`))
	case "AWSGlue.CreateSchema":
		var request map[string]any
		_ = json.Unmarshal(body, &request)
		f.mu.Lock()
		f.createSchemas = append(f.createSchemas, request)
		f.mu.Unlock()
		_, _ = w.Write([]byte(`{"SchemaVersionId":"` + createdVersionID + `","SchemaVersionStatus":"AVAILABLE"}`))
	default:
		_, _ = w.Write([]byte(`{}`))
	}
}

// A new schema's CreateSchema request carries the configured fields. The
// request comes off the wire, so the check covers the path from the
// configuration keys to the Glue input. Every compatibility value is
// sent in upper case, and half of them are configured in lower case. Tags are
// absent without tags.* keys. The description is the configured text, or the
// default text built from the region and the registry name.
func TestCreateSchema_RequestCarriesConfiguredFields(t *testing.T) {
	compatibilities := []string{"NONE", "DISABLED", "BACKWARD", "BACKWARD_ALL", "FORWARD", "FORWARD_ALL", "FULL", "FULL_ALL"}
	for i, compat := range compatibilities {
		configured := compat
		if i%2 == 0 {
			configured = strings.ToLower(compat)
		}
		for _, tags := range []string{"absent", "team+env"} {
			for _, desc := range []string{"absent", "explicit"} {
				t.Run("compatibility="+configured+"/tags="+tags+"/description="+desc, func(t *testing.T) {
					useTestRegion(t)
					fake := &fakeGlueService{}
					srv := httptest.NewServer(fake)
					defer srv.Close()

					in := map[string]string{
						ConfigKeyEndpoint:               srv.URL,
						ConfigKeyRegistryName:           "orders-registry",
						ConfigKeyCompatibility:          configured,
						ConfigKeySchemaAutoRegistration: "true",
					}
					if tags != "absent" {
						in["tags.team"], in["tags.env"] = "payments", "beta"
					}
					wantDescription := "DEFAULT-DESCRIPTION-us-east-1-orders-registry"
					if desc == "explicit" {
						in[ConfigKeyDescription], wantDescription = "orders schema", "orders schema"
					}
					enc, err := NewGsrEncoder(in)
					require.NoError(t, err)
					defer enc.Close()

					out, err := enc.Encode([]byte(`{}`), "orders-topic", &Schema{
						SchemaName:       "orders",
						DataFormat:       "JSON",
						SchemaDefinition: `{"type":"object"}`,
					})
					require.NoError(t, err)
					require.Equal(t, createdVersionID[:8], uuidPrefix(t, out))

					fake.mu.Lock()
					defer fake.mu.Unlock()
					require.Len(t, fake.createSchemas, 1)
					request := fake.createSchemas[0]
					assert.Equal(t, "orders", request["SchemaName"])
					assert.Equal(t, "JSON", request["DataFormat"])
					assert.Equal(t, `{"type":"object"}`, request["SchemaDefinition"])
					assert.Equal(t, compat, request["Compatibility"])
					assert.Equal(t, wantDescription, request["Description"])
					assert.Equal(t, map[string]any{"RegistryName": "orders-registry"}, request["RegistryId"])
					if tags == "absent" {
						assert.NotContains(t, request, "Tags", "an empty tag set is not sent")
					} else {
						assert.Equal(t, map[string]any{"team": "payments", "env": "beta"}, request["Tags"])
					}
				})
			}
		}
	}
}

// uuidPrefix returns the first four bytes of the schema version id in a frame,
// as hex.
func uuidPrefix(t *testing.T, frame []byte) string {
	t.Helper()
	require.GreaterOrEqual(t, len(frame), WireFormatHeaderSize)
	const hexDigits = "0123456789abcdef"
	var out []byte
	for _, b := range frame[2:6] {
		out = append(out, hexDigits[b>>4], hexDigits[b&0x0f])
	}
	return string(out)
}
