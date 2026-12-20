package gsrserde

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const countingGlueVersionID = "77777777-7777-7777-7777-777777777777"

// countingGlue is a Glue endpoint that answers every lookup with one AVAILABLE
// schema version. It counts the calls of each operation and keeps the
// User-Agent header of every request.
type countingGlue struct {
	mu     sync.Mutex
	calls  map[string]int
	agents []string
}

func (g *countingGlue) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	op := strings.TrimPrefix(r.Header.Get("X-Amz-Target"), "AWSGlue.")
	g.mu.Lock()
	if g.calls == nil {
		g.calls = map[string]int{}
	}
	g.calls[op]++
	g.agents = append(g.agents, r.Header.Get("User-Agent"))
	g.mu.Unlock()

	w.Header().Set("Content-Type", "application/x-amz-json-1.1")
	switch op {
	case "GetSchemaByDefinition":
		_, _ = w.Write([]byte(`{"SchemaVersionId":"` + countingGlueVersionID + `","Status":"AVAILABLE"}`))
	case "GetSchemaVersion":
		_, _ = w.Write([]byte(`{"SchemaVersionId":"` + countingGlueVersionID + `","SchemaDefinition":"{\"type\":\"object\"}",` +
			`"DataFormat":"JSON","Status":"AVAILABLE","SchemaArn":"arn:aws:glue:us-east-1:123456789012:schema/registry/orders"}`))
	default:
		_, _ = w.Write([]byte(`{}`))
	}
}

func (g *countingGlue) count(op string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.calls[op]
}

// userAgents returns the User-Agent header of every request, oldest first.
func (g *countingGlue) userAgents() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.agents...)
}

// newCountingGlue starts a countingGlue endpoint that closes with the test.
func newCountingGlue(t *testing.T) (*countingGlue, string) {
	t.Helper()
	g := &countingGlue{}
	srv := httptest.NewServer(g)
	t.Cleanup(srv.Close)
	return g, srv.URL
}

// The endpoint answers each operation with the literal body below and counts
// the call. An operation that it does not know gets an empty object. A cell
// starts its own endpoint, so no count carries over between cells.
func TestCountingGlue_Answers(t *testing.T) {
	for _, tc := range []struct {
		op   string
		body string
	}{
		{"GetSchemaByDefinition", `{"SchemaVersionId":"77777777-7777-7777-7777-777777777777","Status":"AVAILABLE"}`},
		{"GetSchemaVersion", `{"SchemaVersionId":"77777777-7777-7777-7777-777777777777","SchemaDefinition":"{\"type\":\"object\"}",` +
			`"DataFormat":"JSON","Status":"AVAILABLE","SchemaArn":"arn:aws:glue:us-east-1:123456789012:schema/registry/orders"}`},
		{"CreateSchema", `{}`},
	} {
		t.Run("op="+tc.op, func(t *testing.T) {
			g, url := newCountingGlue(t)
			req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(`{}`))
			require.NoError(t, err)
			req.Header.Set("X-Amz-Target", "AWSGlue."+tc.op)
			req.Header.Set("User-Agent", "probe/1")
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)

			assert.Equal(t, tc.body, string(body))
			assert.Equal(t, "application/x-amz-json-1.1", resp.Header.Get("Content-Type"))
			assert.Equal(t, 1, g.count(tc.op))
			assert.Equal(t, []string{"probe/1"}, g.userAgents())
			for _, other := range []string{"GetSchemaByDefinition", "GetSchemaVersion", "CreateSchema"} {
				if other != tc.op {
					assert.Zero(t, g.count(other), "calls of %s", other)
				}
			}
		})
	}
}
