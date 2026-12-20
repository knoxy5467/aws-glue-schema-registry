//go:build integration

package integration_tests

import (
	"bytes"
	"context"
	"math/rand/v2"
	"sort"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/clients"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/kafkaharness"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
)

// adapterCtors is the single source of truth for which Kafka clients the
// transport product exercises.
var adapterCtors = map[string]func(t *testing.T, bootstrap string) clients.Adapter{}

// registerAdapter is called from each adapter's *_register_test.go
// init(). Panics on duplicate registration so a copy-paste error
// surfaces at the first `go test` invocation rather than silently
// overwriting an entry.
func registerAdapter(name string, ctor func(t *testing.T, bootstrap string) clients.Adapter) {
	if _, exists := adapterCtors[name]; exists {
		panic("registerAdapter: duplicate registration for " + name)
	}
	adapterCtors[name] = ctor
}

// adapterFor looks up the requested adapter in the registry and
// builds it. t.Cleanup is the constructor's responsibility.
func adapterFor(t *testing.T, name string, bootstrap string) clients.Adapter {
	t.Helper()
	ctor, ok := adapterCtors[name]
	if !ok {
		t.Fatalf("adapterFor: unknown client %q (registered: %v)", name, sortedKeys(adapterCtors))
	}
	return ctor(t, bootstrap)
}

func sortedKeys(m map[string]func(t *testing.T, bootstrap string) clients.Adapter) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// byteClass is one payload of the transport product.
type byteClass struct {
	name  string
	build func(testing.TB) []byte
}

// byteClasses are the payloads a client must carry unchanged. A client sees
// opaque bytes, so format and compression do not interact with it. The
// in-process matrix covers those. These classes cover what a client can get
// wrong: an empty body, binary safety, size limits and a zlib-looking body.
var byteClasses = []byteClass{
	{"header-only", func(t testing.TB) []byte {
		return wire.Build(t, "00010203-0405-0607-0809-0a0b0c0d0e0f", wire.CompressionNone, nil)
	}},
	{"all-byte-values", func(testing.TB) []byte {
		out := make([]byte, 0, 1024)
		for rep := 0; rep < 4; rep++ {
			for b := 0; b < 256; b++ {
				out = append(out, byte(b))
			}
		}
		return out
	}},
	{"random-256KiB", func(testing.TB) []byte { return randomBytes(256 << 10) }},
	{"zlib-looking-5KiB", func(testing.TB) []byte { return append([]byte{0x78, 0x9c}, randomBytes(5<<10)...) }},
}

// randomBytes returns n bytes from a fixed seed, so a failure repeats.
func randomBytes(n int) []byte {
	rng := rand.New(rand.NewPCG(1, 2))
	out := make([]byte, n)
	for i := range out {
		out[i] = byte(rng.Uint32())
	}
	return out
}

// suiteClients maps a client to the suite entry point that runs its cells.
// TestRoundTrip_Matrix runs the clients that no suite owns.
var suiteClients = map[string]string{
	"sarama":    "TestSaramaIntegrationSuite",
	"confluent": "TestConfluentKafkaIntegrationSuite",
}

// runTransportCells produces each byte class through each named client and
// consumes it back. It needs Docker for the broker. It does not call Glue.
func runTransportCells(t *testing.T, clientNames ...string) {
	t.Helper()
	requireAWSIntegration(t)
	broker := kafkaharness.Start(context.Background(), t)
	for _, name := range clientNames {
		for _, class := range byteClasses {
			t.Run("client="+name+"/bytes="+class.name, func(t *testing.T) {
				t.Parallel()
				adapter := adapterFor(t, name, broker.Bootstrap)
				ctx, cancel := scenarioCtx(t)
				defer cancel()
				topic := scenarioTopicName(t)
				sent := class.build(t)

				require.NoError(t, adapter.Produce(ctx, topic, []byte("k"), sent))
				got, err := adapter.Consume(ctx, topic)
				require.NoError(t, err)
				require.NotEmpty(t, got)
				require.Len(t, got, len(sent), "consumed length")
				require.True(t, bytes.Equal(sent, got), "consumed bytes differ from the produced bytes")

				// Each Consume is independent, so a second one reads the same message.
				again, err := adapter.Consume(ctx, topic)
				require.NoError(t, err)
				require.True(t, bytes.Equal(sent, again), "second consume differs from the produced bytes")
				require.NoError(t, adapter.Close())
				require.NoError(t, adapter.Close(), "Close must be idempotent")
			})
		}
	}
}

// TestRoundTrip_Matrix runs the transport product for every registered
// client that no suite entry point owns.
func TestRoundTrip_Matrix(t *testing.T) {
	var names []string
	for _, name := range sortedKeys(adapterCtors) {
		if _, owned := suiteClients[name]; !owned {
			names = append(names, name)
		}
	}
	runTransportCells(t, names...)
}

// TestSaramaIntegrationSuite runs the sarama cells.
func TestSaramaIntegrationSuite(t *testing.T) { runTransportCells(t, "sarama") }
