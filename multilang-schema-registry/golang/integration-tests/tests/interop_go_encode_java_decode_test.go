//go:build integration

// Java <-> Go interop: Go encodes, Java decodes. Each subtest exercises
// matrix axes (format × compression).

package integration_tests

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/fakeglue"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/javasidecar"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// requireInterop skips the test in local mode when the JDK binary or the
// sidecar jar is missing. Container mode never skips here.
func requireInterop(t testing.TB) {
	t.Helper()
	requireInteropWith(t, javasidecar.DefaultJarPath)
}

// requireInteropWith is requireInterop with the jar lookup injected so a
// unit test can exercise the missing-jar branch without touching disk.
func requireInteropWith(t testing.TB, locateJar func() (string, error)) {
	t.Helper()
	mode, err := javasidecar.ModeFromEnv()
	if err != nil {
		t.Skipf("javasidecar: %v", err)
	}
	if mode != javasidecar.ModeLocal {
		return
	}
	bin := os.Getenv("GSR_INTEROP_JAVA")
	if bin == "" {
		bin = "java"
	}
	if _, err := exec.LookPath(bin); err != nil {
		t.Skipf("javasidecar: local mode requires %q on PATH (set GSR_INTEROP_MODE=container or GSR_INTEROP_JAVA=<path> to override)", bin)
	}
	if _, err := locateJar(); err != nil {
		t.Skipf("javasidecar: sidecar jar not built (run `make java-sidecar-build`): %v", err)
	}
}

// startInteropSidecar wires the launcher to t.Cleanup. Reused across the
// interop_*_test.go files.
func startInteropSidecar(ctx context.Context, t *testing.T) *javasidecar.Sidecar {
	t.Helper()
	requireInterop(t)
	return javasidecar.StartForTest(ctx, t, javasidecar.Options{
		StartTimeout: 30 * time.Second,
	})
}

// interopCase covers one (format x compression) cell. The record-type axis,
// such as generic and specific Avro, does not apply at this layer. The
// sidecar contract is the wire-format envelope, not the record body. The test
// pre-serializes its own payload bytes. It asserts that they round-trip byte
// for byte.
type interopCase struct {
	name        string
	format      string
	schema      string
	schemaName  string
	uuid        string
	compression string
}

// matrix flattens (format × compression) axes that this layer
// can exercise. Auto-register / pre-registered split is irrelevant here:
// the sidecar never calls Glue, so there's no "register" to flip.
var matrix = []interopCase{
	{name: "AVRO/NONE", format: "AVRO", schema: avroSchema, schemaName: "avro-interop", uuid: "11111111-1111-1111-1111-111111111111", compression: "NONE"},
	{name: "AVRO/ZLIB", format: "AVRO", schema: avroSchema, schemaName: "avro-interop", uuid: "22222222-2222-2222-2222-222222222222", compression: "ZLIB"},
	{name: "JSON/NONE", format: "JSON", schema: jsonSchema, schemaName: "json-interop", uuid: "33333333-3333-3333-3333-333333333333", compression: "NONE"},
	{name: "JSON/ZLIB", format: "JSON", schema: jsonSchema, schemaName: "json-interop", uuid: "44444444-4444-4444-4444-444444444444", compression: "ZLIB"},
	{name: "PROTOBUF/NONE", format: "PROTOBUF", schema: protoSchema, schemaName: "proto-interop", uuid: "55555555-5555-5555-5555-555555555555", compression: "NONE"},
	{name: "PROTOBUF/ZLIB", format: "PROTOBUF", schema: protoSchema, schemaName: "proto-interop", uuid: "66666666-6666-6666-6666-666666666666", compression: "ZLIB"},
}

const (
	avroSchema  = `{"type":"record","name":"R","fields":[{"name":"v","type":"string"}]}`
	jsonSchema  = `{"$schema":"http://json-schema.org/draft-07/schema#","type":"object"}`
	protoSchema = `syntax = "proto3"; message M { string v = 1; }`
)

// TestInterop_GoEncode_JavaDecode is, direction 1. For each matrix cell.
func TestInterop_GoEncode_JavaDecode(t *testing.T) {
	startCtx, startCancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer startCancel()
	sc := startInteropSidecar(startCtx, t)

	for _, tc := range matrix {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// Each parallel subtest owns its own context. Sharing the
			// parent's context would cancel once the outer test function
			// returns (subtests pause behind t.Parallel and run later,
			// so the parent's defer cancel() races them).
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			payload := []byte(strings.Repeat("interop-payload-", 4) + tc.name)
			compressionByte := compressionByteFor(tc.compression)

			payloadToFrame := payload
			if compressionByte == gsrcore.CompressionByteZlib {
				zh := gsrcore.ZlibCompressionHandler{}
				compressed, err := zh.Compress(payload)
				require.NoError(t, err)
				payloadToFrame = compressed
			}

			framed, err := gsrcore.EncodeWireFormat(tc.uuid, compressionByte, payloadToFrame)
			require.NoError(t, err)

			// Pre-seed the sidecar's in-memory store via /encode so the
			// /decode response below carries schema metadata. Without
			// this seed the test could still assert payload + UUID, but
			// would have to settle for nil schemaName/schemaDefinition.
			_, err = sc.Encode(ctx, javasidecar.EncodeRequest{
				Format:          tc.format,
				Schema:          tc.schema,
				SchemaName:      tc.schemaName,
				SchemaVersionID: tc.uuid,
				Payload:         []byte("seed"),
				Compression:     "NONE",
			})
			require.NoError(t, err)

			decoded, err := sc.Decode(ctx, framed)
			require.NoError(t, err)

			require.Equal(t, payload, decoded.Payload,
				"Java-decoded payload must equal the original (pre-compression) Go payload")
			require.Equal(t, tc.uuid, decoded.SchemaVersionID)
			require.Equal(t, tc.schemaName, decoded.SchemaName)
			require.Equal(t, tc.schema, decoded.SchemaDefinition)
			require.Equal(t, tc.format, decoded.DataFormat)
		})
	}
}

func compressionByteFor(compression string) byte {
	if strings.EqualFold(compression, "ZLIB") {
		return gsrcore.CompressionByteZlib
	}
	return gsrcore.CompressionByteNone
}

// A frame marked as zlib compressed whose body is not a valid zlib stream is
// rejected by both clients. Go returns an error matching ErrGSR. The Java
// sidecar answers HTTP 500 and names AWSSchemaRegistryException with a
// decompression message.
func TestInterop_CorruptZlibRejectedByBothClients(t *testing.T) {
	startCtx, startCancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer startCancel()
	sc := startInteropSidecar(startCtx, t)

	valid, err := gsrcore.ZlibCompressionHandler{}.Compress([]byte(strings.Repeat("interop-payload-", 8)))
	require.NoError(t, err)
	badChecksum := append([]byte(nil), valid...)
	badChecksum[len(badChecksum)-1] ^= 0xff

	cases := []struct {
		name string
		body []byte
	}{
		{"header bytes", []byte("this is not a zlib stream")},
		{"corrupted checksum", badChecksum},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			framed, err := gsrcore.EncodeWireFormat("77777777-7777-7777-7777-777777777777", gsrcore.CompressionByteZlib, tc.body)
			require.NoError(t, err)

			dec, err := gsrcore.NewGsrDecoderForTest(fakeglue.New(), gsrcore.GsrDecoderOptions{RegistryName: "default-registry"})
			require.NoError(t, err)
			_, _, goErr := dec.DecodeWithSchema(framed)
			require.Error(t, goErr)
			require.ErrorIs(t, goErr, gsrcore.ErrGSR)

			_, javaErr := sc.Decode(ctx, framed)
			require.Error(t, javaErr)
			require.Contains(t, javaErr.Error(), "500")
			require.Contains(t, javaErr.Error(), "AWSSchemaRegistryException")
			require.Contains(t, javaErr.Error(), "decompress")
		})
	}
}
