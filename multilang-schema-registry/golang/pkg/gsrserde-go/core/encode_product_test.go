package gsrserde

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
)

// encodeKind is one schema kind. names lists every message the definition
// declares; the oracle orders them itself.
type encodeKind struct {
	name, format, def, message string
	names                      []string
}

// generatedProto declares messages gen.M000, gen.M001, ... in sorted order.
func generatedProto(n int) (string, []string) {
	def, names := "syntax = \"proto3\";\npackage gen;\n", make([]string, n)
	for i := range names {
		def += fmt.Sprintf("message M%03d {}\n", i)
		names[i] = fmt.Sprintf("gen.M%03d", i)
	}
	return def, names
}

func encodeKinds() []encodeKind {
	big, bigNames := generatedProto(130)
	const head = "syntax = \"proto3\";\n"
	return []encodeKind{
		{name: "json", format: "JSON", def: `{"type":"object"}`},
		{"protobuf-index-0", "PROTOBUF", head + "package enc.single;\nmessage Test { string name = 1; }\n",
			"enc.single.Test", []string{"enc.single.Test"}},
		{"protobuf-nested-index-1", "PROTOBUF", head + "package enc.nested;\nmessage B {\n  message C {}\n  message A {}\n}\n",
			"enc.nested.B.A", []string{"enc.nested.B", "enc.nested.B.C", "enc.nested.B.A"}},
		{"protobuf-index-129-of-130", "PROTOBUF", big, "gen.M129", bigNames},
	}
}

// mixedPayload is n bytes: a compressible run, then seeded random bytes.
func mixedPayload(n int) []byte {
	out, r := bytes.Repeat([]byte("abcdefg"), n/7+1)[:n], rand.New(rand.NewPCG(1, 2))
	for i := n / 2; i < n; i++ {
		out[i] = byte(r.UintN(256))
	}
	return out
}

// sortedIndex is the position of message among the names in plain string
// order, the order Java's message index uses.
func sortedIndex(t *testing.T, names []string, message string) uint64 {
	t.Helper()
	i, found := slices.BinarySearch(slices.Sorted(slices.Values(names)), message)
	require.True(t, found, "fixture: %s not declared", message)
	return uint64(i)
}

// TestEncode_WireProduct is the product of schema kind x compression name x
// payload. Each row encodes on a fresh encoder, checks the frame against
// literals and stdlib codecs, then decodes it on a fresh primed decoder.
func TestEncode_WireProduct(t *testing.T) {
	compressionByte := map[string]byte{"": 0x00, "NONE": 0x00, "ZLIB": 0x05, "zlib": 0x05}
	payloads := []struct {
		name string
		data []byte
	}{{"empty", []byte{}}, {"hello", []byte("hello")}, {"mixed-70000", mixedPayload(70000)}}
	versionID := uuidN(2)
	encoder := func(t *testing.T, compression string) *GsrEncoder {
		enc, m := newTestEncoder(t, withCompression(compression))
		onLookup(m, &glue.GetSchemaByDefinitionOutput{
			SchemaVersionId: aws.String(versionID), Status: types.SchemaVersionStatusAvailable}, nil)
		return enc
	}

	for _, kind := range encodeKinds() {
		for _, compression := range []string{"", "NONE", "ZLIB", "zlib", "LZ4"} {
			for _, p := range payloads {
				name := fmt.Sprintf("kind=%s/compression=%s/payload=%s", kind.name, cmp.Or(compression, "empty"), p.name)
				t.Run(name, func(t *testing.T) {
					schema := &Schema{SchemaName: "orders", DataFormat: kind.format,
						SchemaDefinition: kind.def, AdditionalInfo: kind.message}
					frame, err := encoder(t, compression).Encode(p.data, "orders-topic", schema)

					wantByte, supported := compressionByte[compression]
					if !supported {
						require.Error(t, err, "%s: unsupported compression must fail", name)
						require.Nil(t, frame, name)
						require.ErrorIs(t, err, ErrGSR, name)
						require.Contains(t, err.Error(), "compression handler", name)
						require.Contains(t, err.Error(), `unsupported compression type "LZ4"`, name)
						return
					}
					require.NoError(t, err, name)
					require.NotNil(t, frame, name)

					f := wire.Parse(t, frame)
					require.Equal(t, byte(0x03), f.Version, "%s: version byte", name)
					require.Equal(t, wantByte, f.Compression, "%s: compression byte", name)
					require.Equal(t, versionID, f.VersionID, "%s: version id", name)

					body := f.Body
					if wantByte == 0x05 {
						body = wire.Unzlib(t, body)
					}
					if kind.format == "PROTOBUF" {
						index, n := binary.Uvarint(body)
						require.Positive(t, n, "%s: message index varint", name)
						require.Equal(t, sortedIndex(t, kind.names, kind.message), index, "%s: message index", name)
						body = body[n:]
					}
					require.True(t, bytes.Equal(p.data, body), "%s: body differs from the payload", name)

					dec, _ := newTestDecoder(t)
					PrimeSchemaCache(dec, versionID, &Schema{SchemaName: "orders", DataFormat: kind.format,
						SchemaDefinition: kind.def, SchemaVersionID: versionID})
					got, gotSchema, err := dec.DecodeWithSchema(frame)
					require.NoError(t, err, "%s: round trip", name)
					require.True(t, bytes.Equal(p.data, got), "%s: round trip payload", name)
					if kind.format == "PROTOBUF" {
						require.Equal(t, kind.message, gotSchema.AdditionalInfo, "%s: round trip message name", name)
					}
				})
			}
		}
	}

	t.Run("kind=protobuf-index-0/additional-info=empty", func(t *testing.T) {
		frame, err := encoder(t, "NONE").Encode([]byte("hello"), "orders-topic",
			&Schema{SchemaName: "orders", DataFormat: "PROTOBUF", SchemaDefinition: encodeKinds()[1].def})

		require.Error(t, err)
		require.Nil(t, frame)
		require.ErrorIs(t, err, ErrGSR)
		var serErr *SerializationError
		require.True(t, errors.As(err, &serErr), "want a SerializationError, got %T", err)
		require.Contains(t, err.Error(), "PROTOBUF schema.AdditionalInfo is empty")
	})
}

// TestEncode_MessageIndexVarint is the product of generated schema size x
// message position. The prefix must be the unsigned varint of the position.
func TestEncode_MessageIndexVarint(t *testing.T) {
	for _, size := range []int{1, 127, 128, 129} {
		def, names := generatedProto(size)
		for _, at := range slices.Compact([]int{0, size / 2, size - 1}) {
			label := "middle"
			if at == 0 {
				label = "first"
			} else if at == size-1 {
				label = "last"
			}
			name := fmt.Sprintf("size=%d/position=%s", size, label)
			t.Run(name, func(t *testing.T) {
				got, err := prefixMessageIndexToBytes([]byte("x"), def, names[at])
				require.NoError(t, err, name)
				require.Equal(t, append(binary.AppendUvarint(nil, uint64(at)), 'x'), got, "%s: index %d", name, at)
			})
		}
	}
}
