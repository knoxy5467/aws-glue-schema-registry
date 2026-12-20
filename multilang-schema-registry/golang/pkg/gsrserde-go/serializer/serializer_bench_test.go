// Serializer-level encode benchmarks. Exercises *Serializer.Serialize
// end-to-end: the format-layer adapter (avro/json/protobuf) + the core
// encoder.

package serializer

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/mock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/testhelpers"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/avro"
	gsrjson "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/json"
)

const benchSerVersionID = "11111111-1111-1111-1111-111111111111"

// Bench payload sizes mirror the core file. Repeated here rather than imported
// so the inner/outer module split stays honest (the outer module has no
// dependency on core's private bench helpers).
var benchSerPayloadSizes = []struct {
	name string
	size int
}{
	{"small_100B", 100},
	{"medium_10KB", 10 * 1024},
	{"large_1MB", 1 * 1024 * 1024},
}

var benchSerCompressionModes = []struct {
	name string
	typ  string
}{
	{"NONE", "NONE"},
	{"ZLIB", "ZLIB"},
}

// benchSerPayloadBytes delegates to the shared testhelpers fixture, which
// returns a printable-ASCII pattern.
func benchSerPayloadBytes(size int) []byte {
	return testhelpers.PerfPayload(size)
}

// avroDataForBench wraps payload bytes in an *avro.AvroRecord whose schema
// declares a single `string` field.
func avroDataForBench(payload []byte) *avro.AvroRecord {
	return avro.NewAvroRecord(testhelpers.PerfAvroSchema, map[string]any{"blob": string(payload)})
}

// jsonDataForBench produces a JsonDataWithSchema wrapper carrying payload
// bytes as a JSON string. Because payload is printable ASCII (see
// benchSerPayloadBytes), json.Marshal is lossless and the wire bytes are
// exactly the source bytes plus a small constant `{"blob":"..."}` wrapper —
// so SetBytes(len(payload)) tracks the actual encoded throughput within
// a constant factor.
func jsonDataForBench(payload []byte) *gsrjson.JsonDataWithSchema {
	encoded, err := json.Marshal(map[string]string{"blob": string(payload)})
	if err != nil {
		panic(fmt.Errorf("benchSerPayload json.Marshal: %w", err))
	}
	wrapper, err := gsrjson.NewJsonDataWithSchema(testhelpers.PerfJSONSchema, string(encoded))
	if err != nil {
		panic(err)
	}
	return wrapper
}

// protoDataForBench builds a dynamic perf.Payload carrying the payload in
// its single `blob` bytes field. The descriptor is shared with the
// deserializer bench via testhelpers.PerfPayloadDescriptor.
func protoDataForBench(payload []byte) proto.Message {
	fd := testhelpers.PerfPayloadDescriptor()
	md := fd.Messages().ByName("Payload")
	if md == nil {
		panic("perf.Payload descriptor missing")
	}
	msg := dynamicpb.NewMessage(md)
	msg.Set(md.Fields().ByName("blob"), protoreflect.ValueOfBytes(payload))
	return msg
}

// fixedSchemaNameStrategy returns one name. The bench primes the cache with no
// AdditionalInfo, so Encode finds the protobuf message by the schema name.
type fixedSchemaNameStrategy struct{ name string }

func (f fixedSchemaNameStrategy) SchemaName(string, interface{}, bool) string { return f.name }

// newBenchSerializer builds a *Serializer wired with a fake Glue client.
// The fake is primed to short-circuit GetSchemaByDefinition; cold-cache
// iterations hit the fake on the fast path, warm-cache iterations are
// pre-seeded via gsrcore.PrimeEncoderCache.
//
// schemaNameOverride is non-empty when the caller wants to bypass the
// DefaultSchemaNameStrategy — protobuf benches set it to the proto
// message full name (perf.Payload).
func newBenchSerializer(b *testing.B, format common.DataFormat, compressionType, schemaNameOverride string) *Serializer {
	b.Helper()
	fake := &fakeGlueClient{}
	id := benchSerVersionID
	fake.On("GetSchemaByDefinition", mock.Anything, mock.Anything).
		Return(&glue.GetSchemaByDefinitionOutput{
			SchemaVersionId: &id,
			Status:          types.SchemaVersionStatusAvailable,
		}, nil).Maybe()
	enc, err := gsrcore.NewGsrEncoderForTest(fake, gsrcore.GsrEncoderOptions{
		RegistryName:                  "perf-bench-registry",
		Compatibility:                 "BACKWARD",
		CompressionType:               compressionType,
		SchemaAutoRegistrationEnabled: true,
	})
	if err != nil {
		b.Fatalf("NewGsrEncoderForTest: %v", err)
	}
	cfg := common.NewConfiguration(map[string]any{
		common.DataFormatTypeKey: format,
	})
	var s *Serializer
	if schemaNameOverride != "" {
		s, err = NewSerializerWithEncoderAndStrategy(cfg, enc, fixedSchemaNameStrategy{name: schemaNameOverride})
	} else {
		s, err = NewSerializerWithEncoder(cfg, enc)
	}
	if err != nil {
		b.Fatalf("NewSerializerWithEncoder: %v", err)
	}
	return s
}

// primeSerializerCache seeds the encoder cache under the key the live path
// reads, so warm Serialize calls skip GetSchemaByDefinition.
func primeSerializerCache(s *Serializer, cacheKeyName, format, definition string) {
	gsrcore.PrimeEncoderCache(s.coreEncoder, cacheKeyName, format, &gsrcore.Schema{
		SchemaName:       cacheKeyName,
		SchemaDefinition: definition,
		DataFormat:       format,
		SchemaVersionID:  benchSerVersionID,
	})
}

// BenchmarkSerializerSerialize exercises Serializer.Serialize across the
// format × compression × size × cacheState matrix. The format-layer
// marshal cost is in scope; that's the whole point of measuring at the
// Serializer level rather than at the core wire-format level.
func BenchmarkSerializerSerialize(b *testing.B) {
	type formatEntry struct {
		name       string
		dataFormat common.DataFormat
		// dataFor returns the Serialize input for a payload and the schema
		// definition to prime.
		dataFor func(payload []byte) (any, string)
		// schemaNameOverride is non-empty when the bench must inject a
		// non-default SchemaNameStrategy. Protobuf needs this — the
		// encoder uses Schema.SchemaName as the message-type name when
		// computing the message-index varint, which must be the proto
		// full name (`perf.Payload`), not the transport name.
		schemaNameOverride string
	}

	formats := []formatEntry{
		{
			name:       "AVRO",
			dataFormat: common.DataFormatAvro,
			dataFor: func(p []byte) (any, string) {
				r := avroDataForBench(p)
				return r, r.Schema()
			},
		},
		{
			name:       "JSON",
			dataFormat: common.DataFormatJSON,
			dataFor: func(p []byte) (any, string) {
				w := jsonDataForBench(p)
				return w, w.Schema()
			},
		},
		{
			name:       "PROTOBUF",
			dataFormat: common.DataFormatProtobuf,
			dataFor: func(p []byte) (any, string) {
				m := protoDataForBench(p)
				return m, ""
			},
			schemaNameOverride: "perf.Payload",
		},
	}

	const topic = "perf-topic"

	for _, f := range formats {
		for _, comp := range benchSerCompressionModes {
			for _, sz := range benchSerPayloadSizes {
				payload := benchSerPayloadBytes(sz.size)
				data, schemaDef := f.dataFor(payload)

				// The encoder cache key is derived from
				// strategy.SchemaName(topic). For Avro/JSON that's the
				// topic; for protobuf the override puts the message-full-name
				// there.
				cacheKey := topic
				if f.schemaNameOverride != "" {
					cacheKey = f.schemaNameOverride
				}

				b.Run(fmt.Sprintf("%s/%s/%s/warm", f.name, comp.name, sz.name), func(b *testing.B) {
					s := newBenchSerializer(b, f.dataFormat, comp.typ, f.schemaNameOverride)
					if schemaDef != "" {
						primeSerializerCache(s, cacheKey, f.name, schemaDef)
					} else {
						// Protobuf: the schema definition isn't known
						// statically (it's derived from the dynamic
						// descriptor at Serialize time). Warm the cache
						// via a single throwaway Serialize.
						if _, err := s.Serialize(topic, data); err != nil {
							b.Fatalf("warm-up Serialize: %v", err)
						}
					}
					b.SetBytes(int64(len(payload)))
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						if _, err := s.Serialize(topic, data); err != nil {
							b.Fatalf("Serialize: %v", err)
						}
					}
				})

				b.Run(fmt.Sprintf("%s/%s/%s/cold", f.name, comp.name, sz.name), func(b *testing.B) {
					b.SetBytes(int64(len(payload)))
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						b.StopTimer()
						s := newBenchSerializer(b, f.dataFormat, comp.typ, f.schemaNameOverride)
						b.StartTimer()
						if _, err := s.Serialize(topic, data); err != nil {
							b.Fatalf("Serialize: %v", err)
						}
					}
				})
			}
		}
	}
}
