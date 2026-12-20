// shared benchmark fixtures. Avoids duplicating identical
// FileDescriptorProto/schema-string literals across
// {core,serializer,deserializer}/*_bench_test.go.
//
// Lives in testhelpers (not in a _test.go file) so all three benchmark
// packages can import it. Each bench package's tests still own their
// per-bench wiring (mocks, fakes, payload encoders).

package testhelpers

import (
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

// PerfAvroSchema is the single-field record schema both Avro benches use.
const PerfAvroSchema = `{"type":"record","name":"PerfRecord","namespace":"perf","fields":[{"name":"blob","type":"string"}]}`

// PerfJSONSchema is the single-field object schema both JSON benches use.
const PerfJSONSchema = `{"type":"object","properties":{"blob":{"type":"string"}},"required":["blob"]}`

// PerfProtoTextSchema is the parser-friendly source form of the proto schema
// the core decoder bench needs to feed into prefixMessageIndexToBytes.
const PerfProtoTextSchema = `syntax = "proto3"; package perf; message Payload { bytes blob = 1; }`

// PerfPayloadSeed is the xorshift64 starting state of PerfPayload.
const PerfPayloadSeed uint64 = 0x9E3779B97F4A7C15 // golden-ratio constant — arbitrary, just non-zero

// PerfPayloadAlphabet holds the 64 output characters. The Java bench has the
// same literal, so change both together.
const PerfPayloadAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789 ."

// PerfPayload returns size printable bytes from a seeded xorshift64, as the
// Java bench does. A repeating pattern would let zlib shrink it to nothing.
func PerfPayload(size int) []byte {
	if size <= 0 {
		return nil
	}
	out := make([]byte, size)
	state := PerfPayloadSeed
	for i := range out {
		// xorshift64 (Marsaglia 2003) — well-distributed bits per step.
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		// Take the middle bits to avoid low-bit cyclic structure that
		// some xorshift variants leak; mask to the alphabet size (64).
		out[i] = PerfPayloadAlphabet[(state>>16)&63]
	}
	return out
}

// perfPayloadFD is the descriptor of PerfProtoTextSchema, built once.
var perfPayloadFD protoreflect.FileDescriptor

// PerfPayloadMessageName is "perf.Payload" — the BFS+lex-sorted full name
// the encoder's prefixMessageIndexToBytes uses to resolve message-index 0.
const PerfPayloadMessageName = "perf.Payload"

func init() {
	fdProto := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("perf.proto"),
		Package: proto.String("perf"),
		Syntax:  proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("Payload"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{
						Name:     proto.String("blob"),
						Number:   proto.Int32(1),
						Type:     descriptorpb.FieldDescriptorProto_TYPE_BYTES.Enum(),
						JsonName: proto.String("blob"),
					},
				},
			},
		},
	}
	fd, err := protodesc.NewFile(fdProto, nil)
	if err != nil {
		panic(fmt.Errorf("testhelpers: build perf proto FileDescriptor: %w", err))
	}
	perfPayloadFD = fd

	// Check at init that PerfPayloadMessageName names the descriptor's message,
	// so drift fails here and not deep inside a bench.
	got := string(perfPayloadFD.Messages().Get(0).FullName())
	if got != PerfPayloadMessageName {
		panic(fmt.Errorf("testhelpers: PerfPayloadMessageName=%q but descriptor produces %q",
			PerfPayloadMessageName, got))
	}
	if !strings.Contains(PerfProtoTextSchema, "package perf;") ||
		!strings.Contains(PerfProtoTextSchema, "message Payload") {
		panic("testhelpers: PerfProtoTextSchema out of sync with PerfPayloadDescriptor")
	}
}

// PerfPayloadDescriptor returns the cached perf.proto FileDescriptor.
// Callers wrap msg := dynamicpb.NewMessage(fd.Messages().ByName("Payload"))
// and set the `blob` field to ship a protobuf benchmark payload.
func PerfPayloadDescriptor() protoreflect.FileDescriptor {
	return perfPayloadFD
}
