package gsrserde

import (
	"fmt"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema"
)

// prefixMessageIndexToBytes prepends the message index as an unsigned varint, as
// Java's writeUInt32NoTag does. An unknown type returns ErrMessageTypeNotFound.
func prefixMessageIndexToBytes(data []byte, schemaDefinition, messageType string) ([]byte, error) {
	messageIndex, err := getMessageIndexFromProtoDefinition(schemaDefinition, messageType)
	if err != nil {
		return nil, err
	}

	buf := make([]byte, 0, len(data)+5) // 5 bytes max for varint32

	// Plain unsigned varint, equivalent to CodedOutputStream.writeUInt32NoTag.
	for messageIndex >= 0x80 {
		buf = append(buf, byte(messageIndex)|0x80)
		messageIndex >>= 7
	}
	buf = append(buf, byte(messageIndex))

	buf = append(buf, data...)

	return buf, nil
}

// stripMessageIndex consumes the unsigned varint message-index prefix from data
// and returns the index and the remaining payload. Like Java's
// CodedInputStream.readUInt32 it accepts up to 10 bytes and keeps the low 32
// bits. It fails when the varint is longer than that or is cut short.
func stripMessageIndex(data []byte) (uint32, []byte, error) {
	if len(data) < 1 {
		return 0, nil, NewDeserializationError("protobuf payload too short to contain message-index varint")
	}

	var index uint32
	for pos := 0; pos < len(data) && pos < maxMessageIndexVarintBytes; pos++ {
		b := data[pos]
		if pos < 5 {
			// The fifth byte loses its bits above bit 31 in the shift.
			index |= uint32(b&0x7F) << (7 * uint(pos))
		}
		if b&0x80 == 0 {
			return index, data[pos+1:], nil
		}
	}

	if len(data) >= maxMessageIndexVarintBytes {
		return 0, nil, NewDeserializationError("malformed protobuf message-index varint: exceeds 10 bytes")
	}
	return 0, nil, NewDeserializationError("malformed protobuf message-index varint: missing continuation terminator")
}

// maxMessageIndexVarintBytes is the longest varint CodedInputStream.readUInt32
// accepts.
const maxMessageIndexVarintBytes = 10

// getMessageIndexFromProtoDefinition returns the wire index of messageType in
// the schema. Indices follow Java's MessageIndexFinder: BFS over the messages,
// then a lexicographic sort on the full name. For
// "message B { message C {} message A { message D {} } }" the indices are
// B=0, B.A=1, B.A.D=2, B.C=3.
//
// The parsed schema is cached by schema text. Text that imports a file outside
// the supported set is indexed without linking, as Java encodes such messages.
// A name that is not in the schema returns ErrMessageTypeNotFound.
func getMessageIndexFromProtoDefinition(schemaDefinition, messageType string) (uint32, error) {
	entry, err := protoschema.LookupIndex(schemaDefinition)
	if err != nil {
		return 0, fmt.Errorf("parse schema definition: %w", err)
	}

	if index, ok := entry.IndexOf(messageType); ok {
		return index, nil
	}

	return 0, fmt.Errorf("%w: %q (sorted candidates: %v)", ErrMessageTypeNotFound, messageType, entry.Names())
}
