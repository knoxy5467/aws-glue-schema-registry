package gsrserde

import (
	"fmt"

	"github.com/google/uuid"
)

// Wire-format constants — parity-anchored to Java
// common/src/main/java/com/amazonaws/services/schemaregistry/utils/AWSSchemaRegistryConstants.java.
const (
	// WireFormatVersionByte is the GSR header version. Anchored to
	// AWSSchemaRegistryConstants.HEADER_VERSION_BYTE = (byte) 3.
	WireFormatVersionByte byte = 0x03

	// CompressionByteNone signals an uncompressed payload.
	// AWSSchemaRegistryConstants.COMPRESSION_DEFAULT_BYTE = (byte) 0.
	CompressionByteNone byte = 0x00

	// CompressionByteZlib signals a zlib-compressed payload.
	// AWSSchemaRegistryConstants.COMPRESSION_BYTE = (byte) 5.
	CompressionByteZlib byte = 0x05

	// HeaderVersionByteSize is the size of the version byte. Anchored to
	// AWSSchemaRegistryConstants.HEADER_VERSION_BYTE_SIZE = 1.
	HeaderVersionByteSize = 1

	// CompressionByteSize is the size of the compression byte. Anchored to
	// AWSSchemaRegistryConstants.COMPRESSION_BYTE_SIZE = 1.
	CompressionByteSize = 1

	// SchemaVersionIDSize is the size of the 16-byte UUID. Anchored to
	// AWSSchemaRegistryConstants.SCHEMA_VERSION_ID_SIZE = 16.
	SchemaVersionIDSize = 16

	// WireFormatHeaderSize is the total prefix length: 1 + 1 + 16 = 18 bytes.
	WireFormatHeaderSize = HeaderVersionByteSize + CompressionByteSize + SchemaVersionIDSize
)

// EncodeWireFormat writes the 18-byte prefix and the payload, as Java's
// SerializationDataEncoder does. The prefix is the version byte 0x03, the
// compression byte 0x00 or 0x05 and the 16 big-endian bytes of the UUID.
// The caller compresses the payload first, after it adds any protobuf message
// index, as Java does.
func EncodeWireFormat(schemaVersionID string, compressionByte byte, payload []byte) ([]byte, error) {
	if compressionByte != CompressionByteNone && compressionByte != CompressionByteZlib {
		return nil, fmt.Errorf("%w: unsupported compression byte %#x", ErrIncompatibleData, compressionByte)
	}

	u, err := uuid.Parse(schemaVersionID)
	if err != nil {
		return nil, fmt.Errorf("schema version id is not a valid UUID: %w", err)
	}

	out := make([]byte, 0, WireFormatHeaderSize+len(payload))
	out = append(out, WireFormatVersionByte)
	out = append(out, compressionByte)
	out = append(out, u[:]...) // uuid.UUID is already [16]byte in MSB→LSB big-endian layout matching Java's putLong(MSB)+putLong(LSB).
	out = append(out, payload...)

	return out, nil
}

// DecodeWireFormat parses the 18-byte prefix, as Java's
// GlueSchemaRegistryDeserializerDataParser does. The payload stays compressed.
func DecodeWireFormat(data []byte) (schemaVersionID string, compressionByte byte, payload []byte, err error) {
	if len(data) < WireFormatHeaderSize {
		return "", 0, nil, fmt.Errorf("%w: size %d below minimum %d", ErrIncompatibleData, len(data), WireFormatHeaderSize)
	}

	if data[0] != WireFormatVersionByte {
		return "", 0, nil, fmt.Errorf("%w: header version byte %#x != 0x03", ErrIncompatibleData, data[0])
	}

	compressionByte = data[1]
	if compressionByte != CompressionByteNone && compressionByte != CompressionByteZlib {
		return "", 0, nil, fmt.Errorf("%w: compression byte %#x not in {0x00, 0x05}", ErrIncompatibleData, compressionByte)
	}

	// Bytes 2..17 are the UUID — Java writes putLong(MSB) then putLong(LSB),
	// both big-endian, which is byte-identical to a UUID's natural network-order
	// representation. uuid.FromBytes accepts that layout directly.
	var u uuid.UUID
	copy(u[:], data[2:WireFormatHeaderSize])
	schemaVersionID = u.String()

	payload = data[WireFormatHeaderSize:]
	return schemaVersionID, compressionByte, payload, nil
}
