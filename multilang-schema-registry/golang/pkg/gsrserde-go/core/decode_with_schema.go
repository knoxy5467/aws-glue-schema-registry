package gsrserde

import (
	"fmt"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema"
)

// DecodeWithSchema parses the GSR header, decompresses the payload and looks
// up the schema, each exactly once. It returns the payload bytes and the schema
// the payload was written with.
//
// For PROTOBUF payloads the message-index prefix is removed from the returned
// bytes. The index is resolved with the Java order: BFS over the messages,
// then a lexicographic sort on the full name. The returned schema is a shallow
// copy of the cached one, with AdditionalInfo set to the full name of the
// message. An index that is not in the schema returns an error wrapping ErrGSR.
//
// For other formats the cached schema is returned as is. The caller must not
// modify it.
func (d *GsrDecoder) DecodeWithSchema(data []byte) ([]byte, *Schema, error) {
	payload, schema, messageName, err := d.decodeFrame(data)
	if err != nil {
		return nil, nil, err
	}
	if schema.DataFormat != "PROTOBUF" {
		return payload, schema, nil
	}

	resolved := *schema
	resolved.AdditionalInfo = messageName
	return payload, &resolved, nil
}

// decodeFrame opens the frame and, for PROTOBUF, strips the message index and
// resolves it against the writer schema. It returns the payload, the cached
// schema and the full name of the protobuf message, which is empty for other
// formats. It does not copy the schema, so callers that do not return it, such
// as Decode, do not pay for a copy.
func (d *GsrDecoder) decodeFrame(data []byte) ([]byte, *Schema, string, error) {
	schema, payload, err := d.openFrame(data)
	if err != nil {
		return nil, nil, "", err
	}

	if schema.DataFormat != "PROTOBUF" {
		return payload, schema, "", nil
	}

	index, body, err := stripMessageIndex(payload)
	if err != nil {
		return nil, nil, "", deserializationFailure("strip protobuf message index", err)
	}

	entry, err := protoschema.Lookup(schema.SchemaDefinition)
	if err != nil {
		return nil, nil, "", WrapDeserializationError("parse protobuf schema", err)
	}
	message, ok := entry.ByIndex(index)
	if !ok {
		return nil, nil, "", WrapDeserializationError(
			fmt.Sprintf("No corresponding descriptor found for the index: %d", index),
			ErrMessageTypeNotFound)
	}
	return body, schema, message.GetFullyQualifiedName(), nil
}

// openFrame parses the header, decompresses the payload and fetches the
// schema. The payload still carries the protobuf message index.
func (d *GsrDecoder) openFrame(data []byte) (*Schema, []byte, error) {
	schemaVersionID, compressionByte, payload, err := DecodeWireFormat(data)
	if err != nil {
		return nil, nil, err
	}

	payload, err = decompress(compressionByte, payload, d.maxDecompressed)
	if err != nil {
		return nil, nil, err
	}

	schema, err := d.getSchemaByVersionID(schemaVersionID)
	if err != nil {
		return nil, nil, deserializationFailure("failed to get schema", err)
	}
	return schema, payload, nil
}
