package protobuf

import (
	"fmt"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
	lru "github.com/hashicorp/golang-lru/v2"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema"
)

var (
	// ErrInvalidProtoMessage is returned when the data is not a valid protobuf message
	ErrInvalidProtoMessage = fmt.Errorf("%w: data must be a proto.Message", gsrcore.ErrInvalidProtobufPayload)

	// ErrNilMessage is returned when a nil message is provided
	ErrNilMessage = fmt.Errorf("%w: proto message cannot be nil", gsrcore.ErrInvalidProtobufPayload)

	// ErrSchemaGeneration is returned when schema generation fails
	ErrSchemaGeneration = fmt.Errorf("failed to generate schema from proto message")

	// ErrSerialization is returned when protobuf serialization fails
	ErrSerialization = fmt.Errorf("protobuf serialization failed")

	// ErrValidation is returned when protobuf validation fails (wire-format
	// probe rejects the bytes).
	ErrValidation = fmt.Errorf("%w: protobuf validation failed", gsrcore.ErrInvalidProtobufPayload)
)

// ProtobufSerializationError represents an error that occurred during protobuf serialization
type ProtobufSerializationError struct {
	Message string
	Cause   error
}

func (e *ProtobufSerializationError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("protobuf serialization error: %s: %v", e.Message, e.Cause)
	}
	return fmt.Sprintf("protobuf serialization error: %s", e.Message)
}

func (e *ProtobufSerializationError) Unwrap() error {
	return e.Cause
}

// Is reports true for gsrcore.ErrGSR and ErrSerialization. Other targets
// resolve through Unwrap.
func (e *ProtobufSerializationError) Is(target error) bool {
	return target == gsrcore.ErrGSR || target == ErrSerialization
}

// ProtobufValidationError represents an error that occurred during protobuf validation
type ProtobufValidationError struct {
	Message string
	Cause   error
}

func (e *ProtobufValidationError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("protobuf validation error: %s: %v", e.Message, e.Cause)
	}
	return fmt.Sprintf("protobuf validation error: %s", e.Message)
}

func (e *ProtobufValidationError) Unwrap() error {
	return e.Cause
}

// Is reports true for gsrcore.ErrGSR. Other targets resolve through Unwrap.
func (e *ProtobufValidationError) Is(target error) bool {
	return target == gsrcore.ErrGSR
}

// schemaTextCacheSize bounds the number of schema texts kept per serializer. It
// matches the descriptor cache bound in the Java library.
const schemaTextCacheSize = 200

// ProtobufSerializer handles serialization of protobuf messages.
// It is safe for concurrent use.
type ProtobufSerializer struct {
	config *common.Configuration
	// schemaText caches the generated schema text per file descriptor.
	schemaText *lru.Cache[protoreflect.FileDescriptor, fileText]
}

// fileText is the registered text of a file and the descriptor it was
// printed from. The encoder takes the message index from the descriptor.
type fileText struct {
	text string
	file *descriptorpb.FileDescriptorProto
}

// NewProtobufSerializer creates a new protobuf serializer instance. A nil
// configuration returns common.ErrNilConfig.
func NewProtobufSerializer(config *common.Configuration) (*ProtobufSerializer, error) {
	if config == nil {
		return nil, common.ErrNilConfig
	}
	cache, err := lru.New[protoreflect.FileDescriptor, fileText](schemaTextCacheSize)
	if err != nil {
		return nil, fmt.Errorf("create schema text cache: %w", err)
	}
	return &ProtobufSerializer{
		config:     config,
		schemaText: cache,
	}, nil
}

// Serialize marshals data, which must be a proto.Message.
func (p *ProtobufSerializer) Serialize(data interface{}) ([]byte, error) {
	if data == nil {
		return nil, &ProtobufSerializationError{
			Message: "cannot serialize nil data",
			Cause:   ErrNilMessage,
		}
	}

	// Check if data implements proto.Message
	protoMsg, ok := data.(proto.Message)
	if !ok {
		return nil, &ProtobufSerializationError{
			Message: fmt.Sprintf("expected proto.Message, got %T", data),
			Cause:   ErrInvalidProtoMessage,
		}
	}

	// Validate the message before serialization
	if err := p.ValidateObject(data); err != nil {
		return nil, &ProtobufSerializationError{
			Message: "message validation failed",
			Cause:   err,
		}
	}

	// Deterministic marshalling makes equal messages give equal bytes.
	// Plain fields come out in number order, as in Java. Non-synthetic
	// oneof members, extensions and map entries can come out in another
	// order. README.md lists the shapes. Both orders parse alike.
	serializedData, err := proto.MarshalOptions{Deterministic: true}.Marshal(protoMsg)
	if err != nil {
		return nil, &ProtobufSerializationError{
			Message: "failed to marshal protobuf message",
			Cause:   err,
		}
	}

	return serializedData, nil
}

// GetSchemaDefinition returns the .proto text registered for the file of a
// proto.Message. It is the text the Java client registers, byte for byte.
func (p *ProtobufSerializer) GetSchemaDefinition(data interface{}) (string, error) {
	if data == nil {
		return "", &ProtobufSerializationError{
			Message: "cannot get schema from nil data",
			Cause:   ErrNilMessage,
		}
	}

	// Check if data implements proto.Message
	protoMsg, ok := data.(proto.Message)
	if !ok {
		return "", &ProtobufSerializationError{
			Message: fmt.Sprintf("expected proto.Message, got %T", data),
			Cause:   ErrInvalidProtoMessage,
		}
	}

	// Get message descriptor
	msgDesc := protoMsg.ProtoReflect().Descriptor()
	if msgDesc == nil {
		return "", &ProtobufSerializationError{
			Message: "failed to get message descriptor",
			Cause:   ErrSchemaGeneration,
		}
	}

	// Get file descriptor
	fileDesc := msgDesc.ParentFile()
	if fileDesc == nil {
		return "", &ProtobufSerializationError{
			Message: "failed to get file descriptor",
			Cause:   ErrSchemaGeneration,
		}
	}

	text, ok := p.schemaText.Get(fileDesc)
	if !ok {
		text = schemaTextForFile(fileDesc)
		p.schemaText.Add(fileDesc, text)
	}
	// The encoder takes the message index from the descriptor, as Java does.
	// The shared cache can drop it, so add it each time.
	protoschema.AddIndex(text.text, text.file)
	return text.text, nil
}

// schemaTextForFile prints a file as Java prints it: the file alone, with
// its imports kept by name.
func schemaTextForFile(fileDesc protoreflect.FileDescriptor) fileText {
	file := protodesc.ToFileDescriptorProto(fileDesc)
	return fileText{text: javaSchemaText(file), file: file}
}

// Validate walks the bytes with protowire.ConsumeField and rejects malformed
// protobuf, where Java's validate is a stub. It ignores schemaDefinition.
func (p *ProtobufSerializer) Validate(schemaDefinition string, data []byte) error {
	_ = schemaDefinition
	if data == nil {
		return &ProtobufValidationError{
			Message: "data cannot be nil",
			Cause:   ErrNilMessage,
		}
	}

	// Empty bytes are the wire form of a message whose fields all hold their
	// defaults, so they are well formed.

	// Walk the bytes as a sequence of proto wire-format fields. ConsumeField
	// returns a negative length on malformed tags / truncated payloads /
	// invalid wire types; protowire.ParseError converts that into a Go
	// error.
	for i := 0; i < len(data); {
		_, _, n := protowire.ConsumeField(data[i:])
		if n < 0 {
			return &ProtobufValidationError{
				Message: "bytes are not well-formed protobuf",
				Cause:   fmt.Errorf("%w: %w", ErrValidation, protowire.ParseError(n)),
			}
		}
		i += n
	}

	return nil
}

// ValidateObject reports whether data is a proto.Message the serializer accepts.
func (p *ProtobufSerializer) ValidateObject(data interface{}) error {
	if data == nil {
		return &ProtobufValidationError{
			Message: "message cannot be nil",
			Cause:   ErrNilMessage,
		}
	}

	// Check if data implements proto.Message
	protoMsg, ok := data.(proto.Message)
	if !ok {
		return &ProtobufValidationError{
			Message: fmt.Sprintf("expected proto.Message, got %T", data),
			Cause:   ErrInvalidProtoMessage,
		}
	}

	// Check if the message is valid by getting its reflection
	reflection := protoMsg.ProtoReflect()
	if reflection == nil {
		return &ProtobufValidationError{
			Message: "failed to get proto reflection",
			Cause:   ErrValidation,
		}
	}

	// Check if the message descriptor is valid
	msgDesc := reflection.Descriptor()
	if msgDesc == nil {
		return &ProtobufValidationError{
			Message: "failed to get message descriptor",
			Cause:   ErrValidation,
		}
	}

	return nil
}

// SetAdditionalSchemaInfo sets additional schema information in the schema object.
// For protobuf, this typically includes the message type name.
//
// Parameters:
//
//	data: The protobuf message object
//	schema: The schema object to update
//
// Returns:
//
//	error: Any error that occurred during schema update
func (p *ProtobufSerializer) SetAdditionalSchemaInfo(data interface{}, schema *gsrcore.Schema) error {
	if data == nil {
		return &ProtobufSerializationError{
			Message: "data cannot be nil",
			Cause:   ErrNilMessage,
		}
	}

	if schema == nil {
		return &ProtobufSerializationError{
			Message: "schema cannot be nil",
			Cause:   fmt.Errorf("schema is nil"),
		}
	}

	// Check if data implements proto.Message
	protoMsg, ok := data.(proto.Message)
	if !ok {
		return &ProtobufSerializationError{
			Message: fmt.Sprintf("expected proto.Message, got %T", data),
			Cause:   ErrInvalidProtoMessage,
		}
	}

	// Get the message type name
	msgDesc := protoMsg.ProtoReflect().Descriptor()
	// Set additional info if available (for compatibility with tests)
	if msgDesc != nil {
		// Set the full message name as additional info
		schema.AdditionalInfo = string(msgDesc.FullName())
	}

	// Ensure DataFormat is set correctly
	if schema.DataFormat == "" {
		schema.DataFormat = "PROTOBUF"
	}

	return nil
}
