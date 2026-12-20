package protobuf

import (
	"fmt"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema"
)

var (
	// ErrNilData is returned when nil data is provided
	ErrNilData = fmt.Errorf("protobuf deserializer: data cannot be nil")

	// ErrEmptyData is never returned now. Deprecated: an empty body is a default message.
	ErrEmptyData = fmt.Errorf("protobuf deserializer: data cannot be empty")

	// ErrNilSchema is returned when nil schema is provided
	ErrNilSchema = fmt.Errorf("protobuf deserializer: schema cannot be nil")

	// ErrInvalidSchema is returned when schema is invalid
	ErrInvalidSchema = fmt.Errorf("protobuf deserializer: invalid schema definition")

	// ErrSchemaNotProtobuf is returned when schema is not a protobuf schema
	ErrSchemaNotProtobuf = fmt.Errorf("protobuf deserializer: schema is not a protobuf schema")

	// ErrMessageDescriptorNotFound is returned when the message descriptor cannot be found
	ErrMessageDescriptorNotFound = fmt.Errorf("protobuf deserializer: message descriptor not found")

	// ErrDeserializationFailed is returned when protobuf deserialization fails
	ErrDeserializationFailed = fmt.Errorf("protobuf deserializer: deserialization failed")

	// ErrNilDescriptor is returned when the schema names no message and no descriptor is configured.
	ErrNilDescriptor = fmt.Errorf("%w: protobuf deserializer: message descriptor cannot be nil", gsrcore.ErrInvalidProtobufPayload)

	// ErrDescriptorMismatch is returned when the configured message is not the wire message.
	ErrDescriptorMismatch = fmt.Errorf("%w: protobuf deserializer: configured message does not match the message on the wire", gsrcore.ErrInvalidProtobufPayload)

	// ErrMissingProtobufPOJOType is returned when POJO mode has no type for the
	// message. Java wraps that failure too (ProtobufDeserializer.java:64-78).
	ErrMissingProtobufPOJOType = fmt.Errorf("%w: protobuf deserializer: POJO requires ProtobufPOJOMessage in configuration", gsrcore.ErrGSR)

	// ErrProtobufTypeNotRegistered means the resolver has no type for the wire
	// message. It wraps ErrMissingProtobufPOJOType.
	ErrProtobufTypeNotRegistered = fmt.Errorf("%w: no registered type for the message on the wire", ErrMissingProtobufPOJOType)

	// ErrProtobufTypeNotAllowed means the wire message is not in the allowlist.
	ErrProtobufTypeNotAllowed = fmt.Errorf("%w: protobuf deserializer: message is not in the allowlist", gsrcore.ErrInvalidProtobufPayload)
)

// ProtobufDeserializationError is an error from Protobuf deserialization.
// It has the same shape as JsonDeserializationError and
// AvroDeserializationError. An unmarshal failure keeps ErrMalformedProtobuf in
// its Cause chain, so errors.Is and errors.As both work.
type ProtobufDeserializationError struct {
	Message string
	Cause   error
}

func (e *ProtobufDeserializationError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("protobuf deserialization error: %s: %v", e.Message, e.Cause)
	}
	return fmt.Sprintf("protobuf deserialization error: %s", e.Message)
}

// Unwrap exposes the Cause so errors.Is / errors.As traverse the chain.
// It lets errors.Is(err, gsrcore.ErrMalformedProtobuf) resolve through this
// wrapper to the sentinel embedded in Cause.
func (e *ProtobufDeserializationError) Unwrap() error {
	return e.Cause
}

// Is reports true for gsrcore.ErrGSR. Other targets resolve through Unwrap.
func (e *ProtobufDeserializationError) Is(target error) bool {
	return target == gsrcore.ErrGSR
}

// ProtobufDeserializer implements the DataFormatDeserializer interface for protobuf messages.
// It supports proto2 and proto3 without extensions or groups.
type ProtobufDeserializer struct {
	// messageDescriptor is the optional configured descriptor.
	messageDescriptor protoreflect.MessageDescriptor
	// config holds the configuration for the deserializer
	config *common.Configuration
}

// NewProtobufDeserializer creates a new ProtobufDeserializer instance.
//
// The configured message descriptor is optional. Without one, each message is
// built from the writer schema, as in the Java library. A configured one must
// be for the message on the wire.
func NewProtobufDeserializer(config *common.Configuration) (*ProtobufDeserializer, error) {
	if config == nil {
		return nil, common.ErrNilConfig
	}
	return &ProtobufDeserializer{
		config:            config,
		messageDescriptor: config.ProtobufMessageDescriptor,
	}, nil
}

// Deserialize takes the protobuf body, with the message-index prefix already
// removed, and the schema it was written with. It returns the decoded message.
//
// The message type comes from the schema. When schema.AdditionalInfo holds the
// message full name, as GsrDecoder.DecodeWithSchema sets it, the descriptor is
// resolved from schema.SchemaDefinition. Without a name the configured
// descriptor is used instead.
//
// Parameters:
//
//	data: The protobuf body. A non-nil empty body is a default message.
//	schema: The protobuf schema the body was written with
//
// Returns:
//
//	interface{}: The deserialized protobuf message. Two dispatch modes:
//	  - DYNAMIC (default): returns *dynamicpb.Message built from the schema.
//	  - POJO: returns a new message of the type of Config.ProtobufPOJOMessage.
//	    Without a template, it is the generated type that the resolver has
//	    for the wire message. Active when Config.ProtobufMessageType is POJO.
//
//	error: Any error that occurred during deserialization. A configured
//	descriptor or POJO template for another message returns ErrDescriptorMismatch.
func (pd *ProtobufDeserializer) Deserialize(data []byte, schema *gsrcore.Schema) (interface{}, error) {
	if data == nil {
		return nil, &ProtobufDeserializationError{Message: "data cannot be nil", Cause: ErrNilData}
	}

	if schema == nil {
		return nil, &ProtobufDeserializationError{Message: "schema cannot be nil", Cause: ErrNilSchema}
	}

	if schema.DataFormat != "PROTOBUF" {
		return nil, &ProtobufDeserializationError{Message: "schema data format is " + schema.DataFormat, Cause: ErrSchemaNotProtobuf}
	}

	if schema.SchemaDefinition == "" {
		return nil, &ProtobufDeserializationError{Message: "schema definition cannot be empty", Cause: ErrInvalidSchema}
	}

	if pd.config.ProtobufMessageType == common.ProtobufMessageTypePOJO {
		return pd.deserializePOJO(data, schema)
	}

	descriptor, err := pd.resolveDescriptor(schema)
	if err != nil {
		return nil, err
	}

	dynamicMessage := dynamicpb.NewMessage(descriptor)
	if err := proto.Unmarshal(data, dynamicMessage); err != nil {
		return nil, unmarshalError("failed to deserialize Protobuf data", err)
	}
	return dynamicMessage, nil
}

// resolveDescriptor returns the descriptor of the message on the wire. A schema
// that names its message wins, and a configured descriptor must agree with it.
func (pd *ProtobufDeserializer) resolveDescriptor(schema *gsrcore.Schema) (protoreflect.MessageDescriptor, error) {
	name := schema.AdditionalInfo
	if name == "" {
		if pd.messageDescriptor == nil {
			return nil, ErrNilDescriptor
		}
		if err := requireInSchema(schema.SchemaDefinition, string(pd.messageDescriptor.FullName()), "configured descriptor"); err != nil {
			return nil, err
		}
		return pd.messageDescriptor, nil
	}

	if pd.messageDescriptor != nil && string(pd.messageDescriptor.FullName()) != name {
		return nil, fmt.Errorf("%w: configured descriptor is %q, wire message is %q",
			ErrDescriptorMismatch, pd.messageDescriptor.FullName(), name)
	}

	return wireMessage(schema.SchemaDefinition, name)
}

// wireMessage parses the schema text and returns the message with the given
// full name. Java parses the text of every frame before it decodes. So a
// schema that does not parse is an error on every path. A wire message that
// the schema does not define is an error too.
func wireMessage(schemaDefinition, name string) (protoreflect.MessageDescriptor, error) {
	entry, err := protoschema.Lookup(schemaDefinition)
	if err != nil {
		return nil, &ProtobufDeserializationError{Message: "parse schema", Cause: fmt.Errorf("%w: %w", ErrInvalidSchema, err)}
	}
	message, ok := entry.MessageDescriptor(name)
	if !ok {
		return nil, &ProtobufDeserializationError{
			Message: fmt.Sprintf("%q is not in the schema", name),
			Cause:   ErrMessageDescriptorNotFound,
		}
	}
	return message, nil
}

// deserializePOJO unmarshals into a new message of the configured template's
// type. The schema names the message on the wire when AdditionalInfo is set.
// When it is empty, the template's message must be in the schema instead.
// The schema text must parse on both paths.
func (pd *ProtobufDeserializer) deserializePOJO(data []byte, schema *gsrcore.Schema) (interface{}, error) {
	template := pd.config.ProtobufPOJOMessage
	if template == nil {
		return pd.deserializeRegisteredPOJO(data, schema)
	}
	templateName := string(template.ProtoReflect().Descriptor().FullName())
	if wireName := schema.AdditionalInfo; wireName != "" {
		if templateName != wireName {
			return nil, fmt.Errorf("%w: POJO template is %q, wire message is %q",
				ErrDescriptorMismatch, templateName, wireName)
		}
		if _, err := wireMessage(schema.SchemaDefinition, wireName); err != nil {
			return nil, err
		}
	} else if err := requireInSchema(schema.SchemaDefinition, templateName, "POJO template"); err != nil {
		return nil, err
	}

	dst := template.ProtoReflect().New().Interface()
	if err := proto.Unmarshal(data, dst); err != nil {
		return nil, unmarshalError("failed to deserialize Protobuf data (POJO)", err)
	}
	return dst, nil
}

// deserializeRegisteredPOJO unmarshals into the generated type that the
// resolver has for the message on the wire. The name must be in the schema
// text, and the allowlist must allow it. The resolver stands for the Java
// class path.
func (pd *ProtobufDeserializer) deserializeRegisteredPOJO(data []byte, schema *gsrcore.Schema) (interface{}, error) {
	name := schema.AdditionalInfo
	if name == "" {
		return nil, fmt.Errorf("%w: set Config.ProtobufPOJOMessage to a non-nil zero-value template", ErrMissingProtobufPOJOType)
	}
	if !pd.config.ProtobufMessageAllowed(name) {
		return nil, fmt.Errorf("%w: %q", ErrProtobufTypeNotAllowed, name)
	}
	if _, err := wireMessage(schema.SchemaDefinition, name); err != nil {
		return nil, err
	}
	var resolver common.ProtobufTypeResolver = protoregistry.GlobalTypes
	if pd.config.ProtobufTypeResolver != nil {
		resolver = pd.config.ProtobufTypeResolver
	}
	messageType, err := resolver.FindMessageByName(protoreflect.FullName(name))
	if err != nil {
		return nil, fmt.Errorf("%w: %q: %w", ErrProtobufTypeNotRegistered, name, err)
	}
	dst := messageType.New().Interface()
	if err := proto.Unmarshal(data, dst); err != nil {
		return nil, unmarshalError("failed to deserialize Protobuf data (POJO)", err)
	}
	return dst, nil
}

// requireInSchema fails with ErrDescriptorMismatch when the schema text has no
// message with the given full name. It guards the paths where the schema does
// not name the message on the wire.
func requireInSchema(schemaDefinition, fullName, what string) error {
	entry, err := protoschema.Lookup(schemaDefinition)
	if err != nil {
		return &ProtobufDeserializationError{Message: "parse schema", Cause: fmt.Errorf("%w: %w", ErrInvalidSchema, err)}
	}
	if _, ok := entry.MessageDescriptor(fullName); !ok {
		return fmt.Errorf("%w: %s is %q, which is not in the schema", ErrDescriptorMismatch, what, fullName)
	}
	return nil
}

// unmarshalError wraps a proto.Unmarshal failure. The cause chain keeps
// gsrcore.ErrMalformedProtobuf and ErrDeserializationFailed so errors.Is works
// for both.
func unmarshalError(message string, err error) error {
	return &ProtobufDeserializationError{
		Message: message,
		Cause:   fmt.Errorf("%w: %w: %w", gsrcore.ErrMalformedProtobuf, ErrDeserializationFailed, err),
	}
}
