// Copyright 2020 Amazon.com, Inc. or its affiliates.
// Licensed under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package common

import "google.golang.org/protobuf/reflect/protoreflect"

// Configuration key constants
const (
	// DataFormatTypeKey is the configuration key for data format type.
	DataFormatTypeKey = "DataFormatType"
	// CredentialsProviderKey is the configuration key for an
	// aws.CredentialsProvider. The Glue client signs requests with it.
	CredentialsProviderKey = "credentialsProvider"
	// IsKeyKey marks the serializer as writing record keys. The naming
	// strategy receives the flag. The value is a bool.
	IsKeyKey = "isKey"
	// DataFormatKey is the Java string key for the data format.
	DataFormatKey = "dataFormat"
	// AvroRecordTypeKey is the configuration key for Avro record type.
	AvroRecordTypeKey = "avroRecordType"
	// ProtobufMessageDescriptorKey is the configuration key for Protobuf message descriptor.
	ProtobufMessageDescriptorKey = "protobufMessageDescriptor"
	// GSRConfigPathKey is the configuration key for the string-keyed GSR
	// settings, a map[string]string.
	GSRConfigPathKey = "gsrConfigPath"

	// AvroSpecificTypeKey holds the reflect.Type of the SPECIFIC_RECORD struct.
	// Without it, Deserialize returns ErrMissingAvroSpecificType.
	AvroSpecificTypeKey = "avroSpecificType"

	// AvroSpecificTypesKey maps Avro full names to Go struct types. The value
	// is a map[string]reflect.Type. AvroSpecificTypeKey is the fallback.
	AvroSpecificTypesKey = "avroSpecificTypes"

	// JsonClassTypesKey maps the className of a JSON schema to a Go type. The
	// value is a map[string]reflect.Type. It stands for the Java class path.
	JsonClassTypesKey = "jsonClassTypes"

	// ProtobufMessageTypeKey selects the protobuf dispatch mode. The value
	// is a ProtobufMessageType, or the string POJO or DYNAMIC_MESSAGE.
	ProtobufMessageTypeKey = "protobufMessageType"

	// ProtobufPOJOTypeKey holds the proto.Message of POJO mode. Without it,
	// Deserialize returns ErrMissingProtobufPOJOType.
	ProtobufPOJOTypeKey = "protobufPOJOType"

	// SecondaryDeserializerKey holds a SecondaryDeserializer. The Java key
	// holds a class name, which Go ignores.
	SecondaryDeserializerKey = "secondaryDeserializer"

	// ProtobufTypeResolverKey holds a ProtobufTypeResolver. The default is
	// protoregistry.GlobalTypes.
	ProtobufTypeResolverKey = "protobufTypeResolver"

	// AvroReaderSchemaKey sets a reader schema, as raw Avro JSON, for Avro
	// resolution against the writer schema. It is a Go-only key.
	AvroReaderSchemaKey = "avroReaderSchema"
)

// SecondaryDeserializer reads the messages that are not GSR-framed, such as
// data written by another registry. Its method is the one the deserializer
// offers, so a deserializer built for another format can serve as one.
type SecondaryDeserializer interface {
	Deserialize(topic string, data []byte) (interface{}, error)
}

// ProtobufTypeResolver finds a generated message type by its full name.
// *protoregistry.Types has this method. It stands for the Java class path.
type ProtobufTypeResolver interface {
	FindMessageByName(name protoreflect.FullName) (protoreflect.MessageType, error)
}

// DataFormat represents the data format for serialization/deserialization.
type DataFormat int

const (
	// DataFormatUnknown represents an unknown data format.
	DataFormatUnknown DataFormat = iota
	// DataFormatAvro represents Avro data format.
	DataFormatAvro
	// DataFormatJSON represents JSON data format.
	DataFormatJSON
	// DataFormatProtobuf represents Protobuf data format.
	DataFormatProtobuf
)

// String returns the string representation of the DataFormat.
func (d DataFormat) String() string {
	switch d {
	case DataFormatAvro:
		return "AVRO"
	case DataFormatJSON:
		return "JSON"
	case DataFormatProtobuf:
		return "PROTOBUF"
	default:
		return "UNKNOWN"
	}
}

// valid reports whether the value is one of the DataFormat constants.
func (v DataFormat) valid() bool {
	switch v {
	case DataFormatUnknown, DataFormatAvro, DataFormatJSON, DataFormatProtobuf:
		return true
	}
	return false
}
