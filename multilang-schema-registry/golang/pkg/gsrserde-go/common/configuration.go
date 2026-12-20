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

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Configuration holds the client settings. NewConfiguration records each value of
// the wrong type, and Validate, which the constructors call, reports them all.
type Configuration struct {
	DataFormat                DataFormat
	AvroRecordType            AvroRecordType
	ProtobufMessageDescriptor protoreflect.MessageDescriptor

	// GsrConfig holds the string settings, which also supply avroRecordType and
	// protobufMessageType. Its schemaName key overrides the name of every Serialize.
	GsrConfig map[string]string

	// AvroSpecificType is the struct type for SPECIFIC_RECORD, set by
	// AvroSpecificTypeKey. When it is nil, Deserialize returns ErrMissingAvroSpecificType.
	AvroSpecificType reflect.Type

	// AvroSpecificTypes maps a writer schema full name to the Go struct type
	// that SPECIFIC_RECORD decodes it into. Set via AvroSpecificTypesKey.
	AvroSpecificTypes map[string]reflect.Type

	// JsonClassTypes maps the className of a JSON schema to the Go type that the
	// JSON deserializer decodes into. Set via JsonClassTypesKey.
	JsonClassTypes map[string]reflect.Type

	// These two come from the Java keys of the same name in GsrConfig.
	JsonClassNameResolutionEnabled bool
	JsonClassNameAllowlist         []string

	// ProtobufTypeResolver finds the Go type for the message on the wire in POJO
	// mode, when no template is set. Nil means protoregistry.GlobalTypes.
	ProtobufTypeResolver ProtobufTypeResolver

	// ProtobufMessageAllowlist comes from the protobufMessageAllowlist key in
	// GsrConfig. It holds proto full names. Empty means no limit, as in Java.
	ProtobufMessageAllowlist []string

	// Avro decode limits from GsrConfig: one bytes or string value, and the
	// items of one array. Zero means the default.
	AvroMaxByteSliceSize  int
	AvroMaxSliceAllocSize int

	// ProtobufMessageType selects POJO, a caller type, or DYNAMIC_MESSAGE, which
	// the zero value also selects.
	ProtobufMessageType ProtobufMessageType

	// ProtobufPOJOMessage is the template POJO mode clones on each call. A nil
	// template returns ErrMissingProtobufPOJOType.
	ProtobufPOJOMessage proto.Message

	// AvroReaderSchema is a Go-only reader schema. Java has no such key.
	AvroReaderSchema string

	// CredentialsProvider signs the Glue requests. Nil means the SDK default
	// chain, or assumeRoleArn on top of it.
	CredentialsProvider aws.CredentialsProvider

	// SecondaryDeserializer reads messages whose first byte is not the GSR
	// header version byte. Nil makes such a message an error.
	SecondaryDeserializer SecondaryDeserializer

	// IsKey is passed to the schema naming strategy. Java takes it from the
	// isKey argument of configure.
	IsKey bool

	// problems holds one error per configuration value that could not be
	// applied. Validate reports them.
	problems []error
}

var (
	ErrNilConfig = fmt.Errorf("config cannot be nil")

	// ErrInvalidAvroLimit is reported by Validate for an Avro limit key that is
	// not a positive integer.
	ErrInvalidAvroLimit = fmt.Errorf("invalid Avro decode limit")
)

// NewConfiguration creates a new Configuration from a map of configuration values.
//
// A value of the wrong type is recorded and reported by Validate. So is a
// string that is not a valid enum name. Nothing is dropped silently. A nil
// value is treated as absent.
func NewConfiguration(configs map[string]interface{}) *Configuration {
	c := &Configuration{
		DataFormat:     DataFormatUnknown,
		AvroRecordType: AvroRecordTypeUnknown,
	}
	c.buildConfigs(configs)
	return c
}

// Validate reports every configuration value that NewConfiguration could not
// apply, joined into one error. It also reports an enum field that holds a
// value outside its constants, which a struct literal can set. It returns nil
// when all values were applied.
func (c *Configuration) Validate() error {
	if c == nil {
		return ErrNilConfig
	}
	problems := append([]error(nil), c.problems...)
	if !c.DataFormat.valid() {
		problems = append(problems, enumProblem(DataFormatTypeKey, int(c.DataFormat)))
	}
	if !c.AvroRecordType.valid() {
		problems = append(problems, enumProblem(AvroRecordTypeKey, int(c.AvroRecordType)))
	}
	if !c.ProtobufMessageType.valid() {
		problems = append(problems, enumProblem(ProtobufMessageTypeKey, int(c.ProtobufMessageType)))
	}
	return errors.Join(problems...)
}

// Clone returns a copy that does not share the GsrConfig map with c. A
// serializer or deserializer keeps a clone, so later changes to the caller's
// configuration cannot reach it. Values that hold behavior, such as the
// credentials provider and the message descriptor, are shared. Clone of a nil
// configuration is nil.
func (c *Configuration) Clone() *Configuration {
	if c == nil {
		return nil
	}
	clone := *c
	clone.GsrConfig = maps.Clone(c.GsrConfig)
	clone.AvroSpecificTypes = maps.Clone(c.AvroSpecificTypes)
	clone.JsonClassTypes = maps.Clone(c.JsonClassTypes)
	clone.JsonClassNameAllowlist = append([]string(nil), c.JsonClassNameAllowlist...)
	clone.ProtobufMessageAllowlist = append([]string(nil), c.ProtobufMessageAllowlist...)
	clone.problems = append([]error(nil), c.problems...)
	return &clone
}

func enumProblem(key string, value int) error {
	return fmt.Errorf("configuration key %q: invalid value %d", key, value)
}

// invalidEnum records a typed enum value that is not one of its constants.
func (c *Configuration) invalidEnum(key string, value int) {
	c.problems = append(c.problems, enumProblem(key, value))
}

func (c *Configuration) buildConfigs(configs map[string]interface{}) {
	// GsrConfig is read first because it is the fallback source for the
	// string-form enum keys.
	c.validateAndSetGsrConfig(configs)
	c.validateAndSetAvroRecordType(configs)
	c.validateAndSetProtobufMessageDescriptor(configs)
	c.validateAndSetDataFormat(configs)
	c.validateAndSetAvroSpecificType(configs)
	c.validateAndSetAvroSpecificTypes(configs)
	c.validateAndSetJsonClassNames(configs)
	c.validateAndSetProtobufTypeResolution(configs)
	c.validateAndSetAvroLimits()
	c.validateAndSetProtobufMessageType(configs)
	c.validateAndSetProtobufPOJOMessage(configs)
	c.validateAndSetAvroReaderSchema(configs)
	c.validateAndSetIsKey(configs)
	c.validateAndSetCredentialsProvider(configs)
	c.validateAndSetSecondaryDeserializer(configs)
}

// wrongType records a value whose Go type does not match what the key expects.
func (c *Configuration) wrongType(key string, val interface{}, want string) {
	c.problems = append(c.problems, fmt.Errorf("configuration key %q: got %T, want %s", key, val, want))
}

// present returns the value for key. A missing key and a nil value are both
// treated as absent.
func present(configs map[string]interface{}, key string) (interface{}, bool) {
	val, ok := configs[key]
	if !ok || val == nil {
		return nil, false
	}
	return val, true
}

func (c *Configuration) validateAndSetGsrConfig(configs map[string]interface{}) {
	val, ok := present(configs, GSRConfigPathKey)
	if !ok {
		return
	}
	gsrConfig, ok := val.(map[string]string)
	if !ok {
		c.wrongType(GSRConfigPathKey, val, "map[string]string")
		return
	}
	c.GsrConfig = gsrConfig
}

func (c *Configuration) validateAndSetAvroSpecificType(configs map[string]interface{}) {
	val, ok := present(configs, AvroSpecificTypeKey)
	if !ok {
		return
	}
	specificType, ok := val.(reflect.Type)
	if !ok {
		c.wrongType(AvroSpecificTypeKey, val, "reflect.Type")
		return
	}
	if !isStructType(specificType) {
		c.problems = append(c.problems, fmt.Errorf("configuration key %q: type is %v, want a struct type", AvroSpecificTypeKey, specificType))
		return
	}
	c.AvroSpecificType = specificType
}

func (c *Configuration) validateAndSetAvroSpecificTypes(configs map[string]interface{}) {
	val, ok := present(configs, AvroSpecificTypesKey)
	if !ok {
		return
	}
	types, ok := val.(map[string]reflect.Type)
	if !ok {
		c.wrongType(AvroSpecificTypesKey, val, "map[string]reflect.Type")
		return
	}
	c.AvroSpecificTypes = make(map[string]reflect.Type, len(types))
	for name, t := range types {
		if !isStructType(t) {
			c.problems = append(c.problems, fmt.Errorf("configuration key %q: type for %q is %v, want a struct type", AvroSpecificTypesKey, name, t))
			continue
		}
		c.AvroSpecificTypes[name] = t
	}
}

// isStructType reports whether t is a struct type or a pointer to one.
func isStructType(t reflect.Type) bool {
	if t != nil && t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	return t != nil && t.Kind() == reflect.Struct
}

func (c *Configuration) validateAndSetProtobufMessageType(configs map[string]interface{}) {
	val, ok := present(configs, ProtobufMessageTypeKey)
	if !ok {
		// Fall back to the string key shared with the Java configuration.
		if name, ok := c.GsrConfig[ProtobufMessageTypeKey]; ok {
			c.setProtobufMessageTypeFromString(name)
		}
		return
	}
	switch v := val.(type) {
	case ProtobufMessageType:
		if v.valid() {
			c.ProtobufMessageType = v
		} else {
			c.invalidEnum(ProtobufMessageTypeKey, int(v))
		}
	case string:
		c.setProtobufMessageTypeFromString(v)
	default:
		c.wrongType(ProtobufMessageTypeKey, val, "ProtobufMessageType or string")
	}
}

// setProtobufMessageTypeFromString applies a present value. Java reads it
// with valueOf, so an empty name is rejected (GlueSchemaRegistryConfiguration.java:294-299).
func (c *Configuration) setProtobufMessageTypeFromString(name string) {
	switch name {
	case ProtobufMessageTypePOJO.String():
		c.ProtobufMessageType = ProtobufMessageTypePOJO
	case ProtobufMessageTypeDynamic.String():
		c.ProtobufMessageType = ProtobufMessageTypeDynamic
	default:
		c.problems = append(c.problems, fmt.Errorf("configuration key %q: invalid value %q (want one of POJO, DYNAMIC_MESSAGE)", ProtobufMessageTypeKey, name))
	}
}

func (c *Configuration) validateAndSetProtobufPOJOMessage(configs map[string]interface{}) {
	val, ok := present(configs, ProtobufPOJOTypeKey)
	if !ok {
		return
	}
	msg, ok := val.(proto.Message)
	if !ok {
		c.wrongType(ProtobufPOJOTypeKey, val, "proto.Message")
		return
	}
	c.ProtobufPOJOMessage = msg
}

func (c *Configuration) validateAndSetDataFormat(configs map[string]interface{}) {
	val, ok := present(configs, DataFormatTypeKey)
	if !ok {
		// Fall back to the Java string key, at the top level or in GsrConfig.
		val, ok = present(configs, DataFormatKey)
		if !ok {
			c.setDataFormatFromString(DataFormatKey, c.GsrConfig[DataFormatKey])
			return
		}
		name, isString := val.(string)
		if !isString {
			c.wrongType(DataFormatKey, val, "string")
			return
		}
		c.setDataFormatFromString(DataFormatKey, name)
		return
	}
	switch v := val.(type) {
	case DataFormat:
		if v.valid() {
			c.DataFormat = v
		} else {
			c.invalidEnum(DataFormatTypeKey, int(v))
		}
	case string:
		c.setDataFormatFromString(DataFormatTypeKey, v)
	default:
		c.wrongType(DataFormatTypeKey, val, "DataFormat or string")
	}
}

// setDataFormatFromString applies a data format name. Java upper-cases the
// value, so the match ignores letter case.
func (c *Configuration) setDataFormatFromString(key, name string) {
	switch strings.ToUpper(name) {
	case "":
	case DataFormatAvro.String():
		c.DataFormat = DataFormatAvro
	case DataFormatJSON.String():
		c.DataFormat = DataFormatJSON
	case DataFormatProtobuf.String():
		c.DataFormat = DataFormatProtobuf
	default:
		c.problems = append(c.problems, fmt.Errorf("configuration key %q: invalid value %q (want one of AVRO, JSON, PROTOBUF)", key, name))
	}
}

func (c *Configuration) validateAndSetAvroRecordType(configs map[string]interface{}) {
	val, ok := present(configs, AvroRecordTypeKey)
	if !ok {
		// Fall back to the string key shared with the Java configuration.
		if name, ok := c.GsrConfig[AvroRecordTypeKey]; ok {
			c.setAvroRecordTypeFromString(name)
		}
		return
	}
	switch v := val.(type) {
	case AvroRecordType:
		if v.valid() {
			c.AvroRecordType = v
		} else {
			c.invalidEnum(AvroRecordTypeKey, int(v))
		}
	case string:
		c.setAvroRecordTypeFromString(v)
	default:
		c.wrongType(AvroRecordTypeKey, val, "AvroRecordType or string")
	}
}

// setAvroRecordTypeFromString applies a present value. Java reads it with
// valueOf, so an empty name is rejected (GlueSchemaRegistryConfiguration.java:287-292).
func (c *Configuration) setAvroRecordTypeFromString(name string) {
	switch name {
	case "GENERIC_RECORD":
		c.AvroRecordType = AvroRecordTypeGeneric
	case "SPECIFIC_RECORD":
		c.AvroRecordType = AvroRecordTypeSpecific
	default:
		c.problems = append(c.problems, fmt.Errorf("configuration key %q: invalid value %q (want one of GENERIC_RECORD, SPECIFIC_RECORD)", AvroRecordTypeKey, name))
	}
}

func (c *Configuration) validateAndSetProtobufMessageDescriptor(configs map[string]interface{}) {
	val, ok := present(configs, ProtobufMessageDescriptorKey)
	if !ok {
		return
	}
	messageDescriptor, ok := val.(protoreflect.MessageDescriptor)
	if !ok {
		c.wrongType(ProtobufMessageDescriptorKey, val, "protoreflect.MessageDescriptor")
		return
	}
	c.ProtobufMessageDescriptor = messageDescriptor
}

func (c *Configuration) validateAndSetAvroReaderSchema(configs map[string]interface{}) {
	val, ok := present(configs, AvroReaderSchemaKey)
	if !ok {
		// The key also works in the GsrConfig map, like the string-form enum
		// keys. The top-level key wins when both are set.
		c.AvroReaderSchema = c.GsrConfig[AvroReaderSchemaKey]
		return
	}
	readerSchema, ok := val.(string)
	if !ok {
		c.wrongType(AvroReaderSchemaKey, val, "string")
		return
	}
	c.AvroReaderSchema = readerSchema
}

func (c *Configuration) validateAndSetIsKey(configs map[string]interface{}) {
	val, ok := present(configs, IsKeyKey)
	if !ok {
		return
	}
	isKey, ok := val.(bool)
	if !ok {
		c.wrongType(IsKeyKey, val, "bool")
		return
	}
	c.IsKey = isKey
}

func (c *Configuration) validateAndSetCredentialsProvider(configs map[string]interface{}) {
	val, ok := present(configs, CredentialsProviderKey)
	if !ok {
		return
	}
	provider, ok := val.(aws.CredentialsProvider)
	if !ok {
		c.wrongType(CredentialsProviderKey, val, "aws.CredentialsProvider")
		return
	}
	c.CredentialsProvider = provider
}

func (c *Configuration) validateAndSetSecondaryDeserializer(configs map[string]interface{}) {
	val, ok := present(configs, SecondaryDeserializerKey)
	if !ok {
		return
	}
	secondary, ok := val.(SecondaryDeserializer)
	if !ok {
		c.wrongType(SecondaryDeserializerKey, val, "SecondaryDeserializer")
		return
	}
	c.SecondaryDeserializer = secondary
}

// GsrConfig keys of the Java JSON className settings.
const (
	jsonClassNameResolutionKey = "jsonClassNameResolutionEnabled"
	jsonClassNameAllowlistKey  = "jsonClassNameAllowlist"
)

func (c *Configuration) validateAndSetJsonClassNames(configs map[string]interface{}) {
	if val, ok := present(configs, JsonClassTypesKey); ok {
		types, isMap := val.(map[string]reflect.Type)
		if !isMap {
			c.wrongType(JsonClassTypesKey, val, "map[string]reflect.Type")
		} else {
			c.JsonClassTypes = make(map[string]reflect.Type, len(types))
			for name, t := range types {
				if t == nil {
					c.problems = append(c.problems, fmt.Errorf("configuration key %q: type for %q is nil", JsonClassTypesKey, name))
					continue
				}
				c.JsonClassTypes[name] = t
			}
		}
	}
	// Boolean.parseBoolean: only "true", in any letter case, turns it on.
	c.JsonClassNameResolutionEnabled = strings.EqualFold(c.GsrConfig[jsonClassNameResolutionKey], "true")
	allowlist, err := parseAllowlist(jsonClassNameAllowlistKey, c.GsrConfig[jsonClassNameAllowlistKey])
	if err != nil {
		c.problems = append(c.problems, err)
		return
	}
	c.JsonClassNameAllowlist = allowlist
}

// JsonClassNameAllowed reports whether the allowlist permits a schema className.
// An entry matches exactly, or as a package when it ends in ".*". The package
// form does not reach nested packages. An empty allowlist allows nothing.
func (c *Configuration) JsonClassNameAllowed(className string) bool {
	return className != "" && matchesAllowlist(className, c.JsonClassNameAllowlist)
}

// parseAllowlist reads a comma-separated allowlist as Java does. It trims each
// entry and drops empty ones. A bare wildcard is an error, because it would
// allow every name.
func parseAllowlist(key, value string) ([]string, error) {
	var entries []string
	for _, entry := range strings.Split(value, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if entry == "*" || entry == ".*" {
			return nil, fmt.Errorf("configuration key %q: must not contain a bare wildcard, list names or scope a package such as \"com.example.*\"", key)
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

// matchesAllowlist reports whether name equals an entry, or sits directly in
// the package of an entry that ends in ".*".
func matchesAllowlist(name string, allowlist []string) bool {
	for _, entry := range allowlist {
		if entry == name {
			return true
		}
		if !strings.HasSuffix(entry, ".*") || entry == ".*" {
			continue
		}
		// Keep the dot, so that "a.b.*" does not match "a.bc".
		rest, found := strings.CutPrefix(name, strings.TrimSuffix(entry, "*"))
		if found && rest != "" && !strings.Contains(rest, ".") {
			return true
		}
	}
	return false
}

const protobufMessageAllowlistKey = "protobufMessageAllowlist"

func (c *Configuration) validateAndSetProtobufTypeResolution(configs map[string]interface{}) {
	if val, ok := present(configs, ProtobufTypeResolverKey); ok {
		resolver, isResolver := val.(ProtobufTypeResolver)
		if isResolver {
			c.ProtobufTypeResolver = resolver
		} else {
			c.wrongType(ProtobufTypeResolverKey, val, "ProtobufTypeResolver")
		}
	}
	allowlist, err := parseAllowlist(protobufMessageAllowlistKey, c.GsrConfig[protobufMessageAllowlistKey])
	if err != nil {
		c.problems = append(c.problems, err)
		return
	}
	c.ProtobufMessageAllowlist = allowlist
}

// ProtobufMessageAllowed reports whether the allowlist permits a message full
// name. The entry syntax is that of JsonClassNameAllowed. An empty allowlist
// allows every name, as Java does for Protobuf.
func (c *Configuration) ProtobufMessageAllowed(fullName string) bool {
	if len(c.ProtobufMessageAllowlist) == 0 {
		return true
	}
	return fullName != "" && matchesAllowlist(fullName, c.ProtobufMessageAllowlist)
}

const (
	avroMaxByteSliceSizeKey  = "avroMaxByteSliceSize"
	avroMaxSliceAllocSizeKey = "avroMaxSliceAllocSize"
)

// validateAndSetAvroLimits reads the two Avro decode limits from GsrConfig.
// A value that is not a positive integer is a problem, and so is an empty one.
func (c *Configuration) validateAndSetAvroLimits() {
	for key, dst := range map[string]*int{
		avroMaxByteSliceSizeKey:  &c.AvroMaxByteSliceSize,
		avroMaxSliceAllocSizeKey: &c.AvroMaxSliceAllocSize,
	} {
		value, ok := c.GsrConfig[key]
		if !ok {
			continue
		}
		n, err := strconv.Atoi(value)
		if err != nil || n <= 0 {
			c.problems = append(c.problems, fmt.Errorf("%w: configuration key %q: %q is not a positive integer", ErrInvalidAvroLimit, key, value))
			continue
		}
		*dst = n
	}
}
