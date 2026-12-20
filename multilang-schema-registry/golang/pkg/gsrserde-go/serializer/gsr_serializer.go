// Package serializer provides the Serializer that combines
// format-layer payload encoding with core wire-format encoding.
//
// # Transport-agnostic
//
// Although the Serialize method accepts a `topic` parameter (named after
// Kafka convention), this package has no Kafka dependency. The `topic`
// argument is simply a string identifier that the configured
// SchemaNameStrategy maps to a Glue schema name. Callers may pass a Kinesis
// stream name, an SQS queue name, an S3 key prefix, an HTTP path, or any
// other application-defined identifier. The production library at
// pkg/gsrserde-go/ imports no Kafka libraries; reference Kafka adapters live
// in integration-tests/pkg/clients/.
package serializer

import (
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/avro"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/json"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/protobuf"
)

// ErrUnsupportedDataFormat is returned when an unsupported data format is requested.
var ErrUnsupportedDataFormat = fmt.Errorf("unsupported data format")

// ErrClosed is returned after Close. It wraps ErrGSR.
var ErrClosed = fmt.Errorf("%w: serializer is closed", gsrcore.ErrGSR)

// ErrNilData is returned by ValidateData when data is nil.
var ErrNilData = errors.New("data cannot be nil")

// Serializer combines the format-layer SerDe and the GSR wire-format
// encode. It owns a *gsrcore.GsrEncoder for the header/compression/UUID
// resolution; the format-layer DataFormatSerializer handles the payload
// encoding.
type Serializer struct {
	coreEncoder      *gsrcore.GsrEncoder
	formatSerializer DataFormatSerializer
	config           *common.Configuration
	schemaNaming     gsrcore.SchemaNameStrategy
	closed           atomic.Bool

	jsonOnce      sync.Once
	jsonValidator DataFormatSerializer
}

// schemaNameConfigKey is the Java configuration key that fixes the schema
// name for every message. It takes precedence over the naming strategy.
const schemaNameConfigKey = "schemaName"

// fixedNameStrategy returns the same schema name for every transport name.
type fixedNameStrategy struct{ name string }

func (f fixedNameStrategy) SchemaName(string, interface{}, bool) string { return f.name }

// NewSerializer is the production constructor. It builds a real
// *gsrcore.GsrEncoder from the config's GsrConfig map (which in turn loads
// an aws.Config and instantiates the Glue SDK client) and uses
// DefaultSchemaNameStrategy. The options reach the core encoder, so
// core.WithHTTPClient and core.WithGlueClient work here. An option that sets
// the credentials provider wins over the configuration.
func NewSerializer(config *common.Configuration, clientOpts ...gsrcore.ClientOption) (*Serializer, error) {
	if config == nil {
		return nil, fmt.Errorf("configuration cannot be nil")
	}
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}
	var opts []gsrcore.ClientOption
	if config.CredentialsProvider != nil {
		opts = append(opts, gsrcore.WithCredentialsProvider(config.CredentialsProvider))
	}
	enc, err := gsrcore.NewGsrEncoder(config.GsrConfig, append(opts, clientOpts...)...)
	if err != nil {
		return nil, fmt.Errorf("failed to create core encoder: %w", err)
	}
	return NewSerializerWithEncoderAndStrategy(config, enc, gsrcore.DefaultSchemaNameStrategy{})
}

// NewSerializerWithEncoder is the test-seam constructor: callers supply a
// pre-built *gsrcore.GsrEncoder (typically backed by a fake GlueClient via
// gsrcore.NewGsrEncoderForTest) and get the default SchemaNameStrategy.
func NewSerializerWithEncoder(config *common.Configuration, enc *gsrcore.GsrEncoder) (*Serializer, error) {
	return NewSerializerWithEncoderAndStrategy(config, enc, gsrcore.DefaultSchemaNameStrategy{})
}

// NewSerializerWithEncoderAndStrategy is the most general constructor. The
// production NewSerializer and the test seam NewSerializerWithEncoder both
// route through this. The schema name comes from the schemaName entry in
// config.GsrConfig when set, then from strategy, then from the topic.
func NewSerializerWithEncoderAndStrategy(config *common.Configuration, enc *gsrcore.GsrEncoder, strategy gsrcore.SchemaNameStrategy) (*Serializer, error) {
	if config == nil {
		return nil, fmt.Errorf("configuration cannot be nil")
	}
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}
	// The serializer keeps its own copy, so a later change to the caller's
	// configuration cannot relabel or race with serialization.
	config = config.Clone()
	if enc == nil {
		return nil, fmt.Errorf("encoder cannot be nil")
	}
	// Guard against both untyped nil and typed-nil interface values
	// (e.g. a caller passing `var s *MyStrategy = nil` would otherwise
	// slip past `strategy == nil` and nil-deref inside SchemaName at
	// the first Serialize call). reflect.Value.IsNil panics on non-nilable
	// kinds, so only call it when the kind is one of the nilable shapes.
	if strategy == nil {
		strategy = gsrcore.DefaultSchemaNameStrategy{}
	} else {
		v := reflect.ValueOf(strategy)
		switch v.Kind() {
		case reflect.Ptr, reflect.Interface, reflect.Chan, reflect.Func, reflect.Map, reflect.Slice:
			if v.IsNil() {
				strategy = gsrcore.DefaultSchemaNameStrategy{}
			}
		}
	}
	// A schemaName in the configuration wins over any strategy, as in Java.
	if name := config.GsrConfig[schemaNameConfigKey]; name != "" {
		strategy = fixedNameStrategy{name: name}
	}
	formatSer, err := newFormatSerializer(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create format serializer: %w", err)
	}
	return &Serializer{
		coreEncoder:      enc,
		formatSerializer: formatSer,
		config:           config,
		schemaNaming:     strategy,
	}, nil
}

// newFormatSerializer returns a new serializer for the configured data format.
// Each constructor result is checked before it becomes an interface value, so
// a failure never yields a non-nil interface around a nil pointer.
func newFormatSerializer(config *common.Configuration) (DataFormatSerializer, error) {
	switch config.DataFormat {
	case common.DataFormatProtobuf:
		ser, err := protobuf.NewProtobufSerializer(config)
		if err != nil {
			return nil, err
		}
		return ser, nil
	case common.DataFormatAvro:
		ser, err := avro.NewAvroSerializer(config)
		if err != nil {
			return nil, err
		}
		return ser, nil
	case common.DataFormatJSON:
		ser, err := json.NewJsonSerializer(config)
		if err != nil {
			return nil, err
		}
		return ser, nil
	default:
		return nil, fmt.Errorf("%w: %v", ErrUnsupportedDataFormat, config.DataFormat)
	}
}

// Serialize encodes a payload using the configured format serializer and
// prepends the GSR wire-format header (delegated to core).
func (s *Serializer) Serialize(topic string, data interface{}) ([]byte, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}
	if data == nil {
		return nil, nil
	}

	schema, err := s.schemaFromData(data, topic)
	if err != nil {
		return nil, fmt.Errorf("failed to create schema from data: %w", err)
	}

	serializedData, err := s.formatSerializer.Serialize(data)
	if err != nil {
		return nil, fmt.Errorf("failed to serialize data: %w", err)
	}

	encodedData, err := s.coreEncoder.Encode(serializedData, topic, schema)
	if err != nil {
		if errors.Is(err, gsrcore.ErrClosed) {
			return nil, ErrClosed
		}
		return nil, fmt.Errorf("failed to encode GSR data: %w", err)
	}
	return encodedData, nil
}

// Encode frames bytes that are already in the data format of schema. It
// registers or looks up the schema, compresses when configured and adds the
// GSR header. It is the counterpart of Java GlueSchemaRegistrySerializer.encode.
//
// Like Java, it checks JSON bytes against the schema definition before it
// registers anything. Empty JSON bytes are rejected. Avro and Protobuf bytes
// are not checked, because their validators are no-ops in Java.
//
// For a Protobuf schema, data must not carry the message index. Set
// schema.AdditionalInfo to the full name of the message, and Encode adds the
// index. Java leaves that to the caller. See the README section "Raw-bytes
// encode and decode".
func (s *Serializer) Encode(transportName string, schema *gsrcore.Schema, data []byte) ([]byte, error) {
	if s.closed.Load() {
		return nil, ErrClosed
	}
	if schema == nil {
		return nil, fmt.Errorf("schema cannot be nil")
	}
	if schema.DataFormat == common.DataFormatJSON.String() {
		if err := s.jsonFormatValidator().Validate(schema.SchemaDefinition, data); err != nil {
			return nil, fmt.Errorf("failed to validate data against the schema: %w", err)
		}
	}
	encoded, err := s.coreEncoder.Encode(data, transportName, schema)
	if err != nil {
		if errors.Is(err, gsrcore.ErrClosed) {
			return nil, ErrClosed
		}
		return nil, fmt.Errorf("failed to encode GSR data: %w", err)
	}
	return encoded, nil
}

// jsonFormatValidator returns the JSON serializer that checks raw bytes. It is
// the configured format serializer when the format is JSON.
func (s *Serializer) jsonFormatValidator() DataFormatSerializer {
	if s.config.DataFormat == common.DataFormatJSON {
		return s.formatSerializer
	}
	s.jsonOnce.Do(func() {
		cfg := *s.config
		cfg.DataFormat = common.DataFormatJSON
		s.jsonValidator, _ = newFormatSerializer(&cfg)
	})
	return s.jsonValidator
}

// ValidateData reports whether data can be serialized. It runs the format
// serialization that Serialize runs and drops the bytes, so it fails when
// Serialize would fail before the registry is called. It does not look up the
// schema and adds no framing.
func (s *Serializer) ValidateData(data interface{}) error {
	if s.closed.Load() {
		return ErrClosed
	}
	if isNil(data) {
		return ErrNilData
	}
	if _, err := s.formatSerializer.Serialize(data); err != nil {
		return fmt.Errorf("failed to serialize data: %w", err)
	}
	return nil
}

// isNil reports whether data is nil or a nil pointer, map, slice, channel or
// function inside an interface.
func isNil(data interface{}) bool {
	if data == nil {
		return true
	}
	switch v := reflect.ValueOf(data); v.Kind() {
	case reflect.Ptr, reflect.Map, reflect.Slice, reflect.Chan, reflect.Func, reflect.Interface:
		return v.IsNil()
	}
	return false
}

// schemaFromData mirrors the legacy getSchemaFromData but routes the
// schema name through the injected SchemaNameStrategy rather than the
// fixed "topic + \"-value\"" name of earlier releases.
func (s *Serializer) schemaFromData(data interface{}, topic string) (*gsrcore.Schema, error) {
	if data == nil {
		return nil, ErrNilData
	}

	schema := &gsrcore.Schema{DataFormat: s.config.DataFormat.String()}

	definition, err := s.formatSerializer.GetSchemaDefinition(data)
	if err != nil {
		return nil, fmt.Errorf("failed to get schema definition: %w", err)
	}
	schema.SchemaDefinition = definition

	if err := s.formatSerializer.SetAdditionalSchemaInfo(data, schema); err != nil {
		return nil, fmt.Errorf("failed to set additional schema info: %w", err)
	}

	schema.SchemaName = s.schemaNaming.SchemaName(topic, data, s.config.IsKey)
	return schema, nil
}

// GetConfiguration returns a copy of the configuration. Changing the copy does
// not change the serializer.
func (s *Serializer) GetConfiguration() *common.Configuration {
	return s.config.Clone()
}

// Close releases all resources owned by the serializer.
func (s *Serializer) Close() error {
	if s == nil || !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	if s.coreEncoder != nil {
		if err := s.coreEncoder.Close(); err != nil {
			return fmt.Errorf("failed to close core encoder: %w", err)
		}
	}
	return nil
}

// CoreEncoderForTest returns the core encoder, so tests can read and evict its
// cache. Production code does not call it.
func (s *Serializer) CoreEncoderForTest() *gsrcore.GsrEncoder {
	return s.coreEncoder
}
