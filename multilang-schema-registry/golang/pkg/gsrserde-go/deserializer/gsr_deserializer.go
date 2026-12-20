// Package deserializer provides the Deserializer that combines
// core wire-format decoding with format-layer payload decoding.
//
// # Transport-agnostic
//
// Although the Deserialize method accepts a `topic` parameter (named after
// Kafka convention), this package has no Kafka dependency. The `topic`
// argument is retained for API symmetry with the serializer but is not
// consumed by the core decoder. The wire-format prefix carries the
// schema-version-id directly. Callers may pass a Kinesis stream name, an SQS
// queue name, an HTTP path, or any other application-defined identifier (or
// the empty string). The production library at pkg/gsrserde-go/ imports no
// Kafka libraries; reference Kafka adapters live in
// integration-tests/pkg/clients/.
//
// # Secondary deserializer
//
// Java's GlueSchemaRegistryKafkaDeserializer sends a message to a
// "secondaryDeserializer" when its first byte is not the GSR header version
// byte. Set one with the typed key common.SecondaryDeserializerKey. Its value
// is a common.SecondaryDeserializer, which has the Deserialize method of this
// type. That path makes no Glue call. Java loads the class by name, and Go
// ignores a class name in the GsrConfig map.
//
// Without a secondary deserializer, such a payload makes Deserialize return
// an error that wraps gsrcore.ErrIncompatibleData. A malformed 18-byte header
// does the same. Route such a payload yourself.
//
//	result, err := d.Deserialize(topic, data)
//	if errors.Is(err, gsrcore.ErrIncompatibleData) {
//	    // payload is not GSR-framed; route to your own decoder
//	}
package deserializer

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer/avro"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer/json"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer/protobuf"
)

// ErrUnsupportedDataFormat wraps ErrGSR, as Deserialize can return it.
var ErrUnsupportedDataFormat = fmt.Errorf("%w: unsupported data format", gsrcore.ErrGSR)

// ErrClosed is returned after Close. It wraps ErrGSR.
var ErrClosed = fmt.Errorf("%w: deserializer is closed", gsrcore.ErrGSR)

// ErrNilData is the sentinel for nil data input on the read-side surfaces
// (GetSchema). Deserialize itself returns nil on nil input (Java parity).
var ErrNilData = errors.New("data cannot be nil")

// Deserializer combines the GSR wire-format decode (via core) and the
// format-layer payload decode. The format of each message comes from the
// registry data format of its schema, as in Java. A configured DataFormat only
// builds that format's deserializer at construction.
type Deserializer struct {
	coreDecoder *gsrcore.GsrDecoder
	config      *common.Configuration
	closed      atomic.Bool

	formatsMu sync.RWMutex
	formats   map[string]DataFormatDeserializer
}

// NewDeserializer is the production constructor. The options reach the core
// decoder, so core.WithHTTPClient and core.WithGlueClient work here. An option
// that sets the credentials provider wins over the configuration.
func NewDeserializer(config *common.Configuration, clientOpts ...gsrcore.ClientOption) (*Deserializer, error) {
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
	dec, err := gsrcore.NewGsrDecoder(decoderConfigMap(config), append(opts, clientOpts...)...)
	if err != nil {
		return nil, fmt.Errorf("failed to create core decoder: %w", err)
	}
	return NewDeserializerWithDecoder(config, dec)
}

// decoderConfigMap returns the GsrConfig map for the core decoder. The decoder
// reports the secondary deserializer in its User-Agent telemetry when the
// secondaryDeserializer key holds a value. The key follows the typed value, so
// a class name from a Java configuration file does not count.
func decoderConfigMap(config *common.Configuration) map[string]string {
	out := make(map[string]string, len(config.GsrConfig)+1)
	for k, v := range config.GsrConfig {
		out[k] = v
	}
	delete(out, common.SecondaryDeserializerKey)
	if config.SecondaryDeserializer != nil {
		out[common.SecondaryDeserializerKey] = fmt.Sprintf("%T", config.SecondaryDeserializer)
	}
	return out
}

// NewDeserializerWithDecoder is the test-seam constructor: callers supply a
// pre-built *gsrcore.GsrDecoder (typically backed by a fake GlueClient via
// gsrcore.NewGsrDecoderForTest).
func NewDeserializerWithDecoder(config *common.Configuration, dec *gsrcore.GsrDecoder) (*Deserializer, error) {
	if config == nil {
		return nil, fmt.Errorf("configuration cannot be nil")
	}
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}
	if dec == nil {
		return nil, fmt.Errorf("decoder cannot be nil")
	}
	// The deserializer keeps its own copy, so a later change to the caller's
	// configuration cannot change the formats it builds or race with them.
	config = config.Clone()
	d := &Deserializer{
		coreDecoder: dec,
		config:      config,
		formats:     make(map[string]DataFormatDeserializer),
	}
	// A configured format is built now, so a bad setting fails at construction.
	if config.DataFormat != common.DataFormatUnknown {
		if _, err := d.formatDeserializer(config.DataFormat.String()); err != nil {
			return nil, err
		}
	}
	return d, nil
}

// formatDeserializer returns the deserializer for a registry data format name,
// building it on first use. Names that Glue reports as AVRO, JSON or PROTOBUF
// are supported. Any other name returns ErrUnsupportedDataFormat.
func (d *Deserializer) formatDeserializer(name string) (DataFormatDeserializer, error) {
	d.formatsMu.RLock()
	des, ok := d.formats[name]
	d.formatsMu.RUnlock()
	if ok {
		return des, nil
	}

	var format common.DataFormat
	switch name {
	case common.DataFormatAvro.String():
		format = common.DataFormatAvro
	case common.DataFormatJSON.String():
		format = common.DataFormatJSON
	case common.DataFormatProtobuf.String():
		format = common.DataFormatProtobuf
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedDataFormat, name)
	}

	d.formatsMu.Lock()
	defer d.formatsMu.Unlock()
	if des, ok := d.formats[name]; ok {
		return des, nil
	}
	cfg := *d.config
	cfg.DataFormat = format
	des, err := newFormatDeserializer(&cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create format deserializer: %w", err)
	}
	d.formats[name] = des
	return des, nil
}

// newFormatDeserializer returns a new deserializer for the configured data format.
func newFormatDeserializer(config *common.Configuration) (DataFormatDeserializer, error) {
	switch config.DataFormat {
	case common.DataFormatProtobuf:
		return protobuf.NewProtobufDeserializer(config)
	case common.DataFormatAvro:
		return avro.NewAvroDeserializer(config)
	case common.DataFormatJSON:
		return json.NewJsonDeserializer(config)
	default:
		return nil, fmt.Errorf("%w: %v", ErrUnsupportedDataFormat, config.DataFormat)
	}
}

// Deserialize decodes the GSR wire-format payload, looks up the schema via
// core's cache, and delegates payload decoding to the format-layer impl.
// The topic argument is retained for parity with the legacy/Java surface
// but is not used by the core decoder (the wire-format prefix carries the
// schema-version-id directly).
func (d *Deserializer) Deserialize(topic string, data []byte) (interface{}, error) {
	if d.closed.Load() {
		return nil, ErrClosed
	}
	if data == nil {
		return nil, nil
	}
	if secondary := d.config.SecondaryDeserializer; secondary != nil && len(data) > 0 && data[0] != gsrcore.WireFormatVersionByte {
		result, err := secondary.Deserialize(topic, data)
		if err != nil {
			// Java wraps every failure of the secondary in
			// AWSSchemaRegistryException (SecondaryDeserializer.java:87-98).
			return nil, fmt.Errorf("%w: secondary deserializer: %w", gsrcore.ErrGSR, err)
		}
		return result, nil
	}

	decodedBytes, schema, err := d.coreDecoder.DecodeWithSchema(data)
	if err != nil {
		if errors.Is(err, gsrcore.ErrClosed) {
			return nil, ErrClosed
		}
		return nil, fmt.Errorf("failed to decode GSR data: %w", err)
	}

	formatDes, err := d.formatDeserializer(schema.DataFormat)
	if err != nil {
		return nil, err
	}
	result, err := formatDes.Deserialize(decodedBytes, schema)
	if err != nil {
		return nil, fmt.Errorf("failed to deserialize %s data: %w", schema.DataFormat, err)
	}
	return result, nil
}

// CanDeserialize reports whether data is GSR-framed. It reads only the header,
// so it gives the same answer after Close.
func (d *Deserializer) CanDeserialize(data []byte) bool {
	return d.coreDecoder.CanDecodeData(data)
}

// GetSchema returns the schema referenced by the wire-format prefix without
// decoding the payload.
func (d *Deserializer) GetSchema(data []byte) (*gsrcore.Schema, error) {
	if d.closed.Load() {
		return nil, ErrClosed
	}
	if data == nil {
		return nil, ErrNilData
	}
	schema, err := d.coreDecoder.DecodeSchema(data)
	if errors.Is(err, gsrcore.ErrClosed) {
		return nil, ErrClosed
	}
	if err != nil {
		return nil, err
	}
	// The decoder caches the Schema and shares it between calls, so the caller
	// gets a copy. Its fields are strings, which cannot change.
	clone := *schema
	return &clone, nil
}

// GetConfiguration returns a copy of the configuration. Changing the copy does
// not change the deserializer.
func (d *Deserializer) GetConfiguration() *common.Configuration {
	return d.config.Clone()
}

// Close releases all resources owned by the deserializer.
func (d *Deserializer) Close() error {
	if d == nil || !d.closed.CompareAndSwap(false, true) {
		return nil
	}
	if d.coreDecoder != nil {
		if err := d.coreDecoder.Close(); err != nil {
			return fmt.Errorf("failed to close core decoder: %w", err)
		}
	}
	return nil
}
