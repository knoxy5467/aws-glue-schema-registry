package gsrserde

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"golang.org/x/sync/singleflight"
)

// GsrDecoder parses GSR-framed payloads.
type GsrDecoder struct {
	client       GlueClient
	registryName string
	schemaCache  Cache

	// maxDecompressed is the inflate cap. Zero selects the default.
	maxDecompressed int

	// schemaGroup joins concurrent first decodes of one version ID into one
	// GetSchemaVersion call.
	schemaGroup singleflight.Group

	// closed is set by Close. The client wrapper then refuses Glue calls.
	closed closeGate
}

// NewGsrDecoder creates a new decoder from a config map.
func NewGsrDecoder(configMap map[string]string, opts ...ClientOption) (*GsrDecoder, error) {
	config, err := LoadConfigFromMap(configMap, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to load config: %w", err)
	}

	client, err := newGlueClient(config, newClientOptions(opts).glueClient)
	if err != nil {
		return nil, err
	}

	cache, err := NewCacheWithOptions(CacheOptions{
		TTLMillis: config.TimeToLiveMillis,
		Size:      config.CacheSize,
		Disabled:  config.CacheSize == 0,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create cache: %w", err)
	}

	dec := &GsrDecoder{
		registryName:    config.RegistryName,
		schemaCache:     cache,
		maxDecompressed: config.MaxDecompressedBytes,
	}
	dec.client = newClosableClient(client, &dec.closed)
	return dec, nil
}

// Decode parses the 18-byte GSR prefix, decompresses if necessary, strips the
// protobuf message-index for PROTOBUF payloads, and returns the original
// payload bytes. It is DecodeWithSchema without the schema.
func (d *GsrDecoder) Decode(data []byte) ([]byte, error) {
	payload, _, _, err := d.decodeFrame(data)
	return payload, err
}

// CanDecodeData reports whether data is GSR-framed: at least 18 bytes, version
// byte 0x03, compression byte in {0x00, 0x05}. Matches Java
// GlueSchemaRegistryDeserializerDataParser.isDataCompatible.
func (d *GsrDecoder) CanDecodeData(data []byte) bool {
	if len(data) < WireFormatHeaderSize {
		return false
	}
	if data[0] != WireFormatVersionByte {
		return false
	}
	if data[1] != CompressionByteNone && data[1] != CompressionByteZlib {
		return false
	}
	return true
}

// DecodeSchema returns the Schema referenced by the wire-format prefix without
// returning the underlying payload bytes. A failed lookup wraps ErrGSR, as it
// does in Decode.
func (d *GsrDecoder) DecodeSchema(data []byte) (*Schema, error) {
	schemaVersionID, _, _, err := DecodeWireFormat(data)
	if err != nil {
		return nil, err
	}
	schema, err := d.getSchemaByVersionID(schemaVersionID)
	if err != nil {
		return nil, deserializationFailure("failed to get schema", err)
	}
	return schema, nil
}

// Close waits for the Glue calls already in flight and purges the schema
// cache. A call that started before Close returns its Glue result. A call
// that starts after Close fails with ErrClosed.
func (d *GsrDecoder) Close() error {
	d.closed.close()
	d.schemaCache.Close()
	return nil
}

// getSchemaByVersionID looks up a schema by its Glue schema-version UUID,
// falling through to a GetSchemaVersion call on a miss. Java does the same
// (AWSSchemaRegistryClient.getSchemaVersionResponse): there is no name-based path.
//
// Concurrent first decodes of one UUID share a single Glue call. An expired
// entry is reloaded on first use and kept when the reload fails.
func (d *GsrDecoder) getSchemaByVersionID(schemaVersionID string) (*Schema, error) {
	fetch := func() (interface{}, error) {
		return d.fetchSchemaVersion(schemaVersionID)
	}
	cached, err := loadOrFetch(d.schemaCache, &d.schemaGroup, schemaVersionID, fetch, fetch)
	if err != nil {
		return nil, err
	}
	return cached.(*Schema), nil
}

// fetchSchemaVersion reads one schema version from Glue.
func (d *GsrDecoder) fetchSchemaVersion(schemaVersionID string) (*Schema, error) {
	resp, err := d.client.GetSchemaVersion(context.Background(), &glue.GetSchemaVersionInput{
		SchemaVersionId: &schemaVersionID,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get schema: %w", err)
	}
	if resp == nil || resp.SchemaDefinition == nil {
		return nil, errors.New("GetSchemaVersion returned no SchemaDefinition")
	}

	schemaName := ""
	if resp.SchemaArn != nil {
		schemaName = extractSchemaNameFromArn(*resp.SchemaArn)
	}

	return &Schema{
		SchemaName:       schemaName,
		SchemaDefinition: *resp.SchemaDefinition,
		DataFormat:       string(resp.DataFormat),
		SchemaVersionID:  schemaVersionID,
	}, nil
}

// extractSchemaNameFromArn returns the schema name from an arn:aws:glue:...:
// schema/registry/name ARN, or "" when the input doesn't look like such an ARN.
func extractSchemaNameFromArn(arn string) string {
	if strings.Contains(arn, ":") {
		parts := strings.Split(arn, ":")
		if len(parts) > 0 {
			resourcePart := parts[len(parts)-1]
			if strings.Contains(resourcePart, "/") {
				pathParts := strings.Split(resourcePart, "/")
				if len(pathParts) >= 3 {
					return pathParts[len(pathParts)-1]
				}
			}
		}
	}
	return ""
}
