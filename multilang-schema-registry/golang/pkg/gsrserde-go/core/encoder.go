package gsrserde

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"golang.org/x/sync/singleflight"
)

// schemaEvolutionMaxAttempts is the maximum number of GetSchemaVersion poll
// iterations, the same count as Java's MAX_SCHEMA_EVOLUTION_CHECK_RETRIES.
const schemaEvolutionMaxAttempts = 10

// schemaEvolutionMaxWaitInterval is the sleep before each GetSchemaVersion
// poll call. Java sleeps this long once and then polls back to back.
const schemaEvolutionMaxWaitInterval = 3 * time.Second

type Schema struct {
	SchemaDefinition string
	DataFormat       string
	SchemaName       string
	// SchemaVersionID is the version UUID from Glue that the wire prefix carries.
	// The cached path returns the same UUID as the live path.
	SchemaVersionID string
	// AdditionalInfo is format-layer metadata, such as the protobuf message
	// full name. Core keeps it through the cache and does not read it.
	AdditionalInfo string
}

type GsrEncoder struct {
	client        GlueClient
	registryName  string
	compatibility string
	tags          map[string]string
	// metadata carries the configured `metadata.<key>=<value>` entries that
	// LoadConfigFromMap parsed off the configMap. It is flushed to Glue via
	// `putSchemaVersionMetadataBatch` after a successful CreateSchema OR
	// RegisterSchemaVersion (Java parity in AWSSchemaRegistryClient.createSchema
	// and registerSchemaVersion). The cache-hit fast path does NOT flush metadata.
	metadata                      map[string]string
	schemaCache                   Cache
	description                   string
	schemaAutoRegistrationEnabled bool
	compressionType               string

	// sleepFn waits between polls of a PENDING version, as Java's
	// waitForSchemaEvolutionCheckToComplete does. Tests replace it.
	sleepFn func(time.Duration)

	// versionIDGroup joins concurrent first encodes of one schema, as Java's
	// LoadingCache does, so only one of them calls Glue.
	versionIDGroup singleflight.Group

	// closed is set by Close. The client wrapper then refuses Glue calls.
	closed closeGate
}

func NewGsrEncoder(configMap map[string]string, opts ...ClientOption) (*GsrEncoder, error) {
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

	enc := &GsrEncoder{
		registryName:                  config.RegistryName,
		compatibility:                 config.Compatibility,
		tags:                          config.Tags,
		metadata:                      config.Metadata,
		schemaCache:                   cache,
		description:                   config.Description,
		schemaAutoRegistrationEnabled: config.SchemaAutoRegistrationEnabled,
		compressionType:               config.CompressionType,
		sleepFn:                       time.Sleep,
	}
	enc.client = newClosableClient(client, &enc.closed)
	return enc, nil
}

// Encode prepends the 18-byte GSR wire-format prefix to data and returns the
// full payload. The prefix carries the schema-version UUID resolved by
// getSchemaVersionIdByDefinition.
//
// For PROTOBUF schemas the protobuf message-index varint is prepended BEFORE
// compression (mirrors Java
// serializer-deserializer/.../ProtobufWireFormatEncoder.java and
// SerializationDataEncoder.write — compress the schema-format-encoded bytes,
// then write the wire-format header).
func (s *GsrEncoder) Encode(data []byte, transportName string, schema *Schema) ([]byte, error) {
	if data == nil {
		return nil, NewSerializationError("data cannot be nil")
	}
	if schema == nil {
		return nil, NewSerializationError("schema cannot be nil")
	}

	schemaVersionID, err := s.getSchemaVersionIdByDefinition(schema.SchemaDefinition, schema.SchemaName, schema.DataFormat, transportName)
	if err != nil {
		return nil, serializationFailure("failed to get schema", err)
	}

	payload := data

	// Protobuf: prepend the message-index varint BEFORE compression.
	// The message-index is computed from the protobuf message FULL NAME
	// (e.g. "test.TestMessage"), NOT the Glue schema name. The format
	// layer populates schema.AdditionalInfo with the proto fully-qualified
	// message name via SetAdditionalSchemaInfo; that's the canonical
	// source. Callers that bypass the format layer and build a *Schema
	// directly (e.g. benchmarks) must set AdditionalInfo themselves —
	// silently falling back to SchemaName masks the missing wiring with
	// an opaque ErrMessageTypeNotFound at index-lookup time.
	if schema.DataFormat == "PROTOBUF" {
		if schema.AdditionalInfo == "" {
			return nil, NewSerializationError(
				"PROTOBUF schema.AdditionalInfo is empty — set it to the proto fully-qualified message name " +
					"(e.g. \"test.TestMessage\") via SetAdditionalSchemaInfo before encoding")
		}
		payload, err = prefixMessageIndexToBytes(payload, schema.SchemaDefinition, schema.AdditionalInfo)
		if err != nil {
			return nil, serializationFailure("failed to prefix protobuf message index", err)
		}
	}

	payload, compressionByte, err := compress(CompressionType(s.compressionType), payload)
	if err != nil {
		return nil, err
	}

	out, err := EncodeWireFormat(schemaVersionID, compressionByte, payload)
	if err != nil {
		return nil, serializationFailure("encode wire format", err)
	}
	return out, nil
}

// Close waits for the Glue calls already in flight and purges the schema
// cache. A call that started before Close returns its Glue result. A call
// that starts after Close fails with ErrClosed.
func (s *GsrEncoder) Close() error {
	s.closed.close()
	s.schemaCache.Close()
	return nil
}

// encoderCacheKey identifies a schema the way Java's Schema value object
// does: by name, data format and definition. The NUL separators keep the
// fields from running into each other.
func encoderCacheKey(schemaName, dataFormat, schemaDefinition string) string {
	return schemaName + "\x00" + dataFormat + "\x00" + schemaDefinition
}

// encoderCacheKeyPrefix is the part of the key shared by every definition of
// one schema name and data format.
func encoderCacheKeyPrefix(schemaName, dataFormat string) string {
	return schemaName + "\x00" + dataFormat + "\x00"
}

// getSchemaVersionIdByDefinition resolves the schema-version UUID through the
// cache. Only a call that creates a version uses transportName.
func (s *GsrEncoder) getSchemaVersionIdByDefinition(schemaDefinition, schemaName, dataFormat, transportName string) (string, error) {
	cacheKey := encoderCacheKey(schemaName, dataFormat, schemaDefinition)

	// An expired entry is refreshed by lookup only. Auto-registration runs on
	// a miss, never on a refresh.
	cached, err := loadOrFetch(s.schemaCache, &s.versionIDGroup, cacheKey,
		func() (interface{}, error) {
			return s.fetchSchema(schemaDefinition, schemaName, dataFormat, transportName)
		},
		func() (interface{}, error) {
			return s.lookupSchema(schemaDefinition, schemaName, dataFormat)
		})
	if err != nil {
		return "", err
	}
	return cached.(*Schema).SchemaVersionID, nil
}

// lookupSchema asks Glue for the version of a schema by definition. It fails
// when the version exists but is not AVAILABLE, as Java does.
func (s *GsrEncoder) lookupSchema(schemaDefinition, schemaName, dataFormat string) (*Schema, error) {
	resp, err := s.client.GetSchemaByDefinition(context.Background(), &glue.GetSchemaByDefinitionInput{
		SchemaId: &types.SchemaId{
			RegistryName: &s.registryName,
			SchemaName:   &schemaName,
		},
		SchemaDefinition: &schemaDefinition,
	})
	if err != nil {
		return nil, fmt.Errorf("get schema by definition: %w", err)
	}
	if resp == nil || resp.SchemaVersionId == nil || resp.Status != types.SchemaVersionStatusAvailable {
		var status types.SchemaVersionStatus
		if resp != nil {
			status = resp.Status
		}
		return nil, fmt.Errorf("%w: Schema Found but status is %s", ErrGSR, status)
	}
	return &Schema{
		SchemaName:       schemaName,
		SchemaDefinition: schemaDefinition,
		DataFormat:       dataFormat,
		SchemaVersionID:  *resp.SchemaVersionId,
	}, nil
}

// Glue reports a missing schema and a missing schema version with these
// messages. The auto-registration path dispatches on them like Java does.
const (
	schemaVersionNotFoundMsg = "Schema version is not found."
	schemaNotFoundMsg        = "Schema is not found."
)

// fetchSchema resolves a schema on a cache miss, registering it when it is
// missing and auto-registration is enabled. Callers must go through
// loadOrFetch so concurrent misses collapse into one set of Glue calls.
//
// Only EntityNotFoundException with a recognised message triggers a write.
// Every other error from the lookup is returned unchanged, so a denied read
// is never retried as a write.
func (s *GsrEncoder) fetchSchema(schemaDefinition, schemaName, dataFormat, transportName string) (*Schema, error) {
	schema, err := s.lookupSchema(schemaDefinition, schemaName, dataFormat)
	if err == nil {
		return schema, nil
	}

	var notFound *types.EntityNotFoundException
	if !errors.As(err, &notFound) {
		return nil, err
	}
	notFoundMsg := notFound.ErrorMessage()
	versionMissing := strings.Contains(notFoundMsg, schemaVersionNotFoundMsg)
	schemaMissing := strings.Contains(notFoundMsg, schemaNotFoundMsg)
	if !versionMissing && !schemaMissing {
		return nil, err
	}

	if !s.schemaAutoRegistrationEnabled {
		// Java keeps the not-found error as the cause (SchemaByDefinitionFetcher.java:81-82).
		return nil, fmt.Errorf("%w: schema %q not registered: %w", ErrSchemaAutoRegistrationDisabled, schemaName, err)
	}

	var schemaVersionID string
	if versionMissing {
		schemaVersionID, err = s.registerSchemaVersion(schemaDefinition, schemaName, dataFormat, transportName)
	} else {
		schemaVersionID, err = s.createSchema(schemaName, dataFormat, schemaDefinition, transportName)
		// Another producer created the schema first: register a new version
		// instead. The typed error is matched rather than its message.
		var alreadyExists *types.AlreadyExistsException
		if err != nil && errors.As(err, &alreadyExists) {
			schemaVersionID, err = s.registerSchemaVersion(schemaDefinition, schemaName, dataFormat, transportName)
		}
	}
	if err != nil {
		return nil, err
	}

	return &Schema{
		SchemaName:       schemaName,
		SchemaDefinition: schemaDefinition,
		DataFormat:       dataFormat,
		SchemaVersionID:  schemaVersionID,
	}, nil
}

// registerSchemaVersion registers a new version of an existing schema.
// On success it flushes the configured metadata and the transport entry
// through putSchemaVersionMetadataBatch. Metadata write failures are logged
// and not returned.
//
// When Glue answers PENDING (a compatibility check is running), it polls via
// waitForSchemaEvolutionCheck until the version is AVAILABLE. The metadata
// flush runs after the poll succeeds. On poll exhaustion or an unexpected
// status the function returns an error and writes no metadata. The poll has
// no overall deadline, as in Java.
func (s *GsrEncoder) registerSchemaVersion(schemaDefinition, schemaName, dataFormat, transportName string) (string, error) {
	resp, err := s.client.RegisterSchemaVersion(context.Background(), &glue.RegisterSchemaVersionInput{
		SchemaId: &types.SchemaId{
			RegistryName: &s.registryName,
			SchemaName:   &schemaName,
		},
		SchemaDefinition: &schemaDefinition,
	})
	if err != nil {
		return "", fmt.Errorf("failed to register schema version: %w", err)
	}
	// A nil output with a nil error fails like a missing id, as in Java.
	if resp == nil || resp.SchemaVersionId == nil {
		return "", fmt.Errorf("no schema version ID returned")
	}
	schemaVersionID := *resp.SchemaVersionId

	if resp.Status != types.SchemaVersionStatusAvailable {
		if pollErr := s.waitForSchemaEvolutionCheck(context.Background(), schemaVersionID); pollErr != nil {
			return "", pollErr
		}
	}

	_ = s.putSchemaVersionMetadataBatch(context.Background(), schemaVersionID, transportName)

	return schemaVersionID, nil
}

// waitForSchemaEvolutionCheck polls GetSchemaVersion until the version is
// AVAILABLE, sleeping before every poll. Java sleeps once, so Go gives Glue
// more time per check. It returns an ErrGSR error on failure or exhaustion.
func (s *GsrEncoder) waitForSchemaEvolutionCheck(ctx context.Context, schemaVersionId string) error {
	var lastStatus types.SchemaVersionStatus
	for i := 0; i < schemaEvolutionMaxAttempts; i++ {
		// Sleep BEFORE the poll call, as waitForSchemaEvolutionCheckToComplete does.
		// The sleepFn field is injectable for tests; the
		// default is time.Sleep. Tests override the field via in-package
		// _test.go access (package-local, no public setter).
		s.sleepFn(schemaEvolutionMaxWaitInterval)

		pollResp, err := s.client.GetSchemaVersion(ctx, &glue.GetSchemaVersionInput{
			SchemaVersionId: &schemaVersionId,
		})
		if err != nil {
			return fmt.Errorf("%w: schema evolution check failed: schemaVersionId=%s: %w",
				ErrGSR, schemaVersionId, err)
		}
		// Java fails the check on a null response too.
		if pollResp == nil {
			return fmt.Errorf("%w: schema evolution check failed: schemaVersionId=%s: empty response",
				ErrGSR, schemaVersionId)
		}

		lastStatus = pollResp.Status
		switch pollResp.Status {
		case types.SchemaVersionStatusAvailable:
			return nil
		case types.SchemaVersionStatusPending:
			// Continue polling.
		default:
			// FAILURE, DELETING, or any unexpected status: abort.
			return fmt.Errorf("%w: schema evolution check failed: schemaVersionId=%s status=%s",
				ErrGSR, schemaVersionId, pollResp.Status)
		}
	}

	return fmt.Errorf("%w: retries exhausted: schemaVersionId=%s status=%s",
		ErrGSR, schemaVersionId, lastStatus)
}

// createSchema creates the schema and returns the UUID of its first version,
// which is what the wire-format header carries.
func (s *GsrEncoder) createSchema(schemaName, dataFormat, schemaDefinition, transportName string) (string, error) {
	// Convert tags map to AWS SDK format
	var tags map[string]string
	if len(s.tags) > 0 {
		tags = s.tags
	}

	createResp, err := s.client.CreateSchema(context.Background(), &glue.CreateSchemaInput{
		RegistryId: &types.RegistryId{
			RegistryName: &s.registryName,
		},
		SchemaName:       &schemaName,
		DataFormat:       types.DataFormat(dataFormat),
		SchemaDefinition: &schemaDefinition,
		Compatibility:    types.Compatibility(s.compatibility),
		Description:      &s.description,
		Tags:             tags,
	})

	if err != nil {
		return "", fmt.Errorf("failed to create schema: %w", err)
	}

	// A nil output with a nil error fails like a missing id. Java's
	// createSchema fails on the null response in the same way.
	if createResp == nil || createResp.SchemaVersionId == nil {
		return "", fmt.Errorf("CreateSchema returned no SchemaVersionId")
	}

	// Metadata flush (Java parity AWSSchemaRegistryClient.createSchema).
	// Errors are logged inside the helper and intentionally NOT returned —
	// A metadata-write failure is never fatal to Encode.
	_ = s.putSchemaVersionMetadataBatch(context.Background(), *createResp.SchemaVersionId, transportName)

	return *createResp.SchemaVersionId, nil
}
