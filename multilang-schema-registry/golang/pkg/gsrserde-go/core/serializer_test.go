package gsrserde

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

func TestSerializer_Encode_NilData(t *testing.T) {
	cache, _ := NewCache(300000)
	serializer := &GsrEncoder{schemaCache: cache}

	schema := &Schema{SchemaDefinition: "test", DataFormat: "JSON", SchemaName: "test"}
	_, err := serializer.Encode(nil, "test", schema)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "data cannot be nil")
}

func TestSerializer_Encode_NilSchema(t *testing.T) {
	cache, _ := NewCache(300000)
	serializer := &GsrEncoder{schemaCache: cache}

	_, err := serializer.Encode([]byte("test"), "test", nil)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "schema cannot be nil")
}

func TestSerializer_CreateSchema_Success(t *testing.T) {
	mockClient := &MockGlueClient{}
	cache, _ := NewCache(300000)

	serializer := &GsrEncoder{
		client:       mockClient,
		registryName: "test-registry",
		schemaCache:  cache,
		tags:         map[string]string{"env": "test"},
		description:  "test description",
	}

	// Mock schema not found, then successful creation
	mockClient.On("GetSchemaByDefinition", mock.Anything, mock.Anything).Return(
		nil, errors.New("schema not found"))

	latestVersion := int64(1)
	createdSchemaVersionID := otherUUIDString
	mockClient.On("CreateSchema", mock.Anything, mock.Anything).Return(
		&glue.CreateSchemaOutput{
			SchemaVersionId:     &createdSchemaVersionID,
			LatestSchemaVersion: &latestVersion,
		}, nil)

	versionID, err := serializer.createSchema("test-schema", "JSON", "test-definition", "")

	assert.NoError(t, err)
	// createSchema must return the UUID from CreateSchemaOutput.SchemaVersionId
	// (Java AWSSchemaRegistryClient.createSchema returns UUID, not the version
	// number) — the wire-format header carries the UUID.
	assert.Equal(t, createdSchemaVersionID, versionID)
}

func TestSerializer_CreateSchema_Error(t *testing.T) {
	mockClient := &MockGlueClient{}
	cache, _ := NewCache(300000)

	serializer := &GsrEncoder{
		client:       mockClient,
		registryName: "test-registry",
		schemaCache:  cache,
	}

	mockClient.On("CreateSchema", mock.Anything, mock.Anything).Return(
		nil, errors.New("creation failed"))

	_, err := serializer.createSchema("test-schema", "JSON", "test-definition", "")

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "failed to create schema")
}

func TestSerializer_GetSchemaVersionIdByDefinition_Cached(t *testing.T) {
	cache, _ := NewCache(300000)
	serializer := &GsrEncoder{schemaCache: cache}

	// Pre-populate cache with a fully-formed entry (including the
	// SchemaVersionID UUID that the cached path must echo back).
	cachedVersionID := testUUIDString
	schema := &Schema{
		SchemaName:       "test-schema",
		SchemaDefinition: "test",
		DataFormat:       "JSON",
		SchemaVersionID:  cachedVersionID,
	}
	cache.Set(encoderCacheKey("test-schema", "JSON", "test"), schema)

	schemaID, err := serializer.getSchemaVersionIdByDefinition("test", "test-schema", "JSON", "")

	assert.NoError(t, err)
	assert.Equal(t, cachedVersionID, schemaID)
}
