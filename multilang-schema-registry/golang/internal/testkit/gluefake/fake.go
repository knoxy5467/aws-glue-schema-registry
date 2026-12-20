// Package gluefake holds in-memory stand-ins for the Glue client of the
// schema registry library. Tests of the library and of the integration
// module share them. The package sits under golang/internal, so code outside
// this repository cannot import it.
//
// Fake keeps schema state across calls. It serves the lookups, registrations,
// metadata and tags that the encoder and decoder use. Scripted answers each
// method with a function that the test supplies and fails any other call.
//
// The package imports only the AWS SDK and uuid, never the library, so the
// in-package tests of core can use it without an import cycle.
package gluefake

import (
	"context"
	"fmt"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/google/uuid"
)

// Glue answers a missing schema and a missing version of an existing schema
// with these messages, and the encoder dispatches on them.
const (
	SchemaNotFound        = "Schema is not found."
	SchemaVersionNotFound = "Schema version is not found."
)

// Call is one entry of the request log: the method name and the input the
// caller passed. Input is the caller's pointer, for example a
// *glue.CreateSchemaInput.
type Call struct {
	Method string
	Input  any
}

// Fake is an in-memory Glue client. Its methods are safe for concurrent use.
// Set the Force fields before the first call; they are read under the lock.
type Fake struct {
	mu sync.Mutex

	// definitions maps registry, schema name and definition to a version id,
	// the GetSchemaByDefinition lookup key.
	definitions map[string]string

	// versions maps a version id to its stored schema.
	versions map[string]*storedSchema

	// metadata maps a version id to its metadata pairs in insertion order.
	metadata map[string][]types.MetadataKeyValuePair

	// tags maps a schema ARN to the tags given to CreateSchema.
	tags map[string]map[string]string

	calls []Call

	// CallCounts counts calls by Glue method name. Read it through Count or
	// Snapshot while calls may still run; a direct read races with them.
	CallCounts map[string]int

	// ForceCreateError makes CreateSchema return this error.
	ForceCreateError error

	// ForceGetSchemaError makes GetSchemaByDefinition return this error.
	ForceGetSchemaError error

	// ForceGetVersionError makes GetSchemaVersion return this error. It wins
	// over ForcePendingCount and does not use up the pending count.
	ForceGetVersionError error

	// ForceRegisterError makes RegisterSchemaVersion return this error and
	// store nothing.
	ForceRegisterError error

	// ForceRegisterPending makes RegisterSchemaVersion answer PENDING instead
	// of AVAILABLE, so the encoder polls GetSchemaVersion.
	ForceRegisterPending bool

	// ForcePendingCount is the number of GetSchemaVersion calls that answer
	// PENDING before the fake answers AVAILABLE again. Each call lowers it.
	ForcePendingCount int
}

type storedSchema struct {
	registryName     string
	schemaName       string
	schemaDefinition string
	dataFormat       types.DataFormat
}

// New returns an empty Fake.
func New() *Fake {
	return &Fake{
		definitions: make(map[string]string),
		versions:    make(map[string]*storedSchema),
		metadata:    make(map[string][]types.MetadataKeyValuePair),
		tags:        make(map[string]map[string]string),
		CallCounts:  make(map[string]int),
	}
}

// SchemaARN is the ARN that GetSchemaVersion reports and GetTags reads.
func SchemaARN(registry, name string) string {
	return fmt.Sprintf("arn:aws:glue:us-east-1:000000000000:schema/%s/%s", registry, name)
}

func (f *Fake) record(method string, in any) {
	f.CallCounts[method]++
	f.calls = append(f.calls, Call{Method: method, Input: in})
}

// Count returns the number of calls of a Glue method.
func (f *Fake) Count(name string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.CallCounts[name]
}

// Snapshot returns a copy of CallCounts.
func (f *Fake) Snapshot() map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]int, len(f.CallCounts))
	for k, v := range f.CallCounts {
		out[k] = v
	}
	return out
}

// Calls returns a copy of the request log in call order.
func (f *Fake) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Call(nil), f.calls...)
}

// Seed stores a schema version under a fixed version id, as if CreateSchema
// had stored it. Tests use it when they need a known id.
func (f *Fake) Seed(registry, name, definition string, format types.DataFormat, versionID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.definitions[definitionKey(registry, name, definition)] = versionID
	f.versions[versionID] = &storedSchema{
		registryName:     registry,
		schemaName:       name,
		schemaDefinition: definition,
		dataFormat:       format,
	}
}

// VersionIDFor returns the version id stored for a registry, schema name and
// definition.
func (f *Fake) VersionIDFor(registry, name, definition string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id, ok := f.definitions[definitionKey(registry, name, definition)]
	return id, ok
}

// notFoundMessage names what is missing for a lookup by definition: the
// schema itself, or only this definition of a schema that exists.
func (f *Fake) notFoundMessage(registry, name string) string {
	for _, stored := range f.versions {
		if stored.registryName == registry && stored.schemaName == name {
			return SchemaVersionNotFound
		}
	}
	return SchemaNotFound
}

// definitionKey keeps an empty registry name distinct from
// "default-registry".
func definitionKey(registry, name, def string) string {
	return fmt.Sprintf("%s/%s/%s", registry, name, def)
}

func schemaID(id *types.SchemaId) (registry, name string) {
	if id == nil {
		return "", ""
	}
	return aws.ToString(id.RegistryName), aws.ToString(id.SchemaName)
}

func notFound(msg string) error {
	return &types.EntityNotFoundException{Message: aws.String(msg)}
}

// GetSchemaByDefinition implements the Glue client method.
func (f *Fake) GetSchemaByDefinition(_ context.Context, in *glue.GetSchemaByDefinitionInput, _ ...func(*glue.Options)) (*glue.GetSchemaByDefinitionOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("GetSchemaByDefinition", in)

	if f.ForceGetSchemaError != nil {
		return nil, f.ForceGetSchemaError
	}
	registry, name := schemaID(in.SchemaId)
	versionID, ok := f.definitions[definitionKey(registry, name, aws.ToString(in.SchemaDefinition))]
	if !ok {
		return nil, notFound(f.notFoundMessage(registry, name))
	}
	return &glue.GetSchemaByDefinitionOutput{
		SchemaVersionId: aws.String(versionID),
		Status:          types.SchemaVersionStatusAvailable,
	}, nil
}

// GetSchemaVersion implements the Glue client method.
func (f *Fake) GetSchemaVersion(_ context.Context, in *glue.GetSchemaVersionInput, _ ...func(*glue.Options)) (*glue.GetSchemaVersionOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("GetSchemaVersion", in)

	if f.ForceGetVersionError != nil {
		return nil, f.ForceGetVersionError
	}
	id := aws.ToString(in.SchemaVersionId)
	if f.ForcePendingCount > 0 {
		f.ForcePendingCount--
		return &glue.GetSchemaVersionOutput{
			SchemaVersionId: aws.String(id),
			Status:          types.SchemaVersionStatusPending,
		}, nil
	}
	stored, ok := f.versions[id]
	if !ok {
		return nil, notFound(SchemaVersionNotFound)
	}
	return &glue.GetSchemaVersionOutput{
		SchemaVersionId:  aws.String(id),
		SchemaDefinition: aws.String(stored.schemaDefinition),
		DataFormat:       stored.dataFormat,
		SchemaArn:        aws.String(SchemaARN(stored.registryName, stored.schemaName)),
		Status:           types.SchemaVersionStatusAvailable,
	}, nil
}

// CreateSchema implements the Glue client method. It stores the first
// version and the tags of the schema.
func (f *Fake) CreateSchema(_ context.Context, in *glue.CreateSchemaInput, _ ...func(*glue.Options)) (*glue.CreateSchemaOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("CreateSchema", in)

	if f.ForceCreateError != nil {
		return nil, f.ForceCreateError
	}
	registry := ""
	if in.RegistryId != nil {
		registry = aws.ToString(in.RegistryId.RegistryName)
	}
	name := aws.ToString(in.SchemaName)
	versionID := uuid.NewString()
	f.definitions[definitionKey(registry, name, aws.ToString(in.SchemaDefinition))] = versionID
	f.versions[versionID] = &storedSchema{
		registryName:     registry,
		schemaName:       name,
		schemaDefinition: aws.ToString(in.SchemaDefinition),
		dataFormat:       in.DataFormat,
	}
	if len(in.Tags) > 0 {
		tags := make(map[string]string, len(in.Tags))
		for k, v := range in.Tags {
			tags[k] = v
		}
		f.tags[SchemaARN(registry, name)] = tags
	}
	v := int64(1)
	return &glue.CreateSchemaOutput{
		SchemaVersionId:     aws.String(versionID),
		LatestSchemaVersion: &v,
	}, nil
}

// RegisterSchemaVersion implements the Glue client method.
//
// Real Glue takes the data format from the parent schema; the input does not
// carry it. The fake copies the format of an earlier version under the same
// registry and schema name. Without it the decoder would get an empty format
// on the AlreadyExists path and would skip the protobuf message-index strip.
func (f *Fake) RegisterSchemaVersion(_ context.Context, in *glue.RegisterSchemaVersionInput, _ ...func(*glue.Options)) (*glue.RegisterSchemaVersionOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("RegisterSchemaVersion", in)

	if f.ForceRegisterError != nil {
		return nil, f.ForceRegisterError
	}
	registry, name := schemaID(in.SchemaId)
	def := aws.ToString(in.SchemaDefinition)
	versionID := uuid.NewString()
	f.definitions[definitionKey(registry, name, def)] = versionID

	// With no earlier version the format stays empty. Real Glue rejects a
	// registration against an unknown schema name.
	var inheritedFormat types.DataFormat
	for _, prior := range f.versions {
		if prior.registryName == registry && prior.schemaName == name && prior.dataFormat != "" {
			inheritedFormat = prior.dataFormat
			break
		}
	}
	f.versions[versionID] = &storedSchema{
		registryName:     registry,
		schemaName:       name,
		schemaDefinition: def,
		dataFormat:       inheritedFormat,
	}

	v := int64(2)
	status := types.SchemaVersionStatusAvailable
	if f.ForceRegisterPending {
		status = types.SchemaVersionStatusPending
	}
	return &glue.RegisterSchemaVersionOutput{
		SchemaVersionId: aws.String(versionID),
		VersionNumber:   &v,
		Status:          status,
	}, nil
}

// PutSchemaVersionMetadata implements the Glue client method. It stores the
// pair under the version id. A pair that is already stored is kept once.
func (f *Fake) PutSchemaVersionMetadata(_ context.Context, in *glue.PutSchemaVersionMetadataInput, _ ...func(*glue.Options)) (*glue.PutSchemaVersionMetadataOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("PutSchemaVersionMetadata", in)

	id := aws.ToString(in.SchemaVersionId)
	if _, ok := f.versions[id]; !ok || in.MetadataKeyValue == nil {
		return nil, notFound(SchemaVersionNotFound)
	}
	pair := types.MetadataKeyValuePair{
		MetadataKey:   aws.String(aws.ToString(in.MetadataKeyValue.MetadataKey)),
		MetadataValue: aws.String(aws.ToString(in.MetadataKeyValue.MetadataValue)),
	}
	stored := f.metadata[id]
	for _, p := range stored {
		if *p.MetadataKey == *pair.MetadataKey && *p.MetadataValue == *pair.MetadataValue {
			return f.putOutput(id, pair), nil
		}
	}
	f.metadata[id] = append(stored, pair)
	return f.putOutput(id, pair), nil
}

func (f *Fake) putOutput(id string, pair types.MetadataKeyValuePair) *glue.PutSchemaVersionMetadataOutput {
	return &glue.PutSchemaVersionMetadataOutput{
		SchemaVersionId: aws.String(id),
		MetadataKey:     pair.MetadataKey,
		MetadataValue:   pair.MetadataValue,
	}
}

// QuerySchemaVersionMetadata implements the Glue client method. With an empty
// MetadataList it returns every stored key. Otherwise it returns the keys
// that the list names, and only the given value when the list holds one.
// The first value of a key is MetadataValue; later values follow in
// OtherMetadataValueList.
func (f *Fake) QuerySchemaVersionMetadata(_ context.Context, in *glue.QuerySchemaVersionMetadataInput, _ ...func(*glue.Options)) (*glue.QuerySchemaVersionMetadataOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("QuerySchemaVersionMetadata", in)

	id := aws.ToString(in.SchemaVersionId)
	if _, ok := f.versions[id]; !ok {
		return nil, notFound(SchemaVersionNotFound)
	}
	match := func(p types.MetadataKeyValuePair) bool {
		if len(in.MetadataList) == 0 {
			return true
		}
		for _, filter := range in.MetadataList {
			if aws.ToString(filter.MetadataKey) != *p.MetadataKey {
				continue
			}
			if filter.MetadataValue == nil || *filter.MetadataValue == *p.MetadataValue {
				return true
			}
		}
		return false
	}
	out := map[string]types.MetadataInfo{}
	for _, p := range f.metadata[id] {
		if !match(p) {
			continue
		}
		info, ok := out[*p.MetadataKey]
		if !ok {
			out[*p.MetadataKey] = types.MetadataInfo{MetadataValue: aws.String(*p.MetadataValue)}
			continue
		}
		info.OtherMetadataValueList = append(info.OtherMetadataValueList,
			types.OtherMetadataValueListItem{MetadataValue: aws.String(*p.MetadataValue)})
		out[*p.MetadataKey] = info
	}
	return &glue.QuerySchemaVersionMetadataOutput{
		SchemaVersionId: aws.String(id),
		MetadataInfoMap: out,
	}, nil
}

// GetTags implements the Glue client method. It returns a copy of the tags
// that CreateSchema stored under the ARN, or no tags.
func (f *Fake) GetTags(_ context.Context, in *glue.GetTagsInput, _ ...func(*glue.Options)) (*glue.GetTagsOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("GetTags", in)

	stored := f.tags[aws.ToString(in.ResourceArn)]
	if stored == nil {
		return &glue.GetTagsOutput{}, nil
	}
	tags := make(map[string]string, len(stored))
	for k, v := range stored {
		tags[k] = v
	}
	return &glue.GetTagsOutput{Tags: tags}, nil
}
