package gluefake

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/aws/smithy-go"
)

// ErrUnexpectedCall matches the error that Scripted returns for a method
// that has no function.
var ErrUnexpectedCall = errors.New("gluefake: unexpected call")

// Scripted is a Glue client whose methods call the matching On function.
// A method without a function returns an error that matches
// ErrUnexpectedCall and names the method, so a test notices a request it did
// not expect. Scripted is safe for concurrent use when its functions are.
type Scripted struct {
	OnGetSchemaByDefinition      func(*glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error)
	OnGetSchemaVersion           func(*glue.GetSchemaVersionInput) (*glue.GetSchemaVersionOutput, error)
	OnCreateSchema               func(*glue.CreateSchemaInput) (*glue.CreateSchemaOutput, error)
	OnRegisterSchemaVersion      func(*glue.RegisterSchemaVersionInput) (*glue.RegisterSchemaVersionOutput, error)
	OnPutSchemaVersionMetadata   func(*glue.PutSchemaVersionMetadataInput) (*glue.PutSchemaVersionMetadataOutput, error)
	OnQuerySchemaVersionMetadata func(*glue.QuerySchemaVersionMetadataInput) (*glue.QuerySchemaVersionMetadataOutput, error)
	OnGetTags                    func(*glue.GetTagsInput) (*glue.GetTagsOutput, error)

	mu     sync.Mutex
	counts map[string]int
}

func (s *Scripted) count(method string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.counts == nil {
		s.counts = map[string]int{}
	}
	s.counts[method]++
}

// Count returns the number of calls of a method, answered or not.
func (s *Scripted) Count(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counts[method]
}

func unexpected(method string) error {
	return fmt.Errorf("%w: %s", ErrUnexpectedCall, method)
}

func call[I, O any](s *Scripted, method string, fn func(I) (O, error), in I) (O, error) {
	s.count(method)
	if fn == nil {
		var zero O
		return zero, unexpected(method)
	}
	return fn(in)
}

// GetSchemaByDefinition implements the Glue client method.
func (s *Scripted) GetSchemaByDefinition(_ context.Context, in *glue.GetSchemaByDefinitionInput, _ ...func(*glue.Options)) (*glue.GetSchemaByDefinitionOutput, error) {
	return call(s, "GetSchemaByDefinition", s.OnGetSchemaByDefinition, in)
}

// GetSchemaVersion implements the Glue client method.
func (s *Scripted) GetSchemaVersion(_ context.Context, in *glue.GetSchemaVersionInput, _ ...func(*glue.Options)) (*glue.GetSchemaVersionOutput, error) {
	return call(s, "GetSchemaVersion", s.OnGetSchemaVersion, in)
}

// CreateSchema implements the Glue client method.
func (s *Scripted) CreateSchema(_ context.Context, in *glue.CreateSchemaInput, _ ...func(*glue.Options)) (*glue.CreateSchemaOutput, error) {
	return call(s, "CreateSchema", s.OnCreateSchema, in)
}

// RegisterSchemaVersion implements the Glue client method.
func (s *Scripted) RegisterSchemaVersion(_ context.Context, in *glue.RegisterSchemaVersionInput, _ ...func(*glue.Options)) (*glue.RegisterSchemaVersionOutput, error) {
	return call(s, "RegisterSchemaVersion", s.OnRegisterSchemaVersion, in)
}

// PutSchemaVersionMetadata implements the Glue client method.
func (s *Scripted) PutSchemaVersionMetadata(_ context.Context, in *glue.PutSchemaVersionMetadataInput, _ ...func(*glue.Options)) (*glue.PutSchemaVersionMetadataOutput, error) {
	return call(s, "PutSchemaVersionMetadata", s.OnPutSchemaVersionMetadata, in)
}

// QuerySchemaVersionMetadata implements the Glue client method.
func (s *Scripted) QuerySchemaVersionMetadata(_ context.Context, in *glue.QuerySchemaVersionMetadataInput, _ ...func(*glue.Options)) (*glue.QuerySchemaVersionMetadataOutput, error) {
	return call(s, "QuerySchemaVersionMetadata", s.OnQuerySchemaVersionMetadata, in)
}

// GetTags implements the Glue client method.
func (s *Scripted) GetTags(_ context.Context, in *glue.GetTagsInput, _ ...func(*glue.Options)) (*glue.GetTagsOutput, error) {
	return call(s, "GetTags", s.OnGetTags, in)
}

// ServesVersion answers GetSchemaByDefinition with an AVAILABLE version id.
func ServesVersion(versionID string) func(*glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error) {
	return func(*glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error) {
		return &glue.GetSchemaByDefinitionOutput{
			SchemaVersionId: aws.String(versionID),
			Status:          types.SchemaVersionStatusAvailable,
		}, nil
	}
}

// ServesSchema answers GetSchemaVersion with the given format and definition.
func ServesSchema(format types.DataFormat, definition string) func(*glue.GetSchemaVersionInput) (*glue.GetSchemaVersionOutput, error) {
	return func(in *glue.GetSchemaVersionInput) (*glue.GetSchemaVersionOutput, error) {
		return &glue.GetSchemaVersionOutput{
			SchemaVersionId:  in.SchemaVersionId,
			SchemaDefinition: aws.String(definition),
			DataFormat:       format,
			SchemaArn:        aws.String(SchemaARN("registry", "contract")),
			Status:           types.SchemaVersionStatusAvailable,
		}, nil
	}
}

// AcceptsMetadata answers PutSchemaVersionMetadata with success.
func AcceptsMetadata(in *glue.PutSchemaVersionMetadataInput) (*glue.PutSchemaVersionMetadataOutput, error) {
	return &glue.PutSchemaVersionMetadataOutput{SchemaVersionId: in.SchemaVersionId}, nil
}

// Throttled builds the error the Glue SDK returns when the service limits a
// caller. The SDK has no modelled type for it.
func Throttled() error {
	return &smithy.GenericAPIError{Code: "ThrottlingException", Message: "Rate exceeded", Fault: smithy.FaultClient}
}

// AccessDenied builds the typed error Glue returns when IAM denies a call.
func AccessDenied() error {
	return &types.AccessDeniedException{Message: aws.String("not authorized to perform: glue:GetSchemaByDefinition")}
}

// EntityNotFound builds the typed not-found error with the given message,
// usually SchemaNotFound or SchemaVersionNotFound.
func EntityNotFound(msg string) error {
	return notFound(msg)
}

// AlreadyExists builds the typed error Glue returns from CreateSchema for a
// schema that exists.
func AlreadyExists() error {
	return &types.AlreadyExistsException{Message: aws.String("Schema already exists.")}
}
