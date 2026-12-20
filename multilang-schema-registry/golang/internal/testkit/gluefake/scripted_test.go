package gluefake

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

// glueAPI is the seven methods that the fakes script.
type glueAPI interface {
	GetSchemaByDefinition(context.Context, *glue.GetSchemaByDefinitionInput, ...func(*glue.Options)) (*glue.GetSchemaByDefinitionOutput, error)
	GetSchemaVersion(context.Context, *glue.GetSchemaVersionInput, ...func(*glue.Options)) (*glue.GetSchemaVersionOutput, error)
	CreateSchema(context.Context, *glue.CreateSchemaInput, ...func(*glue.Options)) (*glue.CreateSchemaOutput, error)
	RegisterSchemaVersion(context.Context, *glue.RegisterSchemaVersionInput, ...func(*glue.Options)) (*glue.RegisterSchemaVersionOutput, error)
	PutSchemaVersionMetadata(context.Context, *glue.PutSchemaVersionMetadataInput, ...func(*glue.Options)) (*glue.PutSchemaVersionMetadataOutput, error)
	QuerySchemaVersionMetadata(context.Context, *glue.QuerySchemaVersionMetadataInput, ...func(*glue.Options)) (*glue.QuerySchemaVersionMetadataOutput, error)
	GetTags(context.Context, *glue.GetTagsInput, ...func(*glue.Options)) (*glue.GetTagsOutput, error)
}

// scriptedMethods has one row per method. call invokes the method with an
// empty input, and script installs a function that returns err.
var scriptedMethods = []struct {
	name   string
	call   func(g glueAPI) error
	script func(s *Scripted, err error)
}{
	{"GetSchemaByDefinition",
		func(g glueAPI) error {
			_, err := g.GetSchemaByDefinition(context.Background(), &glue.GetSchemaByDefinitionInput{})
			return err
		},
		func(s *Scripted, err error) {
			s.OnGetSchemaByDefinition = func(*glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error) { return nil, err }
		}},
	{"GetSchemaVersion",
		func(g glueAPI) error {
			_, err := g.GetSchemaVersion(context.Background(), &glue.GetSchemaVersionInput{})
			return err
		},
		func(s *Scripted, err error) {
			s.OnGetSchemaVersion = func(*glue.GetSchemaVersionInput) (*glue.GetSchemaVersionOutput, error) { return nil, err }
		}},
	{"CreateSchema",
		func(g glueAPI) error {
			_, err := g.CreateSchema(context.Background(), &glue.CreateSchemaInput{})
			return err
		},
		func(s *Scripted, err error) {
			s.OnCreateSchema = func(*glue.CreateSchemaInput) (*glue.CreateSchemaOutput, error) { return nil, err }
		}},
	{"RegisterSchemaVersion",
		func(g glueAPI) error {
			_, err := g.RegisterSchemaVersion(context.Background(), &glue.RegisterSchemaVersionInput{})
			return err
		},
		func(s *Scripted, err error) {
			s.OnRegisterSchemaVersion = func(*glue.RegisterSchemaVersionInput) (*glue.RegisterSchemaVersionOutput, error) { return nil, err }
		}},
	{"PutSchemaVersionMetadata",
		func(g glueAPI) error {
			_, err := g.PutSchemaVersionMetadata(context.Background(), &glue.PutSchemaVersionMetadataInput{})
			return err
		},
		func(s *Scripted, err error) {
			s.OnPutSchemaVersionMetadata = func(*glue.PutSchemaVersionMetadataInput) (*glue.PutSchemaVersionMetadataOutput, error) {
				return nil, err
			}
		}},
	{"QuerySchemaVersionMetadata",
		func(g glueAPI) error {
			_, err := g.QuerySchemaVersionMetadata(context.Background(), &glue.QuerySchemaVersionMetadataInput{})
			return err
		},
		func(s *Scripted, err error) {
			s.OnQuerySchemaVersionMetadata = func(*glue.QuerySchemaVersionMetadataInput) (*glue.QuerySchemaVersionMetadataOutput, error) {
				return nil, err
			}
		}},
	{"GetTags",
		func(g glueAPI) error {
			_, err := g.GetTags(context.Background(), &glue.GetTagsInput{})
			return err
		},
		func(s *Scripted, err error) {
			s.OnGetTags = func(*glue.GetTagsInput) (*glue.GetTagsOutput, error) { return nil, err }
		}},
}

func TestScripted_FailsEveryUnscriptedCall(t *testing.T) {
	for _, m := range scriptedMethods {
		t.Run("method="+m.name, func(t *testing.T) {
			s := &Scripted{}
			err := m.call(s)
			require.ErrorIs(t, err, ErrUnexpectedCall)
			require.ErrorContains(t, err, m.name)
			require.Equal(t, 1, s.Count(m.name))
		})
	}
}

func TestScripted_CallsTheScriptedFunction(t *testing.T) {
	for _, m := range scriptedMethods {
		t.Run("method="+m.name, func(t *testing.T) {
			want := errors.New(m.name + " scripted")
			s := &Scripted{}
			m.script(s, want)
			require.Same(t, want, m.call(s))
			require.Equal(t, 1, s.Count(m.name))
		})
	}
}

func TestScripted_Answers(t *testing.T) {
	byDef, err := ServesVersion("11111111-2222-3333-4444-555555555555")(&glue.GetSchemaByDefinitionInput{})
	require.NoError(t, err)
	require.Equal(t, "11111111-2222-3333-4444-555555555555", aws.ToString(byDef.SchemaVersionId))
	require.Equal(t, types.SchemaVersionStatusAvailable, byDef.Status)

	ver, err := ServesSchema(types.DataFormatAvro, `"string"`)(&glue.GetSchemaVersionInput{SchemaVersionId: aws.String("v")})
	require.NoError(t, err)
	require.Equal(t, `"string"`, aws.ToString(ver.SchemaDefinition))
	require.Equal(t, types.DataFormatAvro, ver.DataFormat)
	require.Equal(t, "v", aws.ToString(ver.SchemaVersionId))

	put, err := AcceptsMetadata(&glue.PutSchemaVersionMetadataInput{SchemaVersionId: aws.String("v")})
	require.NoError(t, err)
	require.Equal(t, "v", aws.ToString(put.SchemaVersionId))
}

func TestErrorBuilders(t *testing.T) {
	var api smithy.APIError
	require.ErrorAs(t, Throttled(), &api)
	require.Equal(t, "ThrottlingException", api.ErrorCode())
	require.ErrorAs(t, AccessDenied(), new(*types.AccessDeniedException))
	var nf *types.EntityNotFoundException
	require.ErrorAs(t, EntityNotFound(SchemaVersionNotFound), &nf)
	require.Equal(t, "Schema version is not found.", aws.ToString(nf.Message))
	require.ErrorAs(t, AlreadyExists(), new(*types.AlreadyExistsException))
}
