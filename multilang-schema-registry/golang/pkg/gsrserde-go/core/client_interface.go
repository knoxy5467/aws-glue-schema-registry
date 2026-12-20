package gsrserde

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/glue"
)

// GlueClient is the narrow seam between core/ and the AWS Glue v2 SDK.
// It holds only the calls that Java 3.0.1 AWSSchemaRegistryClient makes.
// Those are getSchemaVersionIdByDefinition, getSchemaVersionResponse,
// createSchema, registerSchemaVersion, putSchemaVersionMetadata,
// querySchemaVersionMetadata and querySchemaTags.
// CreateRegistry and TagResource are absent. Tags travel on CreateSchema.
type GlueClient interface {
	GetSchemaByDefinition(ctx context.Context, params *glue.GetSchemaByDefinitionInput, optFns ...func(*glue.Options)) (*glue.GetSchemaByDefinitionOutput, error)
	GetSchemaVersion(ctx context.Context, params *glue.GetSchemaVersionInput, optFns ...func(*glue.Options)) (*glue.GetSchemaVersionOutput, error)
	CreateSchema(ctx context.Context, params *glue.CreateSchemaInput, optFns ...func(*glue.Options)) (*glue.CreateSchemaOutput, error)
	RegisterSchemaVersion(ctx context.Context, params *glue.RegisterSchemaVersionInput, optFns ...func(*glue.Options)) (*glue.RegisterSchemaVersionOutput, error)
	PutSchemaVersionMetadata(ctx context.Context, params *glue.PutSchemaVersionMetadataInput, optFns ...func(*glue.Options)) (*glue.PutSchemaVersionMetadataOutput, error)
	QuerySchemaVersionMetadata(ctx context.Context, params *glue.QuerySchemaVersionMetadataInput, optFns ...func(*glue.Options)) (*glue.QuerySchemaVersionMetadataOutput, error)
	GetTags(ctx context.Context, params *glue.GetTagsInput, optFns ...func(*glue.Options)) (*glue.GetTagsOutput, error)
}
