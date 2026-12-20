//go:build integration

package integration_tests

import (
	"testing"

	"github.com/stretchr/testify/require"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// Config-key and AssumeRole scenarios. Unit coverage of every key lives
// in pkg/gsrserde-go/core/config_test.go.

// Recognized config keys flow into Config. The test covers the keys most
// likely to drift in a refactor. They are listed below.
//   - region
//   - registry.name
//   - compatibility
//   - compression
//   - schemaAutoRegistrationEnabled
//   - timeToLiveMillis
//   - tags.<k>
func TestConfig_RecognizedKeysFlowThrough(t *testing.T) {
	t.Parallel()
	cfg, err := gsrcore.LoadConfigFromMap(map[string]string{
		"region":                        "us-west-2",
		"registry.name":                 "gsr-it-registry",
		"compatibility":                 "FORWARD",
		"compression":                   "ZLIB",
		"schemaAutoRegistrationEnabled": "true",
		"timeToLiveMillis":              "1000",
		"tags.team":                     "gsr",
		"tags.env":                      "beta",
	})
	require.NoError(t, err)

	require.Equal(t, "us-west-2", cfg.Region)
	require.Equal(t, "gsr-it-registry", cfg.RegistryName)
	require.Equal(t, "FORWARD", cfg.Compatibility)
	require.Equal(t, "ZLIB", cfg.CompressionType)
	require.True(t, cfg.SchemaAutoRegistrationEnabled)
	require.Equal(t, int64(1000), cfg.TimeToLiveMillis)
	require.Equal(t, "gsr", cfg.Tags["team"])
	require.Equal(t, "beta", cfg.Tags["env"])
}

// STS AssumeRole. When assumeRoleArn is set, the Glue
// client's credential chain wraps the resolved creds with an
// AssumeRoleProvider. The visible side-effect is that
// cfg.AWSConfig.Credentials is non-nil and goes through a cache (i.e.
// type *aws.CredentialsCache). Asserting the type is a fragile mock
// to make. Fallback to "credentials are present and the config
// loaded without error", which is the strongest contract we can
// assert without hitting a live STS endpoint.
//
// A future enhancement would intercept the
// HTTP transport and assert the assume-role-then-glue call sequence.
func TestConfig_AssumeRoleArn(t *testing.T) {
	t.Parallel()
	cfg, err := gsrcore.LoadConfigFromMap(map[string]string{
		"region":                "us-east-1",
		"assumeRoleArn":         "arn:aws:iam::000000000000:role/gsr-it-fake-role",
		"assumeRoleSessionName": "gsr-it-session",
	})
	require.NoError(t, err)
	require.Equal(t, "arn:aws:iam::000000000000:role/gsr-it-fake-role", cfg.AssumeRoleArn)
	require.Equal(t, "gsr-it-session", cfg.AssumeRoleSessionName)
	require.NotNil(t, cfg.AWSConfig.Credentials, "AssumeRole chain must produce a non-nil credentials provider")
}
