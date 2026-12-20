package realglue

import (
	"context"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/require"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// TestRealSatisfiesGlueClient checks at compile time that Real is a GlueClient.
func TestRealSatisfiesGlueClient(t *testing.T) {
	var _ gsrcore.GlueClient = (*Real)(nil)
}

// staticCredentialsProvider returns a fixed set of credentials —
// avoids reaching the host's credential chain in unit tests.
type staticCredentialsProvider struct{}

func (staticCredentialsProvider) Retrieve(ctx context.Context) (aws.Credentials, error) {
	return aws.Credentials{
		AccessKeyID:     "AKIAUNITTEST",
		SecretAccessKey: "unit/test/secret",
		Source:          "realglue-unit-test",
	}, nil
}

// TestNew_WithInjectedConfigDoesNotTouchCredentialChain pins the
// WithAWSConfig short-circuit. If New ever starts calling
// config.LoadDefaultConfig despite an injected config, dev-host
// runs of `go test ./pkg/realglue/...` would start failing whenever
// the host has no creds. This test would catch that.
func TestNew_WithInjectedConfigDoesNotTouchCredentialChain(t *testing.T) {
	cfg := aws.Config{
		Region:      "eu-west-1",
		Credentials: staticCredentialsProvider{},
	}
	r, err := New(context.Background(), WithAWSConfig(cfg))
	require.NoError(t, err)
	require.NotNil(t, r)
	require.Equal(t, "eu-west-1", r.Region, "Region should flow through from the injected aws.Config")
	require.NotNil(t, r.Client, "*Real.Client must be non-nil for the embedded SDK methods to dispatch")
}

// TestNew_RegionPrecedence runs every combination of the three sources of the
// region. The first non-empty one wins: the WithRegion option, the region of
// the injected config, then AWS_REGION. us-east-2 applies when all three are
// empty. The region of the client must match too.
func TestNew_RegionPrecedence(t *testing.T) {
	tests := []struct{ option, config, env, want string }{
		{"ap-southeast-2", "eu-west-1", "us-west-1", "ap-southeast-2"},
		{"ap-southeast-2", "eu-west-1", "", "ap-southeast-2"},
		{"ap-southeast-2", "", "us-west-1", "ap-southeast-2"},
		{"ap-southeast-2", "", "", "ap-southeast-2"},
		{"", "eu-west-1", "us-west-1", "eu-west-1"},
		{"", "eu-west-1", "", "eu-west-1"},
		{"", "", "us-west-1", "us-west-1"},
		{"", "", "", "us-east-2"},
	}
	for _, tc := range tests {
		t.Run(fmt.Sprintf("option=%s/config=%s/env=%s", set(tc.option), set(tc.config), set(tc.env)), func(t *testing.T) {
			t.Setenv("AWS_REGION", tc.env)
			opts := []Option{WithAWSConfig(aws.Config{Region: tc.config, Credentials: staticCredentialsProvider{}})}
			if tc.option != "" {
				opts = append(opts, WithRegion(tc.option))
			}
			r, err := New(context.Background(), opts...)
			require.NoError(t, err)
			require.Equal(t, tc.want, r.Region)
			require.Equal(t, tc.want, r.Client.Options().Region, "the client must talk to the same region")
		})
	}
}

func set(v string) string {
	if v == "" {
		return "unset"
	}
	return "set"
}

// TestNew_EndpointPrecedence crosses the WithEndpoint option with the base
// endpoint of the injected config. The option wins when both are set.
func TestNew_EndpointPrecedence(t *testing.T) {
	tests := []struct{ option, config, want string }{
		{"https://option.example.test", "https://config.example.test", "https://option.example.test"},
		{"https://option.example.test", "", "https://option.example.test"},
		{"", "https://config.example.test", "https://config.example.test"},
		{"", "", ""},
	}
	for _, tc := range tests {
		t.Run(fmt.Sprintf("option=%s/config=%s", set(tc.option), set(tc.config)), func(t *testing.T) {
			cfg := aws.Config{Region: "us-east-2", Credentials: staticCredentialsProvider{}}
			if tc.config != "" {
				cfg.BaseEndpoint = aws.String(tc.config)
			}
			opts := []Option{WithAWSConfig(cfg)}
			if tc.option != "" {
				opts = append(opts, WithEndpoint(tc.option))
			}
			r, err := New(context.Background(), opts...)
			require.NoError(t, err)
			require.Equal(t, tc.want, aws.ToString(r.Client.Options().BaseEndpoint))
		})
	}
}

// TestNew_WithProfileAndAWSConfig_Errors crosses the order of the two options
// with a profile name. A profile that is set conflicts with an injected
// config in both orders, because the injected config carries its own
// credentials. An empty profile is no profile, so New succeeds.
func TestNew_WithProfileAndAWSConfig_Errors(t *testing.T) {
	cfg := aws.Config{Region: "us-east-2", Credentials: staticCredentialsProvider{}}
	for _, order := range []string{"profile-first", "config-first"} {
		for _, profile := range []string{"some-beta-profile", ""} {
			t.Run(fmt.Sprintf("%s/profile=%s", order, set(profile)), func(t *testing.T) {
				opts := []Option{WithProfile(profile), WithAWSConfig(cfg)}
				if order == "config-first" {
					opts = []Option{WithAWSConfig(cfg), WithProfile(profile)}
				}
				_, err := New(context.Background(), opts...)
				if profile == "" {
					require.NoError(t, err)
					return
				}
				require.Error(t, err, "WithProfile and WithAWSConfig together must fail")
				require.ErrorContains(t, err, "WithProfile")
				require.ErrorContains(t, err, "WithAWSConfig")
			})
		}
	}
}

// TestNewCleanup_BoundsToRealClient asserts the Real-to-Cleanup wiring
// without actually issuing AWS calls.
func TestNewCleanup_BoundsToRealClient(t *testing.T) {
	cfg := aws.Config{Region: "us-east-2", Credentials: staticCredentialsProvider{}}
	r, err := New(context.Background(), WithAWSConfig(cfg))
	require.NoError(t, err)
	c := r.NewCleanup()
	require.NotNil(t, c)
	// Tracking a name doesn't reach AWS; this is the invariant: track
	// is local-state-only, Run is the I/O boundary.
	c.TrackRegistry("noop-test-registry")
	require.Equal(t, []string{"noop-test-registry"}, c.registries)
}
