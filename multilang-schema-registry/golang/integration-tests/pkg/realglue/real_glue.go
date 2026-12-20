// Package realglue provides a real-AWS-Glue-backed implementation of
// gsrcore.GlueClient for the real-Glue integration tests.
//
// The fake in integration-tests/pkg/fakeglue bills nothing and does no
// service-side validation. This package also lets scenarios run against
// real Glue. The user opts in via:
//
//	GSR_GLUE=real AWS_INTEGRATION=1 make test-integ-real
//
// Default behavior is unchanged: GSR_GLUE unset or "fake" returns
// fakeglue, no AWS credentials needed. The selector lives in
// tests/glue_selector_test.go.
package realglue

import (
	"context"
	"fmt"
	"os"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/glue"
)

// DefaultRegion is the region when neither the option nor AWS_REGION is set.
const DefaultRegion = "us-east-2"

// Options bundles every knob New accepts. Options is exported only
// for the test seam; production callers should use the With* option
// functions.
type Options struct {
	region   string
	profile  string
	endpoint string
	// awsConfig, when set, replaces LoadDefaultConfig so unit tests skip the
	// credential chain.
	awsConfig *aws.Config
}

// Option is the functional option type the package exposes.
type Option func(*Options)

// WithRegion overrides the region. If unset, New reads AWS_REGION,
// falling back to DefaultRegion.
func WithRegion(region string) Option {
	return func(o *Options) { o.region = region }
}

// WithProfile passes a shared-config profile name to
// config.LoadDefaultConfig.
func WithProfile(profile string) Option {
	return func(o *Options) { o.profile = profile }
}

// WithEndpoint sets BaseEndpoint, such as a VPC endpoint. It is applied last,
// so it wins over any resolver in the config of WithAWSConfig.
func WithEndpoint(endpoint string) Option {
	return func(o *Options) { o.endpoint = endpoint }
}

// WithAWSConfig is the test-only seam: callers inject a pre-built
// aws.Config so New skips config.LoadDefaultConfig and the
// Credentials.Retrieve probe. NOT for production use.
func WithAWSConfig(cfg aws.Config) Option {
	return func(o *Options) { o.awsConfig = &cfg }
}

// Real is the GlueClient on real AWS. It embeds *glue.Client, so the SDK
// supplies every method with no shim.
type Real struct {
	*glue.Client
	// Region is captured so the runbook / banner can display it.
	Region string
}

// New builds a *Real client. Returns an error if config resolution
// or credential retrieval fails. Credential retrieval is performed
// eagerly so a missing-creds run fails fast — at construction —
// rather than at the first scenario's encode call.
func New(ctx context.Context, opts ...Option) (*Real, error) {
	o := &Options{}
	for _, opt := range opts {
		opt(o)
	}

	// WithAWSConfig carries its own credentials, so WithProfile with it is an
	// error rather than ignored.
	if o.awsConfig != nil && o.profile != "" {
		return nil, fmt.Errorf("realglue: WithProfile is incompatible with WithAWSConfig (the injected config carries its own credentials)")
	}

	// Region precedence (uniform across the injected-config and
	// LoadDefaultConfig branches):
	//   1. WithRegion option (explicit override)
	//   2. injected aws.Config.Region (only when WithAWSConfig was used,
	//      AND no WithRegion was passed)
	//   3. AWS_REGION env var
	//   4. DefaultRegion (us-east-2)
	//
	// Once the chain resolves, cfg.Region is
	// OVERWRITTEN on the local copy below (line "cfg.Region = region").
	// The caller's aws.Config is unaffected — Go passes the struct by
	// value through the option closure. But the local *Real client
	// will always talk to `region`, not whatever the caller had set
	// on the Region field. If you ever add a fifth precedence layer
	// (e.g. profile-resolved region), update this comment and the
	// overwrite below in lockstep.
	region := o.region
	if region == "" && o.awsConfig != nil {
		region = o.awsConfig.Region
	}
	if region == "" {
		region = os.Getenv("AWS_REGION")
	}
	if region == "" {
		region = DefaultRegion
	}

	var cfg aws.Config
	if o.awsConfig != nil {
		cfg = *o.awsConfig
		cfg.Region = region // intentional: see precedence note above
	} else {
		loadOpts := []func(*awsconfig.LoadOptions) error{
			awsconfig.WithRegion(region),
		}
		if o.profile != "" {
			loadOpts = append(loadOpts, awsconfig.WithSharedConfigProfile(o.profile))
		}
		var err error
		cfg, err = awsconfig.LoadDefaultConfig(ctx, loadOpts...)
		if err != nil {
			return nil, fmt.Errorf("realglue: load AWS config: %w", err)
		}
		// Eager credential probe: surface missing chain at construction.
		if _, err := cfg.Credentials.Retrieve(ctx); err != nil {
			return nil, fmt.Errorf("realglue: resolve AWS credentials: %w", err)
		}
	}

	glueOpts := []func(*glue.Options){}
	if o.endpoint != "" {
		ep := o.endpoint
		glueOpts = append(glueOpts, func(go_ *glue.Options) {
			go_.BaseEndpoint = aws.String(ep)
		})
	}

	client := glue.NewFromConfig(cfg, glueOpts...)
	return &Real{Client: client, Region: region}, nil
}

// NewCleanup returns a Cleanup catalog bound to this Real client. The
// selector calls this and wires Run into t.Cleanup so teardown fires
// even on t.Fail.
func (r *Real) NewCleanup() *Cleanup {
	return newCleanup(r.Client)
}
