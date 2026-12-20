//go:build integration

package integration_tests

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/fakeglue"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/realglue"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer"
)

// glueMode names the backend. GSR_GLUE unset is "fake", and any value but
// "fake" or "real" fails, so a typo cannot skip real Glue.
type glueMode string

const (
	glueModeFake glueMode = "fake"
	glueModeReal glueMode = "real"
)

// glueHandle holds the client a test uses. Fake is set in fake mode, and Real
// and Cleanup are set in real mode.
type glueHandle struct {
	Mode    glueMode
	Client  gsrcore.GlueClient
	Fake    *fakeglue.Fake
	Real    *realglue.Real
	Cleanup *realglue.Cleanup
}

// newGlueHandle reads GSR_GLUE and builds a handle with the production
// real-Glue factory. Every scenario gets its GlueClient here.
func newGlueHandle(t testing.TB) *glueHandle {
	t.Helper()
	return newGlueHandleWith(t, func(ctx context.Context) (*realglue.Real, error) { return realglue.New(ctx) })
}

// realGlueFactory builds the real Glue client in real mode.
type realGlueFactory func(ctx context.Context) (*realglue.Real, error)

// newGlueHandleWith is the selector behind newGlueHandle. A test passes a
// stub factory to drive real mode without AWS; fake mode never calls it.
// It fails the test (t.Fatalf) instead of falling back when:
//
//  1. GSR_GLUE=real but AWS_INTEGRATION != 1.
//  2. GSR_GLUE=real but the factory errors (config / creds).
//  3. GSR_GLUE is set to anything other than "", "fake", or "real".
func newGlueHandleWith(t testing.TB, realFactory realGlueFactory) *glueHandle {
	t.Helper()
	mode := resolveGlueMode(t)
	switch mode {
	case glueModeFake:
		f := fakeglue.New()
		return &glueHandle{Mode: glueModeFake, Client: f, Fake: f}
	case glueModeReal:
		if os.Getenv("AWS_INTEGRATION") != "1" {
			t.Fatalf("newGlueHandle: GSR_GLUE=real requires AWS_INTEGRATION=1 (refusing to silently bill or silently fake)")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		r, err := realFactory(ctx)
		if err != nil {
			t.Fatalf("newGlueHandle: realglue.New: %v", err)
		}
		c := r.NewCleanup()
		// Wire Run into t.Cleanup so teardown also fires when the test fails.
		// Cleanup failures log through t.Errorf, not t.Logf. A leaked schema then
		// fails the test at once, and the runbook gives a recovery path. A log line
		// alone let leaks build up across runs without a signal.
		t.Cleanup(func() {
			tdCtx, tdCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer tdCancel()
			if err := c.Run(tdCtx); err != nil {
				t.Errorf("realglue.Cleanup.Run: %v — manual cleanup required, see integration-tests/REAL-AWS-RUNBOOK.md", err)
			}
		})
		return &glueHandle{Mode: glueModeReal, Client: r, Real: r, Cleanup: c}
	}
	t.Fatalf("newGlueHandle: unreachable mode %q", mode)
	return nil
}

// resolveGlueMode parses GSR_GLUE. Surfaces unrecognized values via
// t.Fatalf so a typo doesn't degrade silently.
func resolveGlueMode(t testing.TB) glueMode {
	t.Helper()
	v := os.Getenv("GSR_GLUE")
	switch v {
	case "", "fake":
		return glueModeFake
	case "real":
		return glueModeReal
	}
	t.Fatalf("newGlueHandle: GSR_GLUE=%q is not recognized (want \"\", \"fake\", or \"real\")", v)
	return ""
}

// scenarioGate is the RequiresRealGlue / RequiresFakeGlue annotation.
// Tests call this at the top of the body. Either flag can be true
// (skip-when-not-matching); never both true.
func scenarioGate(t testing.TB, requiresReal, requiresFake bool) {
	t.Helper()
	if requiresReal && requiresFake {
		t.Fatalf("scenarioGate: a test cannot require both real AND fake Glue")
	}
	mode := resolveGlueMode(t)
	if requiresReal && mode != glueModeReal {
		t.Skipf("scenario requires real Glue; GSR_GLUE=%q", mode)
	}
	if requiresFake && mode != glueModeFake {
		t.Skipf("scenario requires fakeglue affordances (Force* / Count); GSR_GLUE=%q", mode)
	}
}

// randomGlueName returns "gsr-go-it-<base>-<UNIX_TS>-<16 hex chars>" (8
// random bytes → 64 bits of entropy after the per-second timestamp). Used by
// every scenario that goes through newGlueHandle so retries and parallel runs
// against the same real-Glue account never collide.
func randomGlueName(t testing.TB, base string) string {
	t.Helper()
	var buf [8]byte
	_, _ = rand.Read(buf[:])
	return fmt.Sprintf("gsr-go-it-%s-%d-%x", base, time.Now().Unix(), buf[:])
}

// gsrConfigValue reads one key from the inline GSR config map carried
// under common.GSRConfigPathKey, or "" when the map or key is absent.
func gsrConfigValue(cfg *common.Configuration, key string) string {
	if cfg == nil {
		return ""
	}
	return cfg.GsrConfig[key]
}

// encoderOptionsFromConfig derives the core encoder options from the
// inline GSR config map. It applies the production defaults for registry
// name, compatibility and compression.
func encoderOptionsFromConfig(cfg *common.Configuration) gsrcore.GsrEncoderOptions {
	opts := gsrcore.GsrEncoderOptions{
		RegistryName:    gsrConfigValue(cfg, gsrcore.ConfigKeyRegistryName),
		Compatibility:   gsrConfigValue(cfg, gsrcore.ConfigKeyCompatibility),
		Description:     gsrConfigValue(cfg, gsrcore.ConfigKeyDescription),
		CompressionType: gsrConfigValue(cfg, gsrcore.ConfigKeyCompressionType),
		SchemaAutoRegistrationEnabled: strings.EqualFold(
			gsrConfigValue(cfg, gsrcore.ConfigKeySchemaAutoRegistration), "true"),
	}
	if opts.RegistryName == "" {
		opts.RegistryName = gsrcore.DefaultRegistryName
	}
	if opts.Compatibility == "" {
		opts.Compatibility = gsrcore.DefaultCompatibility
	}
	if opts.CompressionType == "" {
		opts.CompressionType = gsrcore.DefaultCompressionType
	}
	return opts
}

// newSerializerForHandle builds a Serializer whose core encoder talks to
// the handle's GlueClient. In fake mode no Glue SDK client is ever
// constructed, so the run needs no credentials and cannot leave the
// process.
func newSerializerForHandle(t testing.TB, h *glueHandle, cfg *common.Configuration) *serializer.Serializer {
	t.Helper()
	enc, err := gsrcore.NewGsrEncoderForTest(h.Client, encoderOptionsFromConfig(cfg))
	require.NoError(t, err, "build encoder over the handle's GlueClient")
	ser, err := serializer.NewSerializerWithEncoder(cfg, enc)
	require.NoError(t, err, "Should create Serializer")
	require.NotNil(t, ser, "Serializer should not be nil")
	return ser
}

// newDeserializerForHandle is the decoder twin of newSerializerForHandle.
// A serializer and deserializer built from the same handle share one
// GlueClient, so a schema registered by the encoder resolves in the
// decoder.
func newDeserializerForHandle(t testing.TB, h *glueHandle, cfg *common.Configuration) *deserializer.Deserializer {
	t.Helper()
	registry := gsrConfigValue(cfg, gsrcore.ConfigKeyRegistryName)
	if registry == "" {
		registry = gsrcore.DefaultRegistryName
	}
	dec, err := gsrcore.NewGsrDecoderForTest(h.Client, gsrcore.GsrDecoderOptions{RegistryName: registry})
	require.NoError(t, err, "build decoder over the handle's GlueClient")
	des, err := deserializer.NewDeserializerWithDecoder(cfg, dec)
	require.NoError(t, err, "Should create Deserializer")
	require.NotNil(t, des, "Deserializer should not be nil")
	return des
}
