//go:build integration

package integration_tests

// Decision tables for the gates that keep real-Glue and Java tests from
// running by accident. Each row sets its own environment and runs against a
// capturing T, so a gate that fatals or skips shows up as data. The rows set
// environment variables, so nothing here runs in parallel.

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/realglue"
)

// gateOutcome is what a gate does: pass, skip the test, or fail it.
type gateOutcome string

const (
	passes gateOutcome = "pass"
	skips  gateOutcome = "skip"
	fatals gateOutcome = "fatal"
)

// requireGateOutcome checks the captured test against the row. A skip or a
// fatal must also carry the text.
func requireGateOutcome(t *testing.T, c *capturingT, want gateOutcome, text string) {
	t.Helper()
	switch want {
	case passes:
		require.False(t, c.failed || c.skipped, "gate must pass; log: %q", c.log)
	case skips:
		require.True(t, c.skipped && !c.failed, "gate must skip; failed=%v log: %q", c.failed, c.log)
	case fatals:
		require.True(t, c.failed && !c.skipped, "gate must fatal; skipped=%v log: %q", c.skipped, c.log)
	}
	require.Contains(t, c.log, text)
}

// setEnv sets an environment variable for the row, or unsets it for "unset".
func setEnv(t *testing.T, key, value string) {
	t.Helper()
	t.Setenv(key, value)
	if value == "unset" {
		require.NoError(t, os.Unsetenv(key))
	}
}

// TestGate_NewGlueHandle covers GSR_GLUE against AWS_INTEGRATION. Fake mode
// never calls the real-Glue factory. The one cell that would reach the AWS
// credential chain runs through a stub factory that fails.
func TestGate_NewGlueHandle(t *testing.T) {
	tests := []struct {
		glue, integration string
		want              gateOutcome
		text              string
		factoryCalls      int
	}{
		{"unset", "unset", passes, "", 0},
		{"unset", "1", passes, "", 0},
		{"fake", "unset", passes, "", 0},
		{"fake", "1", passes, "", 0},
		{"real", "unset", fatals, "AWS_INTEGRATION=1", 0},
		{"real", "1", fatals, "newGlueHandle: realglue.New: stub factory", 1},
		{"rael", "unset", fatals, "rael", 0},
		{"rael", "1", fatals, "rael", 0},
	}
	for _, tc := range tests {
		t.Run("GSR_GLUE="+tc.glue+"/AWS_INTEGRATION="+tc.integration, func(t *testing.T) {
			setEnv(t, "GSR_GLUE", tc.glue)
			setEnv(t, "AWS_INTEGRATION", tc.integration)
			factoryCalls := 0
			var handle *glueHandle

			captured := runCaptured(t, func(tb testing.TB) {
				handle = newGlueHandleWith(tb, func(context.Context) (*realglue.Real, error) {
					factoryCalls++
					return nil, errors.New("stub factory")
				})
			})

			requireGateOutcome(t, captured, tc.want, tc.text)
			require.Equal(t, tc.factoryCalls, factoryCalls, "real-Glue factory calls")
			if tc.want == passes {
				require.Equal(t, glueModeFake, handle.Mode)
				require.NotNil(t, handle.Fake)
				require.Nil(t, handle.Real)
				require.Nil(t, handle.Cleanup)
			}
		})
	}
}

// TestGate_ScenarioGate covers GSR_GLUE against the two flags. A gate that
// always skipped under real would turn every real test into a false green.
// So the cells where the flag matches the mode must pass.
func TestGate_ScenarioGate(t *testing.T) {
	const (
		needsReal = "scenario requires real Glue"
		needsFake = "scenario requires fakeglue"
		both      = "cannot require both"
	)
	tests := []struct {
		glue                string
		requireReal, needsF bool
		want                gateOutcome
		text                string
	}{
		{"unset", false, false, passes, ""}, {"unset", true, false, skips, needsReal},
		{"unset", false, true, passes, ""}, {"unset", true, true, fatals, both},
		{"fake", false, false, passes, ""}, {"fake", true, false, skips, needsReal},
		{"fake", false, true, passes, ""}, {"fake", true, true, fatals, both},
		{"real", false, false, passes, ""}, {"real", true, false, passes, ""},
		{"real", false, true, skips, needsFake}, {"real", true, true, fatals, both},
		{"rael", false, false, fatals, "rael"}, {"rael", true, false, fatals, "rael"},
		{"rael", false, true, fatals, "rael"}, {"rael", true, true, fatals, both},
	}
	for _, tc := range tests {
		name := "GSR_GLUE=" + tc.glue + "/real=" + boolText(tc.requireReal) + "/fake=" + boolText(tc.needsF)
		t.Run(name, func(t *testing.T) {
			setEnv(t, "GSR_GLUE", tc.glue)

			captured := runCaptured(t, func(tb testing.TB) { scenarioGate(tb, tc.requireReal, tc.needsF) })

			requireGateOutcome(t, captured, tc.want, tc.text)
		})
	}
}

func boolText(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

// fakeJavaOnPath writes an executable at path, so the java probe in
// requireInterop passes regardless of the host.
func fakeJavaOnPath(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatalf("write fake java: %v", err)
	}
}

// TestGate_RequireInterop covers GSR_INTEROP_MODE, the java binary and the
// sidecar jar. Unset behaves as local. Container mode never looks for java
// or the jar, because the JVM runs inside the image. An unknown mode skips.
func TestGate_RequireInterop(t *testing.T) {
	const (
		noJava = "requires"
		noJar  = "make java-sidecar-build"
		badEnv = "javasidecar:"
	)
	tests := []struct {
		mode      string
		java, jar bool
		want      gateOutcome
		text      string
		jarCalls  int
	}{
		{"unset", true, true, passes, "", 1}, {"unset", true, false, skips, noJar, 1},
		{"unset", false, true, skips, noJava, 0}, {"unset", false, false, skips, noJava, 0},
		{"local", true, true, passes, "", 1}, {"local", true, false, skips, noJar, 1},
		{"local", false, true, skips, noJava, 0}, {"local", false, false, skips, noJava, 0},
		{"container", true, true, passes, "", 0}, {"container", true, false, passes, "", 0},
		{"container", false, true, passes, "", 0}, {"container", false, false, passes, "", 0},
		{"bogus", true, true, skips, badEnv, 0}, {"bogus", true, false, skips, badEnv, 0},
		{"bogus", false, true, skips, badEnv, 0}, {"bogus", false, false, skips, badEnv, 0},
	}
	for _, tc := range tests {
		name := "mode=" + tc.mode + "/java=" + boolText(tc.java) + "/jar=" + boolText(tc.jar)
		t.Run(name, func(t *testing.T) {
			setEnv(t, "GSR_INTEROP_MODE", tc.mode)
			javaBin := filepath.Join(t.TempDir(), "java")
			if tc.java {
				fakeJavaOnPath(t, javaBin)
			}
			t.Setenv("GSR_INTEROP_JAVA", javaBin)
			jarCalls := 0
			locateJar := func() (string, error) {
				jarCalls++
				if !tc.jar {
					return "", errors.New("no jar")
				}
				return "sidecar.jar", nil
			}

			captured := runCaptured(t, func(tb testing.TB) { requireInteropWith(tb, locateJar) })

			requireGateOutcome(t, captured, tc.want, tc.text)
			require.Equal(t, tc.jarCalls, jarCalls, "jar lookups")
		})
	}
}
