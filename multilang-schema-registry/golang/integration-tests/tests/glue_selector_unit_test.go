//go:build integration

package integration_tests

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestRandomGlueName pins the "gsr-go-it-" prefix that REAL-AWS-RUNBOOK.md
// uses for post-run leak detection, and that two consecutive names differ.
// The suffix holds 64 random bits, so two calls cannot collide.
func TestRandomGlueName(t *testing.T) {
	a := randomGlueName(t, "same-base")
	b := randomGlueName(t, "same-base")

	require.True(t, strings.HasPrefix(a, "gsr-go-it-"), "prefix is the runbook contract, got %q", a)
	require.NotEqual(t, a, b, "consecutive names must differ")
}
