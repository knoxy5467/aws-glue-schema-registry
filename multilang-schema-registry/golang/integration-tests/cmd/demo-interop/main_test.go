//go:build integration

package main

import "testing"

func TestResolveAccountID(t *testing.T) {
	tests := []struct {
		name, flagValue, envValue, want string
	}{
		{"flag wins over env", "123456789012", "210987654321", "123456789012"},
		{"flag used without env", "123456789012", "", "123456789012"},
		{"env used without flag", "", "210987654321", "210987654321"},
		{"placeholder when unset", "", "", "111122223333"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := resolveAccountID(tc.flagValue, tc.envValue); got != tc.want {
				t.Fatalf("resolveAccountID(%q, %q) = %q, want %q", tc.flagValue, tc.envValue, got, tc.want)
			}
		})
	}
}

func TestExitCodeFor(t *testing.T) {
	tests := []struct {
		name        string
		summary     int
		interrupted bool
		want        int
	}{
		{"clean run", 0, false, 0},
		{"failed scenarios", 1, false, 1},
		{"interrupted after passing", 0, true, 1},
		{"interrupted and failing", 1, true, 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := exitCodeFor(tc.summary, tc.interrupted); got != tc.want {
				t.Fatalf("exitCodeFor(%d, %v) = %d, want %d", tc.summary, tc.interrupted, got, tc.want)
			}
		})
	}
}
