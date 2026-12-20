//go:build integration

// Package main is the entry point for the demo binary.
//
// Usage:
//
//	cd integration-tests && go run -tags integration ./cmd/demo-interop/
//
// Prerequisites:
//   - AWS credentials (AWS_PROFILE or env vars)
//   - JDK 11+ on PATH (or GSR_INTEROP_JAVA pointing to a JDK binary)
//   - Docker running (testcontainers-go Kafka broker)
//   - Java sidecar JAR built: make java-sidecar-build
//   - default-registry exists in Glue in us-east-2
//
// The binary runs all 12 scenario cells: 3 formats, 2 directions and 2
// compressions (NONE, ZLIB). It narrates each step to stdout. It deletes the
// Glue schemas it created on exit, whether the run passes or fails. It exits
// 0 only when all 12 cells pass.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/javasidecar"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/kafkaharness"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/pkg/realglue"
)

const (
	demoVersion          = "4.15"
	placeholderAccountID = "111122223333"
	demoRegistryName     = "default-registry"
	demoPrefix           = "demo-4.15-"
)

// resolveAccountID picks the account id shown in the banner. The flag wins
// over the environment value, and the reserved placeholder is used when
// neither is set.
func resolveAccountID(flagValue, envValue string) string {
	if flagValue != "" {
		return flagValue
	}
	if envValue != "" {
		return envValue
	}
	return placeholderAccountID
}

func main() {
	os.Exit(run())
}

// exitCodeFor folds an interrupt into the scenario summary code, so a run
// cut short by a signal never reports success.
func exitCodeFor(summaryCode int, interrupted bool) int {
	if interrupted && summaryCode == 0 {
		return 1
	}
	return summaryCode
}

// run returns the exit code so every deferred teardown runs.
func run() (code int) {
	// The account id is display-only. Pass the Account field printed by
	// `aws sts get-caller-identity` with -account-id or DEMO_ACCOUNT_ID.
	accountFlag := flag.String("account-id", "", "AWS account id to show in the banner (default: $DEMO_ACCOUNT_ID, else a placeholder)")
	flag.Parse()
	accountID := resolveAccountID(*accountFlag, os.Getenv("DEMO_ACCOUNT_ID"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// ── AWS / Glue client ─────────────────────────────────────────────────────
	registryName := os.Getenv("DEMO_REGISTRY")
	if registryName == "" {
		registryName = demoRegistryName
	}

	real, err := realglue.New(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[ERROR] realglue.New: %v\n", err)
		return 1
	}
	region := real.Region

	// ── Cleanup — deferred + signal handler ──────────────────────────────────
	cleanup := real.NewCleanup()
	cleanup.TrackSchemaPrefix(registryName, demoPrefix)

	// Deleting the demo schemas is the last deferred step, so it runs after
	// the sidecar and broker have stopped.
	defer func() {
		fmt.Println()
		printStage("demo", "Deleting demo schemas from Glue...")
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cleanCancel()
		if err := cleanup.Run(cleanCtx); err != nil {
			fmt.Fprintf(os.Stderr, "[demo] Warning: cleanup errors: %v\n", err)
		} else {
			fmt.Println("[demo] All demo-4.15-* schemas deleted.")
		}
		printStage("demo", fmt.Sprintf("Demo completed. Exit code: %d", code))
		printSeparator()
	}()

	// The first SIGINT / SIGTERM cancels the context so the run unwinds
	// through its deferred cleanup. A second signal exits immediately.
	var interrupted atomic.Bool
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	go func() {
		sig := <-sigCh
		interrupted.Store(true)
		fmt.Fprintf(os.Stderr, "\n[SIGNAL] Received %v — unwinding and running cleanup.\n", sig)
		cancel()
		<-sigCh
		fmt.Fprintln(os.Stderr, "[SIGNAL] Second signal — exiting without waiting for cleanup.")
		os.Exit(1)
	}()

	// ── Startup banner ────────────────────────────────────────────────────────
	printBanner(demoVersion, accountID, region)

	// ── Kafka startup ─────────────────────────────────────────────────────────
	printStage("demo", "Kafka broker starting (testcontainers-go)...")
	startCtx, startCancel := context.WithTimeout(ctx, 2*time.Minute)
	broker, stopBroker, err := kafkaharness.StartShared(startCtx)
	startCancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "[ERROR] kafkaharness.StartShared: %v\n", err)
		return 1
	}
	defer func() {
		if stopErr := stopBroker(); stopErr != nil {
			fmt.Fprintf(os.Stderr, "[KAFKA] Stop returned error (non-fatal): %v\n", stopErr)
		}
	}()
	printStage("demo", fmt.Sprintf("Kafka broker ready at %s", broker.Bootstrap))

	// ── Java sidecar startup ──────────────────────────────────────────────────
	printStage("demo", "Java sidecar starting (local mode)...")
	sidecarCtx, sidecarCancel := context.WithTimeout(ctx, 60*time.Second)
	sc, err := javasidecar.New(sidecarCtx, javasidecar.Options{
		StartTimeout: 30 * time.Second,
	})
	sidecarCancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "[ERROR] javasidecar.New: %v\n", err)
		return 1
	}
	defer func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		if stopErr := sc.Stop(stopCtx); stopErr != nil {
			fmt.Fprintf(os.Stderr, "[SIDECAR] Stop returned error (non-fatal): %v\n", stopErr)
		}
	}()
	printStage("demo", fmt.Sprintf("Java sidecar ready at %s", sc.BaseURL()))
	fmt.Println()

	// ── Run scenarios ─────────────────────────────────────────────────────────
	results := runAllScenarios(ctx, sc, broker, cleanup, region)

	// ── Extra scenarios ──
	fmt.Println()
	printStage("demo", "Cross-version cells complete. Running additional scenarios...")
	fmt.Println()

	// C.1: Cache behavior
	cacheResult := runCacheScenario(ctx, real, cleanup, region)
	results = append(results, cacheResult)

	// C.2: Auto-register fall-through
	autoRegResult := runAutoRegisterScenario(ctx, real, cleanup, region)
	results = append(results, autoRegResult)

	// C.3: Same-version baseline (3 formats × 2 directions = 6 rows)
	sameVersionResults := runSameVersionBaseline(ctx, sc, broker, cleanup, region)
	results = append(results, sameVersionResults...)

	// ── Summary ───────────────────────────────────────────────────────────────
	return exitCodeFor(printSummary(results), interrupted.Load())
}

// printSummary renders the Markdown-style results table and returns
// 0 if all scenarios pass, 1 otherwise.
func printSummary(results []ScenarioResult) int {
	fmt.Println()
	printStage("demo", "=== Summary ===")
	fmt.Println()

	if len(results) == 0 {
		fmt.Println("  (no scenarios ran)")
		fmt.Println()
		return 0
	}

	// Markdown-style table: | Direction | Format | Compression | Schema Version | Result |
	fmt.Println("| Direction          | Format   | Compression | Schema Version | Result |")
	fmt.Println("|--------------------|----------|-------------|----------------|--------|")

	passing := 0
	total := len(results)
	for _, r := range results {
		direction := directionLabel(r.Direction)
		status := "PASS"
		if !r.Pass {
			status = "FAIL"
		} else {
			passing++
		}
		svID := r.SchemaVersionID
		if svID == "" {
			svID = "(none)"
		}
		// Truncate UUID for table readability (first 8 chars).
		if len(svID) > 8 {
			svID = svID[:8] + "..."
		}
		fmt.Printf("| %-18s | %-8s | %-11s | %-14s | %-6s |\n",
			direction, r.Format, r.Compression, svID, status)
	}

	fmt.Println()
	fmt.Printf("Total: %d PASS / %d FAIL / %d TOTAL\n", passing, total-passing, total)
	fmt.Println()

	if passing == total && total > 0 {
		return 0
	}
	return 1
}

// directionLabel maps a ScenarioResult.Direction to a human-readable label
// for the summary table. Standard cross-version cells use "A"/"B"; the extra
// scenarios use custom strings.
func directionLabel(d string) string {
	switch d {
	case "A":
		return "Java->Go"
	case "B":
		return "Go->Java"
	case "same-v A":
		return "same-v Java->Go"
	case "same-v B":
		return "same-v Go->Java"
	default:
		// Custom direction strings (e.g. "n/a (cache)", "n/a (auto-reg)")
		// are used as-is.
		return d
	}
}
