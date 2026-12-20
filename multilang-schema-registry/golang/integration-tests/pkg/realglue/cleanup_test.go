package realglue

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/require"
)

const (
	regA = "reg-a"
	regB = "reg-b"
)

// glueFake is a stateful stand-in for the Glue calls that Cleanup makes. It
// keeps schemas per registry, pages its listings, raises typed not-found
// errors, injects errors by call text and logs every call with its registry.
// Each test row builds its own fake.
type glueFake struct {
	mu       sync.Mutex
	schemas  map[string][]string
	pageSize int
	// failOn maps a call text such as "DeleteSchema:reg-a/gsr-1" to its error.
	failOn map[string]error
	// onList runs before each ListSchemas call, outside the fake's lock.
	onList func()
	calls  []string
}

func newGlueFake(pageSize int, held map[string][]string) *glueFake {
	g := &glueFake{schemas: map[string][]string{}, pageSize: pageSize, failOn: map[string]error{}}
	for reg, names := range held {
		g.schemas[reg] = slices.Clone(names)
	}
	return g
}

func notFound(what string) error {
	return fmt.Errorf("operation error Glue: %w", &types.EntityNotFoundException{Message: aws.String(what + " is not found.")})
}

// do logs a call and returns the error injected for it. The caller holds mu.
func (g *glueFake) do(call string) error {
	g.calls = append(g.calls, call)
	return g.failOn[call]
}

func (g *glueFake) ListSchemas(_ context.Context, in *glue.ListSchemasInput, _ ...func(*glue.Options)) (*glue.ListSchemasOutput, error) {
	if g.onList != nil {
		g.onList()
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	reg := aws.ToString(in.RegistryId.RegistryName)
	if err := g.do("ListSchemas:" + reg); err != nil {
		return nil, err
	}
	if len(g.calls) > 100 {
		return nil, errors.New("runaway pagination")
	}
	names, ok := g.schemas[reg]
	if !ok {
		return nil, notFound("Registry")
	}
	start := 0
	if in.NextToken != nil {
		start, _ = strconv.Atoi(*in.NextToken)
	}
	end := min(start+g.pageSize, len(names))
	out := &glue.ListSchemasOutput{}
	for _, n := range names[start:end] {
		out.Schemas = append(out.Schemas, types.SchemaListItem{SchemaName: aws.String(n)})
	}
	if end < len(names) {
		out.NextToken = aws.String(strconv.Itoa(end))
	}
	return out, nil
}

func (g *glueFake) DeleteSchema(_ context.Context, in *glue.DeleteSchemaInput, _ ...func(*glue.Options)) (*glue.DeleteSchemaOutput, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	reg, name := aws.ToString(in.SchemaId.RegistryName), aws.ToString(in.SchemaId.SchemaName)
	if err := g.do("DeleteSchema:" + reg + "/" + name); err != nil {
		return nil, err
	}
	i := slices.Index(g.schemas[reg], name)
	if i < 0 {
		return nil, notFound("Schema")
	}
	g.schemas[reg] = slices.Delete(g.schemas[reg], i, i+1)
	return &glue.DeleteSchemaOutput{}, nil
}

func (g *glueFake) DeleteRegistry(_ context.Context, in *glue.DeleteRegistryInput, _ ...func(*glue.Options)) (*glue.DeleteRegistryOutput, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.do("DeleteRegistry:" + aws.ToString(in.RegistryId.RegistryName)); err != nil {
		return nil, err
	}
	return &glue.DeleteRegistryOutput{}, nil
}

// assertCleanup holds the checks that every row shares: the error outcome and
// text, and the whole call log in order.
func assertCleanup(t *testing.T, g *glueFake, err error, wantCalls []string, wantErr string) {
	t.Helper()
	if wantErr == "" {
		require.NoError(t, err)
	} else {
		require.EqualError(t, err, wantErr)
	}
	require.Equal(t, wantCalls, g.calls, "the call log, in order")
}

// held is what the registries of the product rows hold at the start, in
// listing order.
var held = map[string][]string{
	regA: {"gsr-1", "other-1", "gsr-2", "gsr-go-3", "exp-1", "exp-2"},
	regB: {"gsr-4", "other-5", "gsr-go-6"},
}

// The values of each dimension of the product, as literal fixtures.
var (
	prefixes = map[string][]prefixRef{
		"none":           nil,
		"one":            {{regA, "gsr-"}},
		"two-registries": {{regA, "gsr-"}, {regB, "gsr-"}},
		"no-match":       {{regA, "zzz-"}},
		"overlap":        {{regA, "gsr-"}, {regA, "gsr-go-"}, {regA, "gsr-"}}, // gsr-go-3 matches twice, gsr- is tracked twice
		"empty":          {{regA, ""}},
	}
	explicit = map[string][]schemaRef{
		"none":    nil,
		"outside": {{regA, "exp-1"}, {regA, "exp-2"}, {regA, "exp-1"}}, // exp-1 is tracked twice
		"inside":  {{regA, "gsr-2"}},                                   // a prefix finds it too
	}
	// registries holds what each value tracks. A failing value makes the first
	// registry delete fail, and Run still deletes the other.
	registries = map[string][]string{"none": nil, "ok": {regA, regB}, "error": {regA, regB}, "not-found": {regA, regB}}
	// listings holds the page size of each value and how many ListSchemas calls
	// one full listing of each registry takes. A failing listing stops at the first call.
	listings = map[string]struct {
		pageSize int
		calls    map[string]int
	}{
		"one-page": {100, map[string]int{regA: 1, regB: 1}},
		"paged":    {2, map[string]int{regA: 3, regB: 2}},
		"error":    {100, map[string]int{regA: 1, regB: 1}},
	}
)

func uniq[T comparable](in []T) (out []T) {
	for _, v := range in {
		if !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	return out
}

// wantCalls is the reference model of the order of Run's calls. Run lists each
// distinct prefix. It queues the explicit schemas, then what each prefix finds
// in listing order, without repeats. It deletes the queue last first, then the
// registries last first.
func wantCalls(explicit []schemaRef, prefixes []prefixRef, registries []string, listing string) (calls []string) {
	queue := explicit
	for _, p := range uniq(prefixes) {
		if p.Prefix == "" {
			continue
		}
		for range listings[listing].calls[p.Registry] {
			calls = append(calls, "ListSchemas:"+p.Registry)
		}
		for _, name := range held[p.Registry] {
			if listing != "error" && strings.HasPrefix(name, p.Prefix) {
				queue = append(queue, schemaRef{p.Registry, name})
			}
		}
	}
	for _, s := range slices.Backward(uniq(queue)) {
		calls = append(calls, "DeleteSchema:"+s.Registry+"/"+s.Name)
	}
	for _, r := range slices.Backward(registries) {
		calls = append(calls, "DeleteRegistry:"+r)
	}
	return calls
}

const (
	errEmpty = `TrackSchemaPrefix "reg-a": empty prefix would match every schema`
	errRegB  = "DeleteRegistry reg-b: boom"
)

func errList(reg, prefix string) string {
	return "ListSchemas prefix=" + reg + "/" + prefix + ": throttled"
}
func errDelete(reg, name string) string { return "DeleteSchema " + reg + "/" + name + ": boom" }
func lines(texts ...string) string      { return strings.Join(texts, "\n") }

// TestCleanup_RunProduct runs the rows of an all-pairs grid. The five
// dimensions are the tracked prefixes, the explicit schemas, the outcome of
// the first schema delete, the listing and the registries. Each row compares
// the whole call log and the exact error text. Overlapping prefixes delete a
// schema once, as the set of names in the Java tests does
// (CrossClientWireCompatIntegrationTest.java:89,125,218).
func TestCleanup_RunProduct(t *testing.T) {
	rows := []struct{ prefix, explicit, first, listing, registry, err string }{
		{"none", "none", "ok", "one-page", "none", ""},
		{"none", "outside", "not-found", "paged", "ok", ""},
		{"none", "inside", "error", "error", "error", lines(errDelete(regA, "gsr-2"), errRegB)},
		{"one", "none", "not-found", "error", "not-found", errList(regA, "gsr-")},
		{"one", "outside", "ok", "one-page", "error", errRegB},
		{"one", "inside", "ok", "paged", "none", ""},
		{"two-registries", "none", "error", "paged", "ok", errDelete(regB, "gsr-go-6")},
		{"two-registries", "outside", "ok", "error", "none", lines(errList(regA, "gsr-"), errList(regB, "gsr-"))},
		{"two-registries", "inside", "not-found", "one-page", "not-found", ""},
		{"no-match", "none", "ok", "one-page", "ok", ""},
		{"no-match", "outside", "error", "one-page", "not-found", errDelete(regA, "exp-2")},
		{"no-match", "inside", "not-found", "paged", "error", errRegB},
		{"overlap", "none", "ok", "one-page", "error", errRegB},
		{"overlap", "outside", "not-found", "paged", "none", ""},
		{"overlap", "inside", "error", "error", "ok", lines(errList(regA, "gsr-"), errList(regA, "gsr-go-"), errDelete(regA, "gsr-2"))},
		{"empty", "none", "ok", "one-page", "not-found", errEmpty},
		{"empty", "outside", "not-found", "paged", "none", errEmpty},
		{"empty", "inside", "error", "error", "none", lines(errEmpty, errDelete(regA, "gsr-2"))},
		{"one", "none", "error", "one-page", "ok", errDelete(regA, "gsr-go-3")},
		{"no-match", "none", "ok", "error", "none", errList(regA, "zzz-")},
		{"none", "none", "ok", "paged", "not-found", ""},
		{"two-registries", "none", "ok", "one-page", "error", errRegB},
		{"overlap", "none", "ok", "one-page", "not-found", ""},
		{"empty", "none", "ok", "one-page", "ok", errEmpty},
		{"empty", "none", "ok", "one-page", "error", lines(errEmpty, errRegB)},
	}
	for _, r := range rows {
		t.Run(fmt.Sprintf("prefix=%s/explicit=%s/first-delete=%s/listing=%s/registry=%s", r.prefix, r.explicit, r.first, r.listing, r.registry), func(t *testing.T) {
			g := newGlueFake(listings[r.listing].pageSize, held)
			want := wantCalls(explicit[r.explicit], prefixes[r.prefix], registries[r.registry], r.listing)
			if r.listing == "error" {
				g.failOn["ListSchemas:"+regA], g.failOn["ListSchemas:"+regB] = errors.New("throttled"), errors.New("throttled")
			}
			if i := slices.IndexFunc(want, func(c string) bool { return strings.HasPrefix(c, "Delete") }); i >= 0 && strings.HasPrefix(want[i], "DeleteSchema") {
				switch r.first {
				case "not-found":
					g.failOn[want[i]] = notFound("Schema")
				case "error":
					g.failOn[want[i]] = errors.New("boom")
				}
			}
			switch r.registry {
			case "not-found":
				g.failOn["DeleteRegistry:"+regB] = notFound("Registry")
			case "error":
				g.failOn["DeleteRegistry:"+regB] = errors.New("boom")
			}

			c := newCleanupForTest(g)
			for _, reg := range registries[r.registry] {
				c.TrackRegistry(reg)
			}
			for _, s := range explicit[r.explicit] {
				c.TrackSchema(s.Registry, s.Name)
			}
			for _, p := range prefixes[r.prefix] {
				c.TrackSchemaPrefix(p.Registry, p.Prefix)
			}
			assertCleanup(t, g, c.Run(context.Background()), want, r.err)
		})
	}
}

// TestCleanup_Legacy holds the seven cases that the first tests of Cleanup
// pinned. Each row gives its literal call log, error text and what is left.
func TestCleanup_Legacy(t *testing.T) {
	const reg = "default-registry"
	tests := []struct {
		name  string
		held  map[string][]string
		track func(*Cleanup)
		fail  map[string]error
		calls []string
		err   string
		left  map[string][]string
		// extra holds the checks that name the schemas of the row.
		extra func(t *testing.T, calls []string)
	}{{
		name: "reverse-order",
		held: map[string][]string{"reg-A": {"schema-A1", "schema-A2"}, "reg-B": {"schema-B1"}},
		track: func(c *Cleanup) {
			c.TrackRegistry("reg-A")
			c.TrackRegistry("reg-B")
			c.TrackSchema("reg-A", "schema-A1")
			c.TrackSchema("reg-A", "schema-A2")
			c.TrackSchema("reg-B", "schema-B1")
		},
		calls: []string{
			"DeleteSchema:reg-B/schema-B1", "DeleteSchema:reg-A/schema-A2", "DeleteSchema:reg-A/schema-A1",
			"DeleteRegistry:reg-B", "DeleteRegistry:reg-A",
		},
		left: map[string][]string{"reg-A": {}, "reg-B": {}},
	}, {
		name: "continues-on-error",
		held: map[string][]string{"reg-1": {"schema-first", "schema-mid", "schema-last"}},
		fail: map[string]error{"DeleteSchema:reg-1/schema-mid": errors.New("boom")},
		track: func(c *Cleanup) {
			c.TrackRegistry("reg-1")
			c.TrackSchema("reg-1", "schema-first")
			c.TrackSchema("reg-1", "schema-mid")
			c.TrackSchema("reg-1", "schema-last")
		},
		calls: []string{
			"DeleteSchema:reg-1/schema-last", "DeleteSchema:reg-1/schema-mid", "DeleteSchema:reg-1/schema-first",
			"DeleteRegistry:reg-1",
		},
		err:  "DeleteSchema reg-1/schema-mid: boom",
		left: map[string][]string{"reg-1": {"schema-mid"}},
	}, {
		name:  "no-tracked-resources",
		held:  map[string][]string{"reg-1": {"schema-1"}},
		track: func(*Cleanup) {},
		left:  map[string][]string{"reg-1": {"schema-1"}},
	}, {
		name:  "prefix-scan",
		held:  map[string][]string{reg: {"unrelated-schema", "gsr-go-it-foo", "gsr-go-it-bar", "another-unrelated"}},
		track: func(c *Cleanup) { c.TrackSchemaPrefix(reg, "gsr-go-it-") },
		calls: []string{"ListSchemas:" + reg, "DeleteSchema:" + reg + "/gsr-go-it-bar", "DeleteSchema:" + reg + "/gsr-go-it-foo"},
		left:  map[string][]string{reg: {"unrelated-schema", "another-unrelated"}},
		extra: func(t *testing.T, calls []string) {
			require.Contains(t, calls, "ListSchemas:"+reg, "the prefix was never listed")
			require.Contains(t, calls, "DeleteSchema:"+reg+"/gsr-go-it-foo", "a matching schema was kept")
			require.Contains(t, calls, "DeleteSchema:"+reg+"/gsr-go-it-bar", "a matching schema was kept")
			require.NotContains(t, calls, "DeleteSchema:"+reg+"/unrelated-schema", "an unrelated schema was deleted")
			require.NotContains(t, calls, "DeleteSchema:"+reg+"/another-unrelated", "an unrelated schema was deleted")
		},
	}, {
		name: "prefix-dedupes-against-explicit",
		held: map[string][]string{reg: {"gsr-go-it-shared"}},
		track: func(c *Cleanup) {
			c.TrackSchema(reg, "gsr-go-it-shared")
			c.TrackSchemaPrefix(reg, "gsr-go-it-")
		},
		calls: []string{"ListSchemas:" + reg, "DeleteSchema:" + reg + "/gsr-go-it-shared"},
		left:  map[string][]string{reg: {}},
		extra: func(t *testing.T, calls []string) {
			deletes := 0
			for _, call := range calls {
				if call == "DeleteSchema:"+reg+"/gsr-go-it-shared" {
					deletes++
				}
			}
			require.Equal(t, 1, deletes, "schema deleted twice; expected dedup")
		},
	}, {
		name: "same-name-twice",
		held: map[string][]string{"reg-dup": {"schema-dup"}},
		track: func(c *Cleanup) {
			c.TrackRegistry("reg-dup")
			c.TrackRegistry("reg-dup")
			c.TrackSchema("reg-dup", "schema-dup")
			c.TrackSchema("reg-dup", "schema-dup")
		},
		calls: []string{"DeleteSchema:reg-dup/schema-dup", "DeleteRegistry:reg-dup"},
		left:  map[string][]string{"reg-dup": {}},
	}, {
		name: "empty-prefix",
		held: map[string][]string{reg: {"someone-elses-schema", "gsr-go-it-mine"}},
		track: func(c *Cleanup) {
			c.TrackSchemaPrefix(reg, "")
			c.TrackSchema(reg, "gsr-go-it-mine")
		},
		calls: []string{"DeleteSchema:" + reg + "/gsr-go-it-mine"},
		err:   `TrackSchemaPrefix "default-registry": empty prefix would match every schema`,
		left:  map[string][]string{reg: {"someone-elses-schema"}},
		extra: func(t *testing.T, calls []string) {
			require.NotContains(t, calls, "ListSchemas:"+reg, "an empty prefix was listed")
			require.NotContains(t, calls, "DeleteSchema:"+reg+"/someone-elses-schema", "a foreign schema was deleted")
			require.Contains(t, calls, "DeleteSchema:"+reg+"/gsr-go-it-mine", "explicitly tracked schemas are still deleted")
		},
	}}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			g := newGlueFake(100, tc.held)
			g.failOn = tc.fail
			c := newCleanupForTest(g)
			tc.track(c)
			assertCleanup(t, g, c.Run(context.Background()), tc.calls, tc.err)
			require.Equal(t, tc.left, g.schemas, "what is left in the registries")
			if tc.extra != nil {
				tc.extra(t, g.calls)
			}
		})
	}
}

// TestCleanup_TrackingWhileRunning_HasNoRace tracks schemas from another
// goroutine while Run takes its snapshot. Two barriers force the overlap.
// The tracker waits on started. Run closes it through the onSnapshot seam as
// its snapshot begins, so no write is ordered before the snapshot. The first
// ListSchemas call waits on tracked, which the tracker closes after its last
// write, so Run cannot finish before every write has run. Only the mutex
// orders the snapshot against the writes. Without it the race detector
// reports the snapshot read and the tracking write on every run. With it,
// the writes wait for the snapshot to end. The first Run never sees them and
// a second Run deletes them.
func TestCleanup_TrackingWhileRunning_HasNoRace(t *testing.T) {
	for i := range 5 {
		g := newGlueFake(2, held)
		c := newCleanupForTest(g)
		c.TrackSchemaPrefix(regA, "gsr-")
		started, tracked := make(chan struct{}), make(chan struct{})
		var startOnce, listOnce sync.Once
		c.onSnapshot = func() { startOnce.Do(func() { close(started) }) }
		g.onList = func() { listOnce.Do(func() { <-tracked }) }
		late := make([]string, 3)
		for k := range late {
			late[k] = "late-" + strconv.Itoa(i) + "-" + strconv.Itoa(k)
		}
		go func() {
			<-started
			for _, name := range late {
				c.TrackSchema(regA, name)
			}
			close(tracked)
		}()
		require.NoError(t, c.Run(context.Background()))
		<-tracked

		calls := []string{
			"ListSchemas:reg-a", "ListSchemas:reg-a", "ListSchemas:reg-a",
			"DeleteSchema:reg-a/gsr-go-3", "DeleteSchema:reg-a/gsr-2", "DeleteSchema:reg-a/gsr-1",
		}
		require.Equal(t, calls, g.calls, "the first run lists, then deletes the prefix schemas in reverse order")

		g.calls = nil
		require.NoError(t, c.Run(context.Background()))
		require.Equal(t, []string{
			"ListSchemas:reg-a", "ListSchemas:reg-a", // the two pages of what is left
			"DeleteSchema:reg-a/late-" + strconv.Itoa(i) + "-2",
			"DeleteSchema:reg-a/late-" + strconv.Itoa(i) + "-1",
			"DeleteSchema:reg-a/late-" + strconv.Itoa(i) + "-0",
		}, g.calls, "the second run deletes the schemas tracked during the first")
	}
}
