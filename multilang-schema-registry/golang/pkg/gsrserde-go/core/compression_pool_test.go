package gsrserde

import (
	"bytes"
	"compress/zlib"
	"fmt"
	"runtime"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// freshZlib compresses data with a new writer at the handler's level.
func freshZlib(t testing.TB, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := zlib.NewWriterLevel(&buf, zlib.DefaultCompression)
	require.NoError(t, err)
	_, err = w.Write(data)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return buf.Bytes()
}

// testRand is a small splitmix64 generator. The tests need repeatable
// payloads, not randomness, so it replaces math/rand.
type testRand struct{ state uint64 }

func (r *testRand) next() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// intn returns a value in [0, n).
func (r *testRand) intn(n int) int {
	return int(r.next() % uint64(n)) //nolint:gosec // n is positive and the result is below n
}

// payloadOfSize returns a mix of compressible and pseudo-random bytes.
func payloadOfSize(rng *testRand, n int) []byte {
	p := make([]byte, n)
	for i := range p {
		if (i/64)%2 == 0 {
			p[i] = "abcdefg"[i%7]
		} else {
			p[i] = byte(rng.next() >> 56)
		}
	}
	return p
}

func TestZlibCompress_PooledMatchesFresh(t *testing.T) {
	h := ZlibCompressionHandler{}
	rng := &testRand{state: 1}
	sizes := []int{0, 1, 2, 7, 100, 255, 256, 1000, 4096, 10 << 10, 65535, 65536, 65537, 300 << 10}
	// Several passes so each size meets a writer that has compressed other
	// sizes before, in both growing and shrinking order.
	for pass := 0; pass < 3; pass++ {
		for i := range sizes {
			n := sizes[i]
			if pass == 1 {
				n = sizes[len(sizes)-1-i]
			}
			data := payloadOfSize(rng, n)
			got, err := h.Compress(data)
			require.NoError(t, err, "size %d", n)
			assert.Equal(t, freshZlib(t, data), got, "pooled output differs from a fresh writer at size %d", n)

			back, err := h.Decompress(got)
			require.NoError(t, err, "size %d", n)
			assert.True(t, bytes.Equal(data, back), "round trip at size %d", n)
		}
	}
}

func TestZlibCompress_ResultIsNotAliasedToPool(t *testing.T) {
	h := ZlibCompressionHandler{}
	first, err := h.Compress(bytes.Repeat([]byte("first payload "), 20))
	require.NoError(t, err)
	snapshot := bytes.Clone(first)

	for i := 0; i < 20; i++ {
		_, err := h.Compress(bytes.Repeat([]byte{"abcdefghijklmnopqrst"[i]}, 500))
		require.NoError(t, err)
	}
	assert.Equal(t, snapshot, first, "a returned slice must not change when the writer is reused")
}

func TestZlibPool_ConcurrentRoundTrip(t *testing.T) {
	h := ZlibCompressionHandler{}
	const workers = 16
	const iterations = 200

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := uint64(1); w <= workers; w++ {
		wg.Add(1)
		go func(seed uint64) {
			defer wg.Done()
			rng := &testRand{state: seed}
			for i := 0; i < iterations; i++ {
				data := payloadOfSize(rng, rng.intn(20<<10))
				c, err := h.Compress(data)
				if err != nil {
					errs <- fmt.Errorf("worker %d compress: %w", seed, err)
					return
				}
				d, err := h.Decompress(c)
				if err != nil {
					errs <- fmt.Errorf("worker %d decompress: %w", seed, err)
					return
				}
				if !bytes.Equal(data, d) {
					errs <- fmt.Errorf("worker %d: round trip mismatch at iteration %d", seed, i)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func TestZlibCompress_AllocsAreSmall(t *testing.T) {
	if raceEnabled {
		t.Skip("sync.Pool drops items under the race detector")
	}
	h := ZlibCompressionHandler{}
	data := bytes.Repeat([]byte("0123456789"), 10)
	if _, err := h.Compress(data); err != nil {
		t.Fatal(err)
	}

	allocs := testing.AllocsPerRun(200, func() {
		if _, err := h.Compress(data); err != nil {
			t.Fatal(err)
		}
	})
	// A fresh zlib.Writer costs a handful of large allocations; the pooled
	// path only copies the result.
	assert.LessOrEqual(t, allocs, 3.0, "pooled Compress allocated %.1f times per call", allocs)

	// AllocsPerRun pins GOMAXPROCS to 1 so the pool is not split across Ps;
	// do the same here, since a fresh writer is about 1 MB.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	const runs = 200
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < runs; i++ {
		if _, err := h.Compress(data); err != nil {
			t.Fatal(err)
		}
	}
	runtime.ReadMemStats(&after)
	bytesPerCall := (after.TotalAlloc - before.TotalAlloc) / runs
	assert.Less(t, bytesPerCall, uint64(16<<10), "pooled Compress allocated %d bytes per call", bytesPerCall)
}

func TestZlibDecompress_AllocsAreSmall(t *testing.T) {
	if raceEnabled {
		t.Skip("sync.Pool drops items under the race detector")
	}
	h := ZlibCompressionHandler{}
	c := freshZlib(t, bytes.Repeat([]byte("0123456789"), 10))
	if _, err := h.Decompress(c); err != nil {
		t.Fatal(err)
	}

	allocs := testing.AllocsPerRun(200, func() {
		if _, err := h.Decompress(c); err != nil {
			t.Fatal(err)
		}
	})
	assert.LessOrEqual(t, allocs, 6.0, "pooled Decompress allocated %.1f times per call", allocs)
}
