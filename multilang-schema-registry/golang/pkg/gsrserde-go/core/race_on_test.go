//go:build race

package gsrserde

// raceEnabled is true when the test binary is built with -race. sync.Pool
// drops items at random under the race detector, so allocation counts that
// depend on pool reuse are not stable there.
const raceEnabled = true
