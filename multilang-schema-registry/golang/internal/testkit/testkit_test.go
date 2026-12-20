package testkit

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

func TestMustNew_ReturnsTheValue(t *testing.T) {
	got := MustNew(t, func(n int) (string, error) { return "v" + string(rune('0'+n)), nil }, 3)
	require.Equal(t, "v3", got)
}

func TestConfig_SetsFormatAndExtraKeys(t *testing.T) {
	cfg := Config(common.DataFormatJSON, map[string]any{common.GSRConfigPathKey: map[string]string{"registry.name": "r"}})
	require.Equal(t, common.DataFormatJSON, cfg.DataFormat)
	require.Equal(t, "r", cfg.GsrConfig["registry.name"])
}

func TestStaticCreds(t *testing.T) {
	tests := []struct{ name, key, want string }{
		{"key=empty", "", "AKIDEXAMPLE"},
		{"key=given", "AKIAIOSFODNN7INJECT", "AKIAIOSFODNN7INJECT"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			creds, err := StaticCreds(tc.key).Retrieve(context.Background())
			require.NoError(t, err)
			require.Equal(t, tc.want, creds.AccessKeyID)
			require.Equal(t, TestSecretKey, creds.SecretAccessKey)
		})
	}
}

func TestRunConcurrently_RunsEveryIndexOnce(t *testing.T) {
	var seen [16]atomic.Int32
	RunConcurrently(t, len(seen), func(i int) { seen[i].Add(1) })
	for i := range seen {
		require.Equal(t, int32(1), seen[i].Load(), "index %d", i)
	}
}

var errClosed = errors.New("closed")

// closable fails every call after Close.
type closable struct{ closed atomic.Bool }

func (c *closable) op() error {
	if c.closed.Load() {
		return errClosed
	}
	time.Sleep(time.Millisecond)
	return nil
}

func TestRunCloseRace_CountsBothOutcomes(t *testing.T) {
	c := &closable{}
	res := RunCloseRace(t, CloseRace{
		Workers: 4, Iterations: 50, CloseAfter: 5 * time.Millisecond,
		Op:       c.op,
		Close:    func() error { c.closed.Store(true); return nil },
		IsClosed: func(err error) bool { return errors.Is(err, errClosed) },
	})
	require.Equal(t, 200, res.OK+res.Closed)
	require.Positive(t, res.OK)
	require.Positive(t, res.Closed)
}
