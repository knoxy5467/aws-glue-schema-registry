// Package errassert checks error chains in table rows. It imports core for
// ErrGSR, so the in-package tests of core cannot use it.
package errassert

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// Want is the expected shape of a non-nil error. Zero fields are not
// checked.
type Want struct {
	// Is lists errors that errors.Is must find in the chain.
	Is []error
	// IsNot lists errors that errors.Is must not find.
	IsNot []error
	// GSR requires errors.Is(err, gsrcore.ErrGSR).
	GSR bool
	// Text must occur in err.Error().
	Text string
	// As points at a variable of the wanted type, as for errors.As. Give
	// each row its own pointer, such as new(*types.EntityNotFoundException).
	As any
}

// Check fails the test unless err is non-nil and has every property of
// want. It reports every property that fails, not only the first.
func Check(t testing.TB, err error, want Want) {
	t.Helper()
	if err == nil {
		t.Errorf("want an error, got nil")
		return
	}
	for _, target := range want.Is {
		if !errors.Is(err, target) {
			t.Errorf("errors.Is(%v, %v) = false, want true", err, target)
		}
	}
	for _, target := range want.IsNot {
		if errors.Is(err, target) {
			t.Errorf("errors.Is(%v, %v) = true, want false", err, target)
		}
	}
	if want.GSR && !errors.Is(err, gsrcore.ErrGSR) {
		t.Errorf("errors.Is(%v, ErrGSR) = false, want true", err)
	}
	if want.Text != "" && !strings.Contains(err.Error(), want.Text) {
		t.Errorf("error %q does not contain %q", err.Error(), want.Text)
	}
	if want.As != nil && !errors.As(err, want.As) {
		t.Errorf("errors.As(%v, %T) = false, want true", err, want.As)
	}
}

// CheckWrapper checks the contract of a per-format error wrapper. mk builds
// the wrapper from a message and a cause. The wrapper must match ErrGSR with
// no cause. With a cause that wraps sentinel, it must match sentinel and
// ErrGSR, and none of the foreign sentinels.
func CheckWrapper(t testing.TB, mk func(msg string, cause error) error, sentinel error, foreign ...error) {
	t.Helper()
	if bare := mk("anything", nil); !errors.Is(bare, gsrcore.ErrGSR) {
		t.Errorf("wrapper without a cause must match ErrGSR: %v", bare)
	}
	wrapped := mk("decode failure", fmt.Errorf("%w: simulated", sentinel))
	if !errors.Is(wrapped, sentinel) {
		t.Errorf("wrapper with a %v cause must match it through Unwrap", sentinel)
	}
	if !errors.Is(wrapped, gsrcore.ErrGSR) {
		t.Errorf("wrapper with a %v cause must match ErrGSR", sentinel)
	}
	for _, f := range foreign {
		if errors.Is(wrapped, f) {
			t.Errorf("wrapper with a %v cause must not match %v", sentinel, f)
		}
	}
}
