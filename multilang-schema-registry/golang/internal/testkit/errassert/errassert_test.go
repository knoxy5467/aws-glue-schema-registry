package errassert

import (
	"errors"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue/types"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// recorder is a testing.TB that keeps the failure messages.
type recorder struct {
	testing.TB
	errs []string
}

func (r *recorder) Helper() {}
func (r *recorder) Errorf(format string, args ...any) {
	r.errs = append(r.errs, fmt.Sprintf(format, args...))
}

func TestCheck(t *testing.T) {
	notFound := fmt.Errorf("%w: lookup: %w", gsrcore.ErrGSR, &types.EntityNotFoundException{Message: new(string)})
	tests := []struct {
		name     string
		err      error
		want     Want
		failures int
	}{
		{"nil error fails", nil, Want{}, 1},
		{"every property holds", notFound, Want{Is: []error{gsrcore.ErrGSR}, IsNot: []error{gsrcore.ErrClosed},
			GSR: true, Text: "lookup", As: new(*types.EntityNotFoundException)}, 0},
		{"missing Is", notFound, Want{Is: []error{gsrcore.ErrClosed}}, 1},
		{"present IsNot", notFound, Want{IsNot: []error{gsrcore.ErrGSR}}, 1},
		{"not GSR", errors.New("plain"), Want{GSR: true}, 1},
		{"text absent", notFound, Want{Text: "absent"}, 1},
		{"wrong type", notFound, Want{As: new(*types.AccessDeniedException)}, 1},
		{"all failures reported", errors.New("plain"), Want{Is: []error{gsrcore.ErrGSR}, GSR: true, Text: "x"}, 3},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := &recorder{TB: t}
			Check(r, tc.err, tc.want)
			if len(r.errs) != tc.failures {
				t.Errorf("got %d failures %q, want %d", len(r.errs), r.errs, tc.failures)
			}
		})
	}
}

type wrapper struct {
	msg   string
	cause error
}

func (w *wrapper) Error() string        { return w.msg }
func (w *wrapper) Unwrap() error        { return w.cause }
func (w *wrapper) Is(target error) bool { return target == gsrcore.ErrGSR }

func TestCheckWrapper(t *testing.T) {
	good := func(msg string, cause error) error { return &wrapper{msg, cause} }
	noShim := func(msg string, cause error) error { return fmt.Errorf("%s: %w", msg, cause) }
	tests := []struct {
		name     string
		mk       func(string, error) error
		foreign  []error
		failures int
	}{
		{"wrapper keeps the contract", good, []error{gsrcore.ErrMalformedJSON, gsrcore.ErrMalformedProtobuf}, 0},
		{"foreign sentinel that matches", good, []error{gsrcore.ErrMalformedAvro}, 1},
		{"no ErrGSR shim", noShim, nil, 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := &recorder{TB: t}
			CheckWrapper(r, tc.mk, gsrcore.ErrMalformedAvro, tc.foreign...)
			if len(r.errs) != tc.failures {
				t.Errorf("got %d failures %q, want %d", len(r.errs), r.errs, tc.failures)
			}
		})
	}
}
