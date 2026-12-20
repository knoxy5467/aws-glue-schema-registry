//go:build integration

package clients

import (
	"errors"
	"testing"
)

type fakeCloser struct{ err error }

func (f fakeCloser) Close() error { return f.err }

// TestCloseInto crosses an earlier error with a close error. The result
// keeps the earlier error, adds the close error with its label, and joins the
// two when both are set.
func TestCloseInto(t *testing.T) {
	closeErr := errors.New("flush failed")
	prior := errors.New("write failed")
	tests := []struct {
		name         string
		prior, close error
		// text is the exact error text, or "" when the result must be nil.
		text string
		// is lists the errors that errors.Is must find. same says the
		// result must be the earlier error itself.
		is   []error
		same bool
	}{
		{"prior=nil/close=nil", nil, nil, "", nil, false},
		{"prior=nil/close=set", nil, closeErr, "close writer: flush failed", []error{closeErr}, false},
		{"prior=set/close=nil", prior, nil, "write failed", []error{prior}, true},
		{"prior=set/close=set", prior, closeErr, "write failed\nclose writer: flush failed", []error{prior, closeErr}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.prior
			CloseInto(&err, "close writer", fakeCloser{err: tc.close})
			if tc.text == "" {
				if err != nil {
					t.Fatalf("err = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("err = nil, want %q", tc.text)
			}
			if err.Error() != tc.text {
				t.Errorf("err = %q, want %q", err.Error(), tc.text)
			}
			for _, target := range tc.is {
				if !errors.Is(err, target) {
					t.Errorf("errors.Is(err, %v) = false, want true", target)
				}
			}
			if tc.same && err != tc.prior {
				t.Errorf("err = %v, want the earlier error itself", err)
			}
		})
	}
}
