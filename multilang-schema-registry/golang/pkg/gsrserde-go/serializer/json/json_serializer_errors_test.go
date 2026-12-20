package json

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// The two error types print their message and cause, give the cause back
// through Unwrap, and match the sentinels that their documentation names.
// The method grids reach these values only through the methods.
func TestErrorValues(t *testing.T) {
	cause := errors.New("boom")
	tests := []struct {
		name   string
		err    error
		text   string
		unwrap error
		is     []error
		isNot  []error
	}{
		{"type=serialization/cause=none", &JsonSerializationError{Message: "x"},
			"JSON serialization error: x", nil,
			[]error{gsrcore.ErrGSR, ErrSerialization}, []error{ErrValidation, cause}},
		{"type=serialization/cause=set", &JsonSerializationError{Message: "x", Cause: cause},
			"JSON serialization error: x: boom", cause,
			[]error{gsrcore.ErrGSR, ErrSerialization, cause}, []error{ErrValidation}},
		{"type=validation/cause=none", &JsonValidationError{Message: "x"},
			"JSON validation error: x", nil,
			[]error{gsrcore.ErrGSR}, []error{ErrSerialization, ErrValidation, cause}},
		{"type=validation/cause=set", &JsonValidationError{Message: "x", Cause: cause},
			"JSON validation error: x: boom", cause,
			[]error{gsrcore.ErrGSR, cause}, []error{ErrSerialization, ErrValidation}},
		{"type=validation/cause=sentinel", &JsonValidationError{Message: "x", Cause: ErrValidation},
			"JSON validation error: x: JSON validation failed", ErrValidation,
			[]error{gsrcore.ErrGSR, ErrValidation}, []error{ErrSerialization}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.text, tt.err.Error())
			assert.Equal(t, tt.unwrap, errors.Unwrap(tt.err))
			for _, target := range tt.is {
				assert.ErrorIs(t, tt.err, target)
			}
			for _, target := range tt.isNot {
				assert.NotErrorIs(t, tt.err, target)
			}
		})
	}
}
