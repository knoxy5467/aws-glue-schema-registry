package avro

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/errassert"
)

// Each wrapper matches ErrGSR and its own sentinel, wraps its cause, and
// prints the message with the cause when there is one.
func TestAvroSerializer_ErrorWrappers(t *testing.T) {
	cause := errors.New("simulated")
	rows := []struct {
		name     string
		mk       func(msg string, cause error) error
		sentinel error
		foreign  error
		text     string
	}{
		{"serialization", func(m string, c error) error { return &AvroSerializationError{Message: m, Cause: c} },
			ErrSerialization, ErrValidation, "avro serialization error: boom"},
		{"validation", func(m string, c error) error { return &AvroValidationError{Message: m, Cause: c} },
			ErrValidation, ErrSerialization, "avro validation error: boom"},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			errassert.CheckWrapper(t, tc.mk, tc.sentinel, tc.foreign)
			require.Equal(t, tc.text, tc.mk("boom", nil).Error())
			require.Equal(t, tc.text+": simulated", tc.mk("boom", cause).Error())
			require.Nil(t, errors.Unwrap(tc.mk("boom", nil)))
			require.Same(t, cause, errors.Unwrap(tc.mk("boom", cause)))
		})
	}
}
