package avro

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/errassert"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

func TestAvroDeserializationError_Text(t *testing.T) {
	base := fmt.Errorf("base error")
	rows := []struct {
		name       string
		err        *AvroDeserializationError
		wantMsg    string
		wantUnwrap error
		// parts must occur in the text, by name.
		parts map[string]string
	}{
		{"cause", &AvroDeserializationError{Message: "test deserialization error", Cause: base},
			"avro deserialization error: test deserialization error: base error", base,
			map[string]string{"message": "test deserialization error", "cause": "base error"}},
		{"no-cause", &AvroDeserializationError{Message: "no cause error"},
			"avro deserialization error: no cause error", nil, nil},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.wantMsg, tc.err.Error())
			assert.Equal(t, tc.wantUnwrap, tc.err.Unwrap())
			for name, part := range tc.parts {
				t.Run("contains="+name, func(t *testing.T) {
					assert.Contains(t, tc.err.Error(), part)
				})
			}
		})
	}
}

// errors.Is must reach the sentinels of a wrapper through Is and Unwrap.
func TestAvroDeserializationError_Chain(t *testing.T) {
	malformed := &AvroDeserializationError{Message: "decode failure", Cause: fmt.Errorf("%w: simulated", gsrcore.ErrMalformedAvro)}
	bare := &AvroDeserializationError{Message: "anything"}
	rows := []struct {
		name   string
		err    error
		target error
		want   bool
	}{
		{"bare/is=ErrGSR", bare, gsrcore.ErrGSR, true},
		{"bare/is=ErrDeserialization", bare, ErrDeserialization, true},
		{"bare/isnot=ErrMalformedAvro", bare, gsrcore.ErrMalformedAvro, false},
		{"malformed/is=ErrMalformedAvro", malformed, gsrcore.ErrMalformedAvro, true},
		{"malformed/is=ErrGSR", malformed, gsrcore.ErrGSR, true},
		{"malformed/isnot=ErrMalformedJSON", malformed, gsrcore.ErrMalformedJSON, false},
		{"malformed/isnot=ErrMalformedProtobuf", malformed, gsrcore.ErrMalformedProtobuf, false},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, errors.Is(tc.err, tc.target))
		})
	}
}

func TestAvroDeserializationError_WrapperContract(t *testing.T) {
	errassert.CheckWrapper(t, func(msg string, cause error) error {
		return &AvroDeserializationError{Message: msg, Cause: cause}
	}, gsrcore.ErrMalformedAvro, gsrcore.ErrMalformedJSON, gsrcore.ErrMalformedProtobuf)
}

func TestAvroDeserializer_SentinelText(t *testing.T) {
	rows := []struct {
		name string
		err  error
		want string
	}{
		{"ErrInvalidAvroData", ErrInvalidAvroData, "data must be valid AVRO binary"},
		{"ErrNilData", ErrNilData, "avro data cannot be nil"},
		{"ErrDeserialization", ErrDeserialization, "avro deserialization failed"},
		{"ErrInvalidSchema", ErrInvalidSchema, "invalid avro schema"},
		{"ErrDeserializationFailed", ErrDeserializationFailed, "avro deserializer: deserialization failed"},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			assert.NotNil(t, tc.err)
			assert.EqualError(t, tc.err, tc.want)
		})
	}
}
