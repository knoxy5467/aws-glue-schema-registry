package protobuf

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/errassert"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

func TestProtobufDeserializationError_Wrapper(t *testing.T) {
	mk := func(msg string, cause error) error { return &ProtobufDeserializationError{Message: msg, Cause: cause} }
	errassert.CheckWrapper(t, mk, gsrcore.ErrMalformedProtobuf, gsrcore.ErrMalformedJSON, gsrcore.ErrMalformedAvro)
}

func TestProtobufDeserializationError_Chain(t *testing.T) {
	cause := fmt.Errorf("%w: simulated", gsrcore.ErrMalformedProtobuf)
	rows := []struct {
		name  string
		err   error
		match error
		want  bool
	}{
		{"cause=none/target=ErrGSR", &ProtobufDeserializationError{Message: "anything"}, gsrcore.ErrGSR, true},
		{"cause=malformed/target=ErrMalformedProtobuf", &ProtobufDeserializationError{Cause: cause}, gsrcore.ErrMalformedProtobuf, true},
		{"cause=malformed/target=ErrGSR", &ProtobufDeserializationError{Cause: cause}, gsrcore.ErrGSR, true},
		{"cause=malformed/target=ErrMalformedJSON", &ProtobufDeserializationError{Cause: cause}, gsrcore.ErrMalformedJSON, false},
		{"cause=malformed/target=ErrMalformedAvro", &ProtobufDeserializationError{Cause: cause}, gsrcore.ErrMalformedAvro, false},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			assert.Equal(t, row.want, errors.Is(row.err, row.match))
		})
	}
}
