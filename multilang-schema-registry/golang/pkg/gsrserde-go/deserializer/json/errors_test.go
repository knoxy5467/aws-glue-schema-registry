package json

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// TestJsonDeserializationError_Chain builds each error by hand, with no
// deserializer, so it proves the wrapper alone. The wrapper matches ErrGSR and
// ErrDeserialization. Any other sentinel resolves through the cause.
func TestJsonDeserializationError_Chain(t *testing.T) {
	rows := []struct {
		name      string
		err       *JsonDeserializationError
		malformed bool // The cause wraps ErrMalformedJSON.
		wantText  string
	}{
		{"no-cause", &JsonDeserializationError{Message: "anything"}, false,
			"JSON deserialization error: anything"},
		{"malformed-cause", &JsonDeserializationError{Message: "not valid JSON", Cause: fmt.Errorf("%w: simulated", gsrcore.ErrMalformedJSON)}, true,
			"JSON deserialization error: not valid JSON: AWS Glue Schema Registry error: malformed JSON: simulated"},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			assert.ErrorIs(t, r.err, gsrcore.ErrGSR)
			assert.ErrorIs(t, r.err, ErrDeserialization)
			assert.NotErrorIs(t, r.err, gsrcore.ErrMalformedAvro)
			assert.NotErrorIs(t, r.err, gsrcore.ErrMalformedProtobuf)
			if r.malformed {
				assert.ErrorIs(t, r.err, gsrcore.ErrMalformedJSON)
			} else {
				assert.NotErrorIs(t, r.err, gsrcore.ErrMalformedJSON)
			}
			assert.Equal(t, r.wantText, r.err.Error())
			assert.Equal(t, r.err.Cause, r.err.Unwrap())
		})
	}
}
