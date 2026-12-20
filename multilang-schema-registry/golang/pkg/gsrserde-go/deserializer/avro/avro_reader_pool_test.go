package avro

import (
	"errors"
	"fmt"
	"io"
	"reflect"
	"testing"

	hambaavro "github.com/hamba/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/avrotest"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// poolSchema is the writer schema of the reader pool tests. A body cut inside
// the string ends early.
const poolSchema = `{"type":"record","name":"PoolRecord","fields":[{"name":"id","type":"int"},{"name":"value","type":"string"}]}`

// poolRecord is the typed target of the reader pool tests.
type poolRecord struct {
	ID    int    `avro:"id"`
	Value string `avro:"value"`
}

// poolBodies returns a good body for id and the same body cut by one byte.
func poolBodies(t testing.TB, id int) (good, short []byte) {
	t.Helper()
	good = avrotest.Encode(t, poolSchema, map[string]interface{}{"id": id, "value": fmt.Sprintf("value-%d", id)})
	return good, good[:len(good)-1]
}

// poolWant is the decoded value of the good body for id.
func poolWant(id int, typed bool) interface{} {
	if typed {
		return &poolRecord{ID: id, Value: fmt.Sprintf("value-%d", id)}
	}
	return map[string]interface{}{"id": id, "value": fmt.Sprintf("value-%d", id)}
}

// malformed is the error chain of a body that ends early. The cut string
// leaves io.ErrUnexpectedEOF on the Reader.
var malformed = errWant{
	is:  []error{gsrcore.ErrMalformedAvro, ErrDeserializationFailed, ErrInvalidAvroData, ErrDeserialization, io.ErrUnexpectedEOF},
	gsr: true,
	as:  true,
}

func poolConfig(typed bool) *common.Configuration {
	cfg := &common.Configuration{}
	if typed {
		cfg.AvroRecordType = common.AvroRecordTypeSpecific
		cfg.AvroSpecificType = reflect.TypeOf(poolRecord{})
	}
	return cfg
}

// Each row runs its steps in order on one deserializer, so its Readers are
// reused across the steps. A short body fails after a good decode, and a
// good body decodes after a failure, with its own value.
func TestAvroDeserializer_ReaderReuse(t *testing.T) {
	type step struct {
		id    int
		short bool
	}
	rows := []struct {
		name  string
		steps []step
	}{
		{"good-then-short", []step{{1, false}, {1, true}}},
		{"good-then-short-of-other-body", []step{{1, false}, {2, true}}},
		{"short-then-good", []step{{1, true}, {1, false}}},
		{"short-then-good-of-other-body", []step{{1, true}, {2, false}}},
		{"short-twice-then-good", []step{{1, true}, {2, true}, {3, false}}},
		{"alternating", []step{{1, false}, {2, true}, {3, false}, {4, true}, {5, false}}},
	}
	for _, typed := range []bool{false, true} {
		for _, tc := range rows {
			t.Run(fmt.Sprintf("typed=%t/%s", typed, tc.name), func(t *testing.T) {
				d := newDeserializer(t, poolConfig(typed))
				for i, s := range tc.steps {
					good, short := poolBodies(t, s.id)
					body := good
					if s.short {
						body = short
					}
					got, err := d.Deserialize(body, schemaOf(poolSchema))
					if s.short {
						assertErr(t, err, malformed)
						assert.Nil(t, got, "step %d", i)
						continue
					}
					require.NoError(t, err, "step %d: an earlier error must not carry into this call", i)
					assert.Equal(t, poolWant(s.id, typed), got, "step %d", i)
				}
			})
		}
	}
}

// clearReader leaves a Reader with no payload and no error, whatever state
// the decode left behind.
func TestClearReader(t *testing.T) {
	good, short := poolBodies(t, 7)
	rows := []struct {
		name string
		body []byte
		// readErr is the error the decode leaves on the Reader.
		readErr error
	}{
		{"after-good-body", good, nil},
		{"after-short-body", short, io.ErrUnexpectedEOF},
		{"after-good-body-with-trailing-bytes", append(append([]byte{}, good...), 0x02), nil},
	}
	schema := hambaavro.MustParse(poolSchema)
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			r := hambaavro.NewReader(nil, 0, hambaavro.WithReaderConfig(defaultCodec))
			r.Reset(tc.body)
			var v interface{}
			r.ReadVal(schema, &v)
			if tc.readErr == nil {
				require.NoError(t, r.Error)
			} else {
				require.ErrorIs(t, r.Error, tc.readErr)
			}

			clearReader(r)

			require.NoError(t, r.Error, "the error is cleared")
			// An empty Reader reports io.EOF on the first read. A Reader that
			// still held the payload would return its next byte.
			assert.Zero(t, r.Peek())
			assert.True(t, errors.Is(r.Error, io.EOF), "no payload is left: %v", r.Error)
		})
	}
}

// Workers share one deserializer and decode good and short bodies in turn.
// Run with -race. Each call sees only its own body and its own error.
func TestAvroDeserializer_ReaderReuseConcurrent(t *testing.T) {
	const workers, iterations = 16, 50
	for _, typed := range []bool{false, true} {
		t.Run(fmt.Sprintf("typed=%t", typed), func(t *testing.T) {
			d := newDeserializer(t, poolConfig(typed))
			type body struct{ good, short []byte }
			bodies := make([]body, workers)
			for i := range bodies {
				bodies[i].good, bodies[i].short = poolBodies(t, i)
			}
			failures := make([]string, workers)
			testkit.RunConcurrently(t, workers, func(w int) {
				for n := 0; n < iterations; n++ {
					// Even workers start with a short body and odd workers
					// with a good one, so both kinds run at the same time.
					short := (w+n)%2 == 0
					in := bodies[w].good
					if short {
						in = bodies[w].short
					}
					got, err := d.Deserialize(in, schemaOf(poolSchema))
					switch {
					case short && (!errors.Is(err, gsrcore.ErrMalformedAvro) || !errors.Is(err, io.ErrUnexpectedEOF) || got != nil):
						failures[w] = fmt.Sprintf("iteration %d: short body gave %v, %v", n, got, err)
						return
					case !short && err != nil:
						failures[w] = fmt.Sprintf("iteration %d: good body failed: %v", n, err)
						return
					case !short && !reflect.DeepEqual(got, poolWant(w, typed)):
						failures[w] = fmt.Sprintf("iteration %d: good body gave %v", n, got)
						return
					}
				}
			})
			for w, f := range failures {
				assert.Empty(t, f, "worker %d", w)
			}
		})
	}
}
