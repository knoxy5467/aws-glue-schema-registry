package avro

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

const twoMiB = 2 << 20

func limitConfig(t *testing.T, gsr map[string]string) *common.Configuration {
	t.Helper()
	cfg := common.NewConfiguration(map[string]interface{}{common.GSRConfigPathKey: gsr})
	require.NoError(t, cfg.Validate())
	return cfg
}

func twoMiBString() []byte {
	return append(zigzag(nil, twoMiB), make([]byte, twoMiB)...)
}

func TestAvroDeserializer_ByteLimitKeyAcceptsTwoMiBString(t *testing.T) {
	d := newDeserializer(t, limitConfig(t, map[string]string{"avroMaxByteSliceSize": "4194304"}))
	for _, typ := range []string{`"bytes"`, `"string"`} {
		got, err := d.Deserialize(twoMiBString(), schemaOf(typ))
		require.NoError(t, err, typ)
		assert.Len(t, got, twoMiB, typ)
	}

	_, err := d.Deserialize(append(zigzag(nil, 4<<20+1), 0), schemaOf(`"string"`))
	assert.ErrorIs(t, err, gsrcore.ErrMalformedAvro, "the raised limit still holds")
}

func TestAvroDeserializer_DefaultByteLimitStillRejectsTwoMiBString(t *testing.T) {
	d := newDeserializer(t, limitConfig(t, nil))
	_, err := d.Deserialize(twoMiBString(), schemaOf(`"string"`))
	assert.ErrorIs(t, err, gsrcore.ErrMalformedAvro)

	d = newDeserializer(t, limitConfig(t, map[string]string{"avroMaxSliceAllocSize": "4194304"}))
	_, err = d.Deserialize(twoMiBString(), schemaOf(`"string"`))
	assert.ErrorIs(t, err, gsrcore.ErrMalformedAvro, "the array key does not raise the byte limit")
}

func TestAvroDeserializer_ArrayLimitKeyApplies(t *testing.T) {
	const schema = `{"type":"array","items":"boolean"}`
	cfg := func(gsr map[string]string) *common.Configuration {
		c := limitConfig(t, gsr)
		c.AvroRecordType = common.AvroRecordTypeSpecific
		c.AvroSpecificType = reflect.TypeOf([]bool{})
		return c
	}
	items := func(n int) []byte {
		return append(append(zigzag(nil, int64(n)), make([]byte, n)...), 0x00)
	}

	raised := newDeserializer(t, cfg(map[string]string{"avroMaxSliceAllocSize": "2097152"}))
	got, err := raised.Deserialize(items(1<<20+1), schemaOf(schema))
	require.NoError(t, err)
	assert.Len(t, *got.(*[]bool), 1<<20+1)

	lowered := newDeserializer(t, cfg(map[string]string{"avroMaxSliceAllocSize": "10"}))
	_, err = lowered.Deserialize(items(11), schemaOf(schema))
	assert.ErrorIs(t, err, gsrcore.ErrMalformedAvro)
	got, err = lowered.Deserialize(items(10), schemaOf(schema))
	require.NoError(t, err)
	assert.Len(t, *got.(*[]bool), 10)

	_, err = newDeserializer(t, cfg(nil)).Deserialize(items(1<<20+1), schemaOf(schema))
	assert.ErrorIs(t, err, gsrcore.ErrMalformedAvro, "the default is unchanged")
}
