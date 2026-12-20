package avro

import (
	"reflect"
	"testing"

	hambaavro "github.com/hamba/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

type registryRecordA struct {
	ID int `avro:"id"`
}

type registryRecordB struct {
	ID int `avro:"id"`
}

// SPECIFIC_RECORD decodes into the configured type. The record name in the
// writer schema does not select a type. Java 3.0 has the same rule.
func TestAvroDeserializer_SpecificRecordIgnoresSchemaName(t *testing.T) {
	const writer = `{"type":"record","name":"Other","namespace":"ns","fields":[{"name":"id","type":"int"}]}`
	body := zigzag(nil, 7)

	for _, bound := range []reflect.Type{reflect.TypeOf(registryRecordA{}), reflect.TypeOf(&registryRecordA{})} {
		d := newDeserializer(t, &common.Configuration{
			AvroRecordType:   common.AvroRecordTypeSpecific,
			AvroSpecificType: bound,
		})
		// A host application may register another type under the schema name.
		hambaavro.Register("ns.Other", registryRecordB{})

		got, err := d.Deserialize(body, schemaOf(writer))
		require.NoError(t, err)
		assert.Equal(t, &registryRecordA{ID: 7}, got, "bound type %v", bound)
	}
}

// A registration on hamba's global configuration does not reach this library.
// The decoder uses its own frozen configuration, so union branches are maps.
func TestAvroDeserializer_GenericIgnoresGlobalRegister(t *testing.T) {
	const writer = `["null",{"type":"record","name":"Foo","namespace":"ns","fields":[{"name":"id","type":"int"}]}]`
	hambaavro.Register("ns.Foo", registryRecordA{})

	// Branch 1 of the union, then id = 5.
	body := append(zigzag(nil, 1), zigzag(nil, 5)...)

	d := newDeserializer(t, nil)
	got, err := d.Deserialize(body, schemaOf(writer))
	require.NoError(t, err)
	assert.Equal(t, map[string]interface{}{"ns.Foo": map[string]interface{}{"id": 5}}, got)
	assert.NotEqual(t, registryRecordA{ID: 5}, got)
}
