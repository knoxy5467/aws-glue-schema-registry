package common

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// Each constant is accepted, and prints its exact name. AvroRecordType prints
// SpecificRecord, while the parser wants SPECIFIC_RECORD.
func TestEnumConstants(t *testing.T) {
	rows := []struct {
		name, key string
		value     fmt.Stringer
		want      string
	}{
		{"DataFormat/Unknown", DataFormatTypeKey, DataFormatUnknown, "UNKNOWN"},
		{"DataFormat/Avro", DataFormatTypeKey, DataFormatAvro, "AVRO"},
		{"DataFormat/Json", DataFormatTypeKey, DataFormatJSON, "JSON"},
		{"DataFormat/Protobuf", DataFormatTypeKey, DataFormatProtobuf, "PROTOBUF"},
		{"AvroRecordType/Unknown", AvroRecordTypeKey, AvroRecordTypeUnknown, "Unknown"},
		{"AvroRecordType/Specific", AvroRecordTypeKey, AvroRecordTypeSpecific, "SpecificRecord"},
		{"AvroRecordType/Generic", AvroRecordTypeKey, AvroRecordTypeGeneric, "GenericRecord"},
		{"ProtobufMessageType/Unknown", ProtobufMessageTypeKey, ProtobufMessageTypeUnknown, "Unknown"},
		{"ProtobufMessageType/POJO", ProtobufMessageTypeKey, ProtobufMessageTypePOJO, "POJO"},
		{"ProtobufMessageType/Dynamic", ProtobufMessageTypeKey, ProtobufMessageTypeDynamic, "DYNAMIC_MESSAGE"},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, NewConfiguration(cfg(tc.key, tc.value)).Validate())
			require.Equal(t, tc.want, tc.value.String())
		})
	}
}

// A struct literal can set an enum field directly, and Validate must see it.
func TestConfiguration_ValidateChecksEnumFields(t *testing.T) {
	c := &Configuration{DataFormat: DataFormat(42), AvroRecordType: AvroRecordType(42), ProtobufMessageType: ProtobufMessageType(42)}
	err := c.Validate()
	require.Error(t, err)
	for _, key := range []string{DataFormatTypeKey, AvroRecordTypeKey, ProtobufMessageTypeKey} {
		require.Contains(t, err.Error(), key)
	}
	require.NoError(t, (&Configuration{}).Validate())
}

func TestConfiguration_CloneDoesNotShareTheMap(t *testing.T) {
	c := NewConfiguration(map[string]interface{}{
		DataFormatTypeKey: DataFormatAvro,
		GSRConfigPathKey:  map[string]string{"region": "us-east-1"},
		"nope":            nil,
	})
	clone := c.Clone()
	require.Equal(t, c, clone)

	clone.GsrConfig["region"] = "changed"
	clone.DataFormat = DataFormatJSON
	require.Equal(t, "us-east-1", c.GsrConfig["region"])
	require.Equal(t, DataFormatAvro, c.DataFormat)

	require.Nil(t, (*Configuration)(nil).Clone())
	require.Nil(t, (&Configuration{}).Clone().GsrConfig)
}
