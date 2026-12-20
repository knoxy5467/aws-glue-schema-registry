package gsrserde

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// customNamingStrategy is the Go form of the Java test class
// CustomNamingStrategy. Java tests inject it through schemaNameGenerationClass.
// In Go the caller passes a value that satisfies the interface.
type customNamingStrategy struct{ Suffix string }

func (c customNamingStrategy) SchemaName(transportName string, _ interface{}, isKey bool) string {
	if isKey {
		return transportName + c.Suffix + "-key"
	}
	return transportName + c.Suffix
}

// The default strategy returns the transport name whatever the data and the
// key flag are, as the default overloads in Java do. A custom strategy plugs
// in through the same interface.
func TestSchemaNameStrategy(t *testing.T) {
	deflt := DefaultSchemaNameStrategy{}
	custom := customNamingStrategy{Suffix: "-value"}
	for _, tc := range []struct {
		name      string
		strategy  SchemaNameStrategy
		transport string
		data      interface{}
		isKey     bool
		want      string
	}{
		{"default/name=my-topic", deflt, "my-topic", nil, false, "my-topic"},
		{"default/name=path-like", deflt, "stream/x/y", nil, false, "stream/x/y"},
		{"default/name=empty", deflt, "", nil, false, ""},
		{"default/data=string", deflt, "topic-1", "payload", false, "topic-1"},
		{"default/data=bytes/key", deflt, "topic-1", []byte("payload"), true, "topic-1"},
		{"default/data=nil/key", deflt, "topic-1", nil, true, "topic-1"},
		{"custom/value", custom, "orders", []byte("payload"), false, "orders-value"},
		{"custom/key", custom, "orders", []byte("payload"), true, "orders-value-key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.strategy.SchemaName(tc.transport, tc.data, tc.isKey))
		})
	}
}
