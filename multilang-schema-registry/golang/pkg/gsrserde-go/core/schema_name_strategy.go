package gsrserde

// SchemaNameStrategy is the Go form of Java AWSSchemaNamingStrategy. Callers
// inject it, as Go cannot load the schemaNameGenerationClass by name.
type SchemaNameStrategy interface {
	// SchemaName returns the schema name for a transport name, such as a
	// Kafka topic, and the value passed to Serialize.
	SchemaName(transportName string, data interface{}, isKey bool) string
}

// DefaultSchemaNameStrategy mirrors Java's AWSSchemaNamingStrategyDefaultImpl
// and is the only impl shipped in core/. It returns the transportName
// verbatim — callers that need anything else implement SchemaNameStrategy
// themselves.
type DefaultSchemaNameStrategy struct{}

func (DefaultSchemaNameStrategy) SchemaName(transportName string, _ interface{}, _ bool) string {
	return transportName
}

// Compile-time check that DefaultSchemaNameStrategy satisfies the interface.
var _ SchemaNameStrategy = DefaultSchemaNameStrategy{}
