package json

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

type car struct {
	Make   string `json:"make"`
	Wheels int    `json:"wheels"`
}

const carPayload = `{"make":"x","wheels":4}`

func classNameConfig(gsr map[string]string, types map[string]reflect.Type) *common.Configuration {
	return common.NewConfiguration(map[string]any{
		common.DataFormatTypeKey: common.DataFormatJSON,
		common.GSRConfigPathKey:  gsr,
		common.JsonClassTypesKey: types,
	})
}

// carConfig turns resolution on with the given allowlist and registers Car.
func carConfig(allowlist string) *common.Configuration {
	return classNameConfig(map[string]string{
		"jsonClassNameResolutionEnabled": "true",
		"jsonClassNameAllowlist":         allowlist,
	}, map[string]reflect.Type{"com.example.Car": reflect.TypeOf(car{})})
}

func schemaWithClassName(className string) *gsrcore.Schema {
	return schemaOf(`{"type":"object","className":"` + className + `"}`)
}

func deserializerFor(t *testing.T, cfg *common.Configuration) *JsonDeserializer {
	t.Helper()
	require.NoError(t, cfg.Validate())
	d, err := NewJsonDeserializer(cfg)
	require.NoError(t, err)
	return d
}

// result is what a className row returns.
type result int

const (
	asString      result = iota // The payload string.
	asCar                       // A pointer to Car holding the payload.
	asNil                       // No value and no error, for a null payload.
	fails                       // A payload that does not fit the type.
	notRegistered               // An allowed className with no registered type.
)

func assertResult(t *testing.T, got any, err error, want result) {
	t.Helper()
	switch want {
	case asString:
		require.NoError(t, err)
		assert.Equal(t, carPayload, got)
	case asCar:
		require.NoError(t, err)
		assert.IsType(t, &car{}, got)
		assert.Equal(t, &car{Make: "x", Wheels: 4}, got)
	case asNil:
		require.NoError(t, err)
		assert.Nil(t, got)
	case notRegistered:
		require.Error(t, err)
		assert.Nil(t, got)
		assert.ErrorIs(t, err, ErrClassTypeNotRegistered)
		assert.ErrorIs(t, err, gsrcore.ErrGSR)
		assert.Contains(t, err.Error(), `className "com.example.Other"`)
	case fails:
		require.Error(t, err)
		assert.Nil(t, got)
		assert.ErrorIs(t, err, ErrDeserializationFailed)
		assert.ErrorIs(t, err, gsrcore.ErrGSR)
		assert.Contains(t, err.Error(), "payload does not fit")
	}
}

// classCall is one Deserialize call on a deserializer that is built for it.
// Every table below fills the fields it varies and leaves the rest at the
// values that make the call decode into Car.
type classCall struct {
	enabled   string // jsonClassNameResolutionEnabled; the key is absent when empty.
	allowlist string
	types     map[string]reflect.Type
	className string // The className of the schema text, when schema is empty.
	schema    string // A schema text that replaces the one built from className.
	payload   string
}

func (c classCall) run(t *testing.T, name string, want result) {
	t.Helper()
	noteDeviation(t, name)
	gsr := map[string]string{"jsonClassNameAllowlist": c.allowlist}
	if c.enabled != "" {
		gsr["jsonClassNameResolutionEnabled"] = c.enabled
	}
	schema := schemaWithClassName(c.className)
	if c.schema != "" {
		schema = schemaOf(c.schema)
	}
	got, err := deserializerFor(t, classNameConfig(gsr, c.types)).Deserialize([]byte(c.payload), schema)
	assertResult(t, got, err, want)
}

// TestJsonDeserializer_ClassName crosses the setting, the allowlist, the
// registered types, the payload and the schema text, one table for each. Every
// row builds its own deserializer.
func TestJsonDeserializer_ClassName(t *testing.T) {
	const class = "com.example.Car"
	carType := reflect.TypeOf(car{})
	only := map[string]reflect.Type{class: carType}
	registered := func(name string) map[string]reflect.Type { return map[string]reflect.Type{name: carType} }

	// The resolution setting, with the class allowed and registered.
	{
		rows := []struct {
			name    string
			enabled string
			want    result
		}{
			{name: "exact/registered-struct", enabled: "true", want: asCar},
			{name: "off/key-absent", enabled: "", want: asString},
			{name: "off/key-false", enabled: "false", want: asString},
			{name: "off/not-a-boolean", enabled: "ture", want: asString},
		}
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				classCall{enabled: r.enabled, allowlist: class, types: only, className: class, payload: carPayload}.
					run(t, r.name, r.want)
			})
		}
	}

	// The allowlist text against the class name, with the class registered.
	{
		rows := []struct {
			name      string
			allowlist string
			className string
			want      result
		}{
			{name: "allowlist/empty", allowlist: "", className: class, want: asString},
			{name: "allowlist/other-class", allowlist: "com.example.Truck", className: class, want: asString},
			{name: "allowlist/other-package", allowlist: "org.example.*", className: class, want: asString},
			{name: "allowlist/prefix-of-class", allowlist: "com.example.Ca", className: class, want: asString},
			{name: "wildcard/direct-member", allowlist: "com.example.*", className: class, want: asCar},
			{name: "wildcard/inner-class", allowlist: "com.example.*", className: "com.example.Car$Engine", want: asCar},
			{name: "wildcard/nested-package", allowlist: "com.example.*", className: "com.example.nested.Car", want: asString},
			{name: "wildcard/sibling-package", allowlist: "com.example.*", className: "com.examples.Car", want: asString},
		}
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				classCall{enabled: "true", allowlist: r.allowlist, types: registered(r.className),
					className: r.className, payload: carPayload}.run(t, r.name, r.want)
			})
		}
	}

	// The Go types that are registered, with the allowlist set to match.
	{
		rows := []struct {
			name      string
			enabled   string
			allowlist string
			className string
			types     map[string]reflect.Type
			want      result
		}{
			{name: "exact/registered-pointer-type", enabled: "TRUE", allowlist: " com.example.Car , ,", className: class,
				types: map[string]reflect.Type{class: reflect.TypeOf(&car{})}, want: asCar},
			{name: "allowed-unregistered", enabled: "true", allowlist: "com.example.*", className: "com.example.Other",
				types: only, want: notRegistered},
		}
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				classCall{enabled: r.enabled, allowlist: r.allowlist, types: r.types,
					className: r.className, payload: carPayload}.run(t, r.name, r.want)
			})
		}
	}

	// The payload text for an allowed, registered class.
	{
		rows := []struct {
			name    string
			payload string
			want    result
		}{
			{name: "mismatch/wrong-field-type", payload: `{"wheels":"four"}`, want: fails},
			{name: "payload-null/registered-struct", payload: `null`, want: asNil},
			{name: "unknown-field", payload: `{"make":"x","wheels":4,"extra":true}`, want: fails},
		}
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				classCall{enabled: "true", allowlist: class, types: only, className: class, payload: r.payload}.
					run(t, r.name, r.want)
			})
		}
	}

	// The schema text, when it carries no usable className.
	{
		rows := []struct {
			name   string
			schema string
			want   result
		}{
			{name: "schema/no-className", schema: `{"type":"object"}`, want: asString},
			{name: "schema/className-not-text", schema: `{"type":"object","className":7}`, want: asString},
			{name: "schema/className-null", schema: `{"type":"object","className":null}`, want: asString},
			{name: "schema/className-empty", schema: `{"type":"object","className":""}`, want: asString},
			{name: "schema/not-an-object", schema: `[1,2]`, want: asString},
		}
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				classCall{enabled: "true", allowlist: "com.example.*", types: only, schema: r.schema, payload: carPayload}.
					run(t, r.name, r.want)
			})
		}
	}
}

// TestJsonDeserializer_ClassNameCache sends 200 distinct schema texts to a
// cache that holds 100. Every call decodes the same, the cache stops at 100
// entries and the oldest text is the one it drops.
func TestJsonDeserializer_ClassNameCache(t *testing.T) {
	d := deserializerFor(t, carConfig("com.example.Car"))
	definition := func(i int) string { return fmt.Sprintf(`{"className":"com.example.Car","n":%d}`, i) }
	for i := 0; i < 200; i++ {
		for call := 0; call < 2; call++ { // The second call reads the cached className.
			got, err := d.Deserialize([]byte(carPayload), schemaOf(definition(i)))
			assertResult(t, got, err, asCar)
		}
	}
	assert.Equal(t, 100, d.classNames.Len())
	assert.False(t, d.classNames.Contains(definition(0)))
	assert.True(t, d.classNames.Contains(definition(199)))
}
