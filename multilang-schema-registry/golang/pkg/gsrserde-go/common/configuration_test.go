package common

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/pairwise"
)

// cfg builds a configuration map from key and value pairs.
func cfg(kv ...any) map[string]any {
	m := map[string]any{}
	for i := 0; i < len(kv); i += 2 {
		m[kv[i].(string)] = kv[i+1]
	}
	return m
}

// gsr builds a GsrConfig map from key and value pairs.
func gsr(kv ...string) map[string]string {
	m := map[string]string{}
	for i := 0; i < len(kv); i += 2 {
		m[kv[i]] = kv[i+1]
	}
	return m
}

// badValues are the values that NewConfiguration cannot apply. Each row
// names the key and the text of its one error. Rows of a group have distinct
// keys, so a group is reported together.
var badValues = []struct {
	name    string
	configs map[string]any
	key     string
	text    string
	group   string
}{
	{"DataFormatType/int", cfg(DataFormatTypeKey, 42), DataFormatTypeKey, "got int, want DataFormat or string", "type"},
	{"avroRecordType/int", cfg(AvroRecordTypeKey, 42), AvroRecordTypeKey, "got int, want AvroRecordType or string", "type"},
	{"avroRecordType/DataFormat", cfg(AvroRecordTypeKey, DataFormatAvro), AvroRecordTypeKey, "got common.DataFormat, want AvroRecordType or string", ""},
	{"protobufMessageDescriptor/string", cfg(ProtobufMessageDescriptorKey, "descriptor"), ProtobufMessageDescriptorKey, "want protoreflect.MessageDescriptor", "type"},
	{"avroSpecificType/string", cfg(AvroSpecificTypeKey, "type"), AvroSpecificTypeKey, "want reflect.Type", "type"},
	{"protobufMessageType/float", cfg(ProtobufMessageTypeKey, 3.5), ProtobufMessageTypeKey, "got float64, want ProtobufMessageType or string", "type"},
	{"protobufPOJOType/string", cfg(ProtobufPOJOTypeKey, "message"), ProtobufPOJOTypeKey, "want proto.Message", "type"},
	{"avroReaderSchema/int", cfg(AvroReaderSchemaKey, 7), AvroReaderSchemaKey, "got int, want string", "type"},
	{"gsrConfigPath/map-of-int", cfg(GSRConfigPathKey, map[string]int{"a": 1}), GSRConfigPathKey, "want map[string]string", "type"},
	{"isKey/string", cfg(IsKeyKey, "true"), IsKeyKey, "got string, want bool", ""},
	{"credentialsProvider/string", cfg(CredentialsProviderKey, "keys"), CredentialsProviderKey, "want aws.CredentialsProvider", ""},
	{"dataFormat/int", cfg(DataFormatKey, 3), DataFormatKey, "got int, want string", ""},
	{"DataFormatType/99", cfg(DataFormatTypeKey, DataFormat(99)), DataFormatTypeKey, "invalid value 99", ""},
	{"DataFormatType/-1", cfg(DataFormatTypeKey, DataFormat(-1)), DataFormatTypeKey, "invalid value -1", ""},
	{"avroRecordType/7", cfg(AvroRecordTypeKey, AvroRecordType(7)), AvroRecordTypeKey, "invalid value 7", ""},
	{"protobufMessageType/7", cfg(ProtobufMessageTypeKey, ProtobufMessageType(7)), ProtobufMessageTypeKey, "invalid value 7", ""},
	{"avroRecordType/specific_record", cfg(AvroRecordTypeKey, "specific_record"), AvroRecordTypeKey, `"specific_record"`, "name"},
	{"protobufMessageType/pojo", cfg(ProtobufMessageTypeKey, "pojo"), ProtobufMessageTypeKey, `"pojo"`, "name"},
	{"gsr/avroRecordType/nope", cfg(GSRConfigPathKey, gsr(AvroRecordTypeKey, "nope")), AvroRecordTypeKey, `"nope"`, ""},
	{"gsr/protobufMessageType/nope", cfg(GSRConfigPathKey, gsr(ProtobufMessageTypeKey, "nope")), ProtobufMessageTypeKey, `"nope"`, ""},
	{"gsr/dataFormat/yaml", cfg(GSRConfigPathKey, gsr(DataFormatKey, "yaml")), DataFormatKey, `"yaml"`, ""},
}

// Each bad value gives exactly one error that names its key, and applies
// nothing.
func TestConfiguration_BadValueReported(t *testing.T) {
	for _, tc := range badValues {
		t.Run(tc.name, func(t *testing.T) {
			c := NewConfiguration(tc.configs)
			err := c.Validate()
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.key)
			require.Contains(t, err.Error(), tc.text)
			require.Equal(t, 1, strings.Count(err.Error(), "configuration key"), "one error")
			require.Equal(t, DataFormatUnknown, c.DataFormat, "an unsupported value is not applied")
			require.Equal(t, AvroRecordTypeUnknown, c.AvroRecordType)
			require.Equal(t, ProtobufMessageTypeUnknown, c.ProtobufMessageType)
		})
	}
}

// The bad values of one group go in one map. Validate reports every key, not
// only the first.
func TestConfiguration_BadValuesReportedTogether(t *testing.T) {
	for _, group := range []string{"type", "name"} {
		t.Run(group, func(t *testing.T) {
			configs := map[string]any{}
			var keys []string
			for _, tc := range badValues {
				if tc.group == group {
					configs[tc.key] = tc.configs[tc.key]
					keys = append(keys, tc.key)
				}
			}
			c := NewConfiguration(configs)
			err := c.Validate()
			require.Error(t, err)
			for _, key := range keys {
				require.Contains(t, err.Error(), key)
			}
			require.Equal(t, DataFormatUnknown, c.DataFormat)
		})
	}
}

// resolved is what a configuration settles on.
type resolved struct {
	DataFormat   DataFormat
	Avro         AvroRecordType
	Protobuf     ProtobufMessageType
	ReaderSchema string
	IsKey        bool
	Credentials  any
}

func TestConfiguration_Resolves(t *testing.T) {
	provider := credentials.NewStaticCredentialsProvider("AKIAIOSFODNN7EXAMPLE", "secret", "")
	rows := []struct {
		name    string
		configs map[string]any
		want    resolved
	}{
		{"typed", cfg(DataFormatTypeKey, DataFormatJSON, AvroRecordTypeKey, AvroRecordTypeSpecific, ProtobufMessageTypeKey, ProtobufMessageTypePOJO),
			resolved{DataFormat: DataFormatJSON, Avro: AvroRecordTypeSpecific, Protobuf: ProtobufMessageTypePOJO}},
		{"strings", cfg(AvroRecordTypeKey, "SPECIFIC_RECORD", ProtobufMessageTypeKey, "POJO"),
			resolved{Avro: AvroRecordTypeSpecific, Protobuf: ProtobufMessageTypePOJO}},
		{"generic-and-dynamic", cfg(AvroRecordTypeKey, "GENERIC_RECORD", ProtobufMessageTypeKey, "DYNAMIC_MESSAGE"),
			resolved{Avro: AvroRecordTypeGeneric, Protobuf: ProtobufMessageTypeDynamic}},
		{"gsr-fallback", cfg(GSRConfigPathKey, gsr(AvroRecordTypeKey, "SPECIFIC_RECORD", ProtobufMessageTypeKey, "POJO")),
			resolved{Avro: AvroRecordTypeSpecific, Protobuf: ProtobufMessageTypePOJO}},
		{"typed-wins-over-gsr", cfg(AvroRecordTypeKey, AvroRecordTypeGeneric, ProtobufMessageTypeKey, ProtobufMessageTypeDynamic,
			GSRConfigPathKey, gsr(AvroRecordTypeKey, "SPECIFIC_RECORD", ProtobufMessageTypeKey, "POJO")),
			resolved{Avro: AvroRecordTypeGeneric, Protobuf: ProtobufMessageTypeDynamic}},
		{"reader-schema-gsr", cfg(GSRConfigPathKey, gsr(AvroReaderSchemaKey, `"string"`)), resolved{ReaderSchema: `"string"`}},
		{"reader-schema-typed-wins", cfg(AvroReaderSchemaKey, `"int"`, GSRConfigPathKey, gsr(AvroReaderSchemaKey, `"string"`)),
			resolved{ReaderSchema: `"int"`}},
		{"format-typed-wins", cfg(DataFormatTypeKey, DataFormatJSON, DataFormatKey, "AVRO", GSRConfigPathKey, gsr(DataFormatKey, "PROTOBUF")),
			resolved{DataFormat: DataFormatJSON}},
		{"is-key", cfg(IsKeyKey, true), resolved{IsKey: true}},
		{"credentials", cfg(CredentialsProviderKey, provider), resolved{Credentials: provider}},
		{"nil-values", cfg(DataFormatTypeKey, nil, AvroSpecificTypeKey, nil, GSRConfigPathKey, nil), resolved{}},
		{"nil-gsr-map", cfg(GSRConfigPathKey, map[string]string(nil)), resolved{}},
		{"nil-map", nil, resolved{}},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			c := NewConfiguration(tc.configs)
			require.NoError(t, c.Validate())
			var creds any
			if c.CredentialsProvider != nil {
				creds = c.CredentialsProvider
			}
			require.Equal(t, tc.want, resolved{c.DataFormat, c.AvroRecordType, c.ProtobufMessageType, c.AvroReaderSchema, c.IsKey, creds})
		})
	}
}

// candidate is one value for one source of a setting. The first source that
// is present decides. Then want is the setting. A bad value leaves it unset
// and reports errKey and errText.
type candidate struct {
	label, errKey, errText string
	val                    any // nil means the source is absent
	want                   int
}

func absent(label string) candidate { return candidate{label: label} }

func empty(label string) candidate { return candidate{label: label, val: ""} }

// emptyName is an empty value that Java reads with valueOf, which throws
// (GlueSchemaRegistryConfiguration.java:287-299).
func emptyName(label, key string) candidate {
	return candidate{label: label, val: "", errKey: key, errText: `""`}
}

func good[T ~int](label string, val any, want T) candidate {
	return candidate{label: label, val: val, want: int(want)}
}

func bad(label string, val any, key, text string) candidate {
	return candidate{label: label, val: val, errKey: key, errText: text}
}

// A setting has its sources in order of precedence. place puts a candidate
// into the typed map or into GsrConfig.
type setting struct {
	name    string
	sources [][]candidate
	place   []func(configs map[string]any, gsrMap map[string]string, val any)
	field   func(*Configuration) int
}

// run checks one pick of one candidate per source.
func (s setting) run(t *testing.T, pick []int) {
	configs, gsrMap := map[string]any{}, map[string]string{}
	var decider candidate
	var labels []string
	for i, j := range pick {
		c := s.sources[i][j]
		labels = append(labels, c.label)
		if c.val != nil {
			s.place[i](configs, gsrMap, c.val)
			if decider.val == nil {
				decider = c
			}
		}
	}
	configs[GSRConfigPathKey] = gsrMap
	name := strings.Join(labels, "/")
	t.Run(name, func(t *testing.T) {
		c := NewConfiguration(configs)
		err := c.Validate()
		if decider.errKey == "" {
			require.NoError(t, err, "a source below the decider is never read")
		} else {
			require.Error(t, err)
			require.Contains(t, err.Error(), decider.errKey)
			require.Contains(t, err.Error(), decider.errText)
		}
		require.Equal(t, decider.want, s.field(c))
	})
}

func typedPlace(key string) func(map[string]any, map[string]string, any) {
	return func(configs map[string]any, _ map[string]string, val any) { configs[key] = val }
}

func gsrPlace(key string) func(map[string]any, map[string]string, any) {
	return func(_ map[string]any, gsrMap map[string]string, val any) { gsrMap[key] = val.(string) }
}

var (
	dataFormatSetting = setting{
		name: "DataFormat",
		sources: [][]candidate{
			{absent("typed-absent"), good("typed-JSON", DataFormatJSON, DataFormatJSON), good("typed-Json", "Json", DataFormatJSON),
				empty("typed-empty"), bad("typed-99", DataFormat(99), DataFormatTypeKey, "invalid value 99"), bad("typed-yaml", "yaml", DataFormatTypeKey, `"yaml"`)},
			{absent("top-absent"), good("top-avro", "avro", DataFormatAvro), empty("top-empty"), bad("top-yaml", "yaml", DataFormatKey, `"yaml"`)},
			{absent("gsr-absent"), good("gsr-PROTOBUF", "PROTOBUF", DataFormatProtobuf), empty("gsr-empty"), bad("gsr-yaml", "yaml", DataFormatKey, `"yaml"`)},
		},
		place: []func(map[string]any, map[string]string, any){typedPlace(DataFormatTypeKey), typedPlace(DataFormatKey), gsrPlace(DataFormatKey)},
		field: func(c *Configuration) int { return int(c.DataFormat) },
	}
	avroSetting = setting{
		name: "AvroRecordType",
		sources: [][]candidate{
			{absent("typed-absent"), good("typed-Specific", AvroRecordTypeSpecific, AvroRecordTypeSpecific), good("typed-GENERIC_RECORD", "GENERIC_RECORD", AvroRecordTypeGeneric),
				emptyName("typed-empty", AvroRecordTypeKey), bad("typed-7", AvroRecordType(7), AvroRecordTypeKey, "invalid value 7"), bad("typed-nope", "nope", AvroRecordTypeKey, `"nope"`)},
			{absent("gsr-absent"), good("gsr-SPECIFIC_RECORD", "SPECIFIC_RECORD", AvroRecordTypeSpecific), emptyName("gsr-empty", AvroRecordTypeKey), bad("gsr-nope", "nope", AvroRecordTypeKey, `"nope"`)},
		},
		place: []func(map[string]any, map[string]string, any){typedPlace(AvroRecordTypeKey), gsrPlace(AvroRecordTypeKey)},
		field: func(c *Configuration) int { return int(c.AvroRecordType) },
	}
	protobufSetting = setting{
		name: "ProtobufMessageType",
		sources: [][]candidate{
			{absent("typed-absent"), good("typed-POJO", ProtobufMessageTypePOJO, ProtobufMessageTypePOJO), good("typed-DYNAMIC_MESSAGE", "DYNAMIC_MESSAGE", ProtobufMessageTypeDynamic),
				emptyName("typed-empty", ProtobufMessageTypeKey), bad("typed-7", ProtobufMessageType(7), ProtobufMessageTypeKey, "invalid value 7"), bad("typed-pojo", "pojo", ProtobufMessageTypeKey, `"pojo"`)},
			{absent("gsr-absent"), good("gsr-POJO", "POJO", ProtobufMessageTypePOJO), emptyName("gsr-empty", ProtobufMessageTypeKey), bad("gsr-nope", "nope", ProtobufMessageTypeKey, `"nope"`)},
		},
		place: []func(map[string]any, map[string]string, any){typedPlace(ProtobufMessageTypeKey), gsrPlace(ProtobufMessageTypeKey)},
		field: func(c *Configuration) int { return int(c.ProtobufMessageType) },
	}
)

// dataFormatRows is the committed all-pairs grid over the sources of the data
// format. A row holds one candidate index for each source: the typed key, the
// top-level dataFormat and the GsrConfig dataFormat. A row, not a count, is
// what the test runs, so a change to the generator cannot move the cells.
var dataFormatRows = [][]int{
	{0, 0, 0}, {0, 1, 1}, {0, 2, 2}, {0, 3, 3},
	{1, 0, 1}, {1, 1, 0}, {1, 2, 3}, {1, 3, 2},
	{2, 0, 2}, {2, 1, 3}, {2, 2, 0}, {2, 3, 1},
	{3, 0, 3}, {3, 1, 2}, {3, 2, 1}, {3, 3, 0},
	{4, 0, 0}, {4, 1, 1}, {4, 2, 2}, {4, 3, 3},
	{5, 0, 0}, {5, 1, 1}, {5, 2, 2}, {5, 3, 3},
}

// The first source that is present decides, even when it is empty or bad.
// The oracle is the chain written in setting.run. The data format has three
// sources and 96 combinations, so it runs as an all-pairs grid. The grid must
// cover every pair of candidates, and its dimensions must match the setting.
func TestConfiguration_DataFormatSourcePrecedence(t *testing.T) {
	dims := []int{6, 4, 4}
	for i, n := range dims {
		require.Len(t, dataFormatSetting.sources[i], n, "candidates of source %d", i)
	}
	require.Empty(t, pairwise.Uncovered(dims, dataFormatRows), "pairs that no row covers")
	for _, pick := range dataFormatRows {
		dataFormatSetting.run(t, pick)
	}
}

// Two sources, 24 combinations each, run in full.
func TestConfiguration_TwoSourcePrecedence(t *testing.T) {
	for _, s := range []setting{avroSetting, protobufSetting} {
		t.Run(s.name, func(t *testing.T) {
			for i := range s.sources[0] {
				for j := range s.sources[1] {
					s.run(t, []int{i, j})
				}
			}
		})
	}
}

// Each value goes in each place in three spellings. The data format ignores
// letter case, as Java does. The record and message types accept only the
// upper-case name.
func TestConfiguration_Spelling(t *testing.T) {
	spellings := []struct {
		name string
		fn   func(string) string
	}{
		{"UPPER", strings.ToUpper}, {"lower", strings.ToLower},
		{"Mixed", func(s string) string { return strings.ToUpper(s[:1]) + strings.ToLower(s[1:]) }},
	}
	rows := []struct {
		s       setting
		anyCase bool
		values  map[string]int
		places  map[string]int // name of the place, and the source index
	}{
		{dataFormatSetting, true, map[string]int{"AVRO": int(DataFormatAvro), "JSON": int(DataFormatJSON), "PROTOBUF": int(DataFormatProtobuf)},
			map[string]int{"typed": 0, "top": 1, "gsr": 2}},
		{avroSetting, false, map[string]int{"GENERIC_RECORD": int(AvroRecordTypeGeneric), "SPECIFIC_RECORD": int(AvroRecordTypeSpecific)},
			map[string]int{"typed": 0, "gsr": 1}},
		{protobufSetting, false, map[string]int{"POJO": int(ProtobufMessageTypePOJO), "DYNAMIC_MESSAGE": int(ProtobufMessageTypeDynamic)},
			map[string]int{"typed": 0, "gsr": 1}},
	}
	for _, r := range rows {
		for value, want := range r.values {
			for place, source := range r.places {
				for _, sp := range spellings {
					t.Run(fmt.Sprintf("%s/%s/%s/%s", r.s.name, value, place, sp.name), func(t *testing.T) {
						configs, gsrMap := map[string]any{}, map[string]string{}
						r.s.place[source](configs, gsrMap, sp.fn(value))
						configs[GSRConfigPathKey] = gsrMap
						c := NewConfiguration(configs)
						if r.anyCase || sp.name == "UPPER" {
							require.NoError(t, c.Validate())
							require.Equal(t, want, r.s.field(c))
							return
						}
						require.ErrorContains(t, c.Validate(), "want one of")
						require.Equal(t, 0, r.s.field(c))
					})
				}
			}
		}
	}
}

// A clone keeps the problems of its original, and does not share them.
func TestConfiguration_CloneKeepsProblems(t *testing.T) {
	rows := []struct {
		name    string
		configs map[string]any
	}{
		{"unsupported-enum", cfg(DataFormatTypeKey, DataFormat(99))},
		{"wrong-type", cfg(IsKeyKey, "x")},
		{"valid", cfg(DataFormatTypeKey, DataFormatAvro)},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			orig := NewConfiguration(tc.configs)
			want := fmt.Sprint(orig.Validate())
			clone := orig.Clone()
			require.Equal(t, want, fmt.Sprint(clone.Validate()))
			clone.problems = nil
			require.Equal(t, want, fmt.Sprint(orig.Validate()), "the clone does not share the problems")
		})
	}
}

func TestConfiguration_ValidValuesApplied(t *testing.T) {
	descriptor := (&wrapperspb.StringValue{}).ProtoReflect().Descriptor()
	pojo := &wrapperspb.StringValue{}
	specific := reflect.TypeOf(struct{ A string }{})
	gsr := map[string]string{"region": "us-east-1"}

	c := NewConfiguration(map[string]interface{}{
		DataFormatTypeKey:            DataFormatProtobuf,
		ProtobufMessageDescriptorKey: descriptor,
		AvroSpecificTypeKey:          specific,
		ProtobufPOJOTypeKey:          pojo,
		AvroReaderSchemaKey:          `"string"`,
		GSRConfigPathKey:             gsr,
	})
	require.NoError(t, c.Validate())
	require.Equal(t, DataFormatProtobuf, c.DataFormat)
	require.Equal(t, descriptor, c.ProtobufMessageDescriptor)
	require.Equal(t, specific, c.AvroSpecificType)
	require.Same(t, pojo, c.ProtobufPOJOMessage)
	require.Equal(t, `"string"`, c.AvroReaderSchema)
	require.Equal(t, gsr, c.GsrConfig)
}

func TestConfiguration_ValidateNilReceiver(t *testing.T) {
	var c *Configuration
	require.ErrorIs(t, c.Validate(), ErrNilConfig)
}

// The Java library resolves classes by name through the Protobuf allowlist key.
// The Go library never does, so the key is accepted and has no effect, which
// keeps a shared Java properties file usable. The JSON className keys are read.
func TestConfiguration_IgnoresJavaOnlyClassResolutionKeys(t *testing.T) {
	base := map[string]string{"registry.name": "r"}
	withKeys := map[string]string{"registry.name": "r", "protobufClassNameAllowlist": "*"}

	build := func(gsr map[string]string, top map[string]interface{}) *Configuration {
		configs := map[string]interface{}{
			DataFormatTypeKey: DataFormatJSON,
			GSRConfigPathKey:  gsr,
		}
		for k, v := range top {
			configs[k] = v
		}
		return NewConfiguration(configs)
	}

	want := build(base, nil)
	got := build(withKeys, nil)
	require.NoError(t, got.Validate())
	require.Equal(t, want.GsrConfig["registry.name"], got.GsrConfig["registry.name"])

	// Every field other than the verbatim string map is unchanged.
	want.GsrConfig, got.GsrConfig = nil, nil
	require.Equal(t, want, got)

	// The JSON keys are read from GsrConfig only. At the top level of the typed
	// map they have no effect.
	topLevel := build(base, map[string]interface{}{
		"jsonClassNameResolutionEnabled": true,
		"jsonClassNameAllowlist":         "com.example.Car",
		"protobufClassNameAllowlist":     "*",
	})
	require.NoError(t, topLevel.Validate())
	require.False(t, topLevel.JsonClassNameResolutionEnabled)
	require.Empty(t, topLevel.JsonClassNameAllowlist)
	topLevel.GsrConfig = nil
	require.Equal(t, want, topLevel)
}

type fixedSecondary struct{}

func (fixedSecondary) Deserialize(string, []byte) (interface{}, error) { return nil, nil }

func TestConfiguration_SecondaryDeserializerApplied(t *testing.T) {
	require.Nil(t, NewConfiguration(nil).SecondaryDeserializer)

	secondary := fixedSecondary{}
	c := NewConfiguration(map[string]interface{}{SecondaryDeserializerKey: secondary})
	require.NoError(t, c.Validate())
	require.Equal(t, secondary, c.SecondaryDeserializer)
	require.Equal(t, secondary, c.Clone().SecondaryDeserializer)
}

func TestConfiguration_SecondaryDeserializerWrongTypeIsProblem(t *testing.T) {
	for _, val := range []interface{}{"com.example.ConfluentDeserializer", 42, struct{}{}} {
		c := NewConfiguration(map[string]interface{}{SecondaryDeserializerKey: val})
		err := c.Validate()
		require.Error(t, err)
		require.Contains(t, err.Error(), SecondaryDeserializerKey)
		require.Nil(t, c.SecondaryDeserializer)
	}
}

// The GsrConfig string form is a Java class name. Go ignores it.
func TestConfiguration_SecondaryDeserializerClassNameInGsrConfigIgnored(t *testing.T) {
	c := NewConfiguration(map[string]interface{}{
		GSRConfigPathKey: map[string]string{SecondaryDeserializerKey: "com.example.ConfluentDeserializer"},
	})
	require.NoError(t, c.Validate())
	require.Nil(t, c.SecondaryDeserializer)
}

type specificA struct{ Name string }

func TestConfiguration_AvroSpecificTypesApplied(t *testing.T) {
	require.Nil(t, NewConfiguration(nil).AvroSpecificTypes)

	types := map[string]reflect.Type{
		"com.example.A": reflect.TypeOf(specificA{}),
		"com.example.B": reflect.TypeOf(&specificA{}),
	}
	c := NewConfiguration(map[string]interface{}{AvroSpecificTypesKey: types})
	require.NoError(t, c.Validate())
	require.Equal(t, types, c.AvroSpecificTypes)

	clone := c.Clone()
	clone.AvroSpecificTypes["com.example.C"] = reflect.TypeOf(specificA{})
	require.NotContains(t, c.AvroSpecificTypes, "com.example.C", "Clone does not share the map")
}

func TestConfiguration_AvroSpecificTypeRejectsNonStruct(t *testing.T) {
	for name, typ := range map[string]reflect.Type{
		"string": reflect.TypeOf(""),
		"map":    reflect.TypeOf(map[string]interface{}{}),
		"ptrInt": reflect.TypeOf(new(int)),
		"nil":    nil,
	} {
		c := NewConfiguration(map[string]interface{}{AvroSpecificTypeKey: typ})
		err := c.Validate()
		if typ == nil {
			// A nil interface is an absent value.
			require.NoError(t, err, name)
			continue
		}
		require.Error(t, err, name)
		require.ErrorContains(t, err, AvroSpecificTypeKey, name)
		require.Nil(t, c.AvroSpecificType, name)
	}
	for name, typ := range map[string]reflect.Type{
		"struct": reflect.TypeOf(specificA{}),
		"ptr":    reflect.TypeOf(&specificA{}),
	} {
		c := NewConfiguration(map[string]interface{}{AvroSpecificTypeKey: typ})
		require.NoError(t, c.Validate(), name)
		require.Equal(t, typ, c.AvroSpecificType, name)
	}
}

func TestConfiguration_AvroSpecificTypesRejectsNonStruct(t *testing.T) {
	c := NewConfiguration(map[string]interface{}{
		AvroSpecificTypesKey: map[string]reflect.Type{
			"com.example.Good":    reflect.TypeOf(specificA{}),
			"com.example.String":  reflect.TypeOf(""),
			"com.example.Map":     reflect.TypeOf(map[string]interface{}{}),
			"com.example.Nil":     nil,
			"com.example.PtrInt":  reflect.TypeOf(new(int)),
			"com.example.PtrGood": reflect.TypeOf(&specificA{}),
		},
	})
	err := c.Validate()
	require.Error(t, err)
	for _, name := range []string{"com.example.String", "com.example.Map", "com.example.Nil", "com.example.PtrInt"} {
		require.Contains(t, err.Error(), name)
	}
	require.NotContains(t, err.Error(), "com.example.Good")
	require.Len(t, c.AvroSpecificTypes, 2)

	c = NewConfiguration(map[string]interface{}{AvroSpecificTypesKey: "types"})
	require.Error(t, c.Validate())
	require.Contains(t, c.Validate().Error(), AvroSpecificTypesKey)
}

type jsonCar struct{ Make string }

func TestConfiguration_JsonClassTypes(t *testing.T) {
	require.Nil(t, NewConfiguration(nil).JsonClassTypes)
	require.False(t, NewConfiguration(nil).JsonClassNameResolutionEnabled)
	require.Empty(t, NewConfiguration(nil).JsonClassNameAllowlist)

	types := map[string]reflect.Type{"com.example.Car": reflect.TypeOf(jsonCar{})}
	c := NewConfiguration(map[string]interface{}{
		JsonClassTypesKey: types,
		GSRConfigPathKey: map[string]string{
			"jsonClassNameResolutionEnabled": "True",
			"jsonClassNameAllowlist":         " com.example.Car, org.example.* ,,",
		},
	})
	require.NoError(t, c.Validate())
	require.Equal(t, types, c.JsonClassTypes)
	require.True(t, c.JsonClassNameResolutionEnabled)
	require.Equal(t, []string{"com.example.Car", "org.example.*"}, c.JsonClassNameAllowlist)

	clone := c.Clone()
	clone.JsonClassTypes["x"] = reflect.TypeOf(0)
	clone.JsonClassNameAllowlist[0] = "changed"
	require.NotContains(t, c.JsonClassTypes, "x")
	require.Equal(t, "com.example.Car", c.JsonClassNameAllowlist[0])

	for value, want := range map[string]bool{"true": true, "TRUE": true, "false": false, "yes": false, "": false} {
		c := NewConfiguration(map[string]interface{}{GSRConfigPathKey: map[string]string{"jsonClassNameResolutionEnabled": value}})
		require.Equal(t, want, c.JsonClassNameResolutionEnabled, value)
	}
}

func TestConfiguration_JsonClassTypesProblems(t *testing.T) {
	c := NewConfiguration(map[string]interface{}{JsonClassTypesKey: map[string]reflect.Type{"a.B": nil}})
	require.ErrorContains(t, c.Validate(), "a.B")

	c = NewConfiguration(map[string]interface{}{JsonClassTypesKey: "types"})
	require.ErrorContains(t, c.Validate(), JsonClassTypesKey)

	// Java refuses a bare wildcard, because it would allow every class.
	for _, allowlist := range []string{"*", ".*", "com.example.Car, *"} {
		c := NewConfiguration(map[string]interface{}{GSRConfigPathKey: map[string]string{"jsonClassNameAllowlist": allowlist}})
		require.ErrorContains(t, c.Validate(), "bare wildcard", allowlist)
	}
}

func TestConfiguration_JsonClassNameAllowed(t *testing.T) {
	allow := func(allowlist, name string) bool {
		c := NewConfiguration(map[string]interface{}{GSRConfigPathKey: map[string]string{"jsonClassNameAllowlist": allowlist}})
		require.NoError(t, c.Validate())
		return c.JsonClassNameAllowed(name)
	}
	require.True(t, allow("a.B", "a.B"))
	require.False(t, allow("a.B", "a.BC"))
	require.False(t, allow("", "a.B"), "an empty allowlist allows nothing")
	require.False(t, allow("a.B", ""))
	require.True(t, allow("a.*", "a.B"))
	require.True(t, allow("a.*", "a.B$Inner"))
	require.False(t, allow("a.*", "a.b.C"), "a package entry does not reach a nested package")
	require.False(t, allow("a.*", "ab.C"))
	require.False(t, allow("a.*", "a."))
	require.True(t, allow("x.Y, a.*", "a.B"))
}

func TestConfiguration_ProtobufTypeResolution(t *testing.T) {
	require.Nil(t, NewConfiguration(nil).ProtobufTypeResolver)
	require.Empty(t, NewConfiguration(nil).ProtobufMessageAllowlist)
	require.True(t, NewConfiguration(nil).ProtobufMessageAllowed("any.Message"), "no allowlist allows every name")

	types := &protoregistry.Types{}
	c := NewConfiguration(map[string]interface{}{
		ProtobufTypeResolverKey: types,
		GSRConfigPathKey:        map[string]string{"protobufMessageAllowlist": " a.B, c.* ,,"},
	})
	require.NoError(t, c.Validate())
	require.Same(t, types, c.ProtobufTypeResolver)
	require.Equal(t, []string{"a.B", "c.*"}, c.ProtobufMessageAllowlist)
	require.True(t, c.ProtobufMessageAllowed("a.B"))
	require.True(t, c.ProtobufMessageAllowed("c.D"))
	require.False(t, c.ProtobufMessageAllowed("c.d.E"))
	require.False(t, c.ProtobufMessageAllowed("a.BC"))
	require.False(t, c.ProtobufMessageAllowed(""))

	clone := c.Clone()
	clone.ProtobufMessageAllowlist[0] = "changed"
	require.Equal(t, "a.B", c.ProtobufMessageAllowlist[0])
}

func TestConfiguration_ProtobufTypeResolutionProblems(t *testing.T) {
	c := NewConfiguration(map[string]interface{}{ProtobufTypeResolverKey: "resolver"})
	require.ErrorContains(t, c.Validate(), ProtobufTypeResolverKey)

	for _, allowlist := range []string{"*", ".*", "a.B, *"} {
		c := NewConfiguration(map[string]interface{}{GSRConfigPathKey: map[string]string{"protobufMessageAllowlist": allowlist}})
		require.ErrorContains(t, c.Validate(), "bare wildcard", allowlist)
	}
}

func TestConfiguration_AvroLimits(t *testing.T) {
	c := NewConfiguration(nil)
	require.NoError(t, c.Validate())
	require.Zero(t, c.AvroMaxByteSliceSize)
	require.Zero(t, c.AvroMaxSliceAllocSize)

	c = NewConfiguration(map[string]interface{}{GSRConfigPathKey: map[string]string{
		"avroMaxByteSliceSize":  "4194304",
		"avroMaxSliceAllocSize": "2000000",
	}})
	require.NoError(t, c.Validate())
	require.Equal(t, 4194304, c.AvroMaxByteSliceSize)
	require.Equal(t, 2000000, c.AvroMaxSliceAllocSize)
	require.Equal(t, 4194304, c.Clone().AvroMaxByteSliceSize)
}

func TestConfiguration_AvroLimitsInvalid(t *testing.T) {
	for _, key := range []string{"avroMaxByteSliceSize", "avroMaxSliceAllocSize"} {
		for _, value := range []string{"", "0", "-5", "many", "1.5"} {
			c := NewConfiguration(map[string]interface{}{GSRConfigPathKey: map[string]string{key: value}})
			err := c.Validate()
			require.ErrorIs(t, err, ErrInvalidAvroLimit, key+"="+value)
			require.ErrorContains(t, err, key)
		}
	}
}
