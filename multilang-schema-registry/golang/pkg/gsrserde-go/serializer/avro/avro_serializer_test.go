package avro

import (
	"bytes"
	"cmp"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/avrotest"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// Test schema definition
const testSchema = `{
	"type": "record",
	"name": "TestRecord",
	"fields": [
		{"name": "message", "type": "string"}
	]
}`

const complexTestSchema = `{
	"type": "record",
	"name": "ComplexTestRecord",
	"fields": [
		{"name": "name", "type": "string"},
		{"name": "age", "type": "int"}
	]
}`

// The text that the Java client registers for testSchema and
// complexTestSchema, written by testdata/javatext/SchemaTextRunner.java.
const (
	testSchemaJava        = `{"type":"record","name":"TestRecord","fields":[{"name":"message","type":"string"}]}`
	complexTestSchemaJava = `{"type":"record","name":"ComplexTestRecord","fields":[{"name":"name","type":"string"},{"name":"age","type":"int"}]}`
)

// createAvroConfig creates a Configuration object for Avro tests
func createAvroConfig() *common.Configuration {
	configMap := make(map[string]interface{})
	configMap[common.DataFormatTypeKey] = common.DataFormatAvro
	return common.NewConfiguration(configMap)
}

func mustNewAvroSerializer(t testing.TB, config *common.Configuration) *AvroSerializer {
	t.Helper()
	return testkit.MustNew(t, NewAvroSerializer, config)
}

// newSerializer gives each table row its own serializer and cache.
func newSerializer(t testing.TB) *AvroSerializer {
	t.Helper()
	return mustNewAvroSerializer(t, createAvroConfig())
}

// Java's validate(String, byte[]) is a no-op, so it accepts these bytes too.
// Java's encodeData has no size check, so Serialize matches it.
const (
	javaValidate = "AvroSerializer.java:156-159: validate(String, byte[]) is a no-op"
	javaEncode   = "AvroSerializer.java:127-137: encodeData has no size check"
)

// knownDeviation maps a cell to why today's outcome differs from the spec.
// The cell asserts today's outcome, so a fix must remove its entry.
var knownDeviation = cells(map[string][]string{
	javaValidate: {
		"Validate/null/append-zero", "Validate/boolean/append-zero", "Validate/int/drop-last",
		"Validate/int/append-zero", "Validate/int/empty", "Validate/long/drop-last",
		"Validate/long/append-zero", "Validate/long/empty", "Validate/string/append-zero",
		"Validate/string/empty", "Validate/bytes/append-zero", "Validate/bytes/empty",
		"Validate/double/append-zero", "Validate/record/append-zero", "Validate/record/empty",
		"Validate/enum/drop-last", "Validate/enum/append-zero", "Validate/enum/empty",
		"Validate/fixed/append-zero", "Validate/union/append-zero", "Validate/union/empty",
		"Validate/array/drop-last", "Validate/array/append-zero", "Validate/array/empty",
	},
	javaEncode: {
		"Serialize/string/limit+1", "Serialize/bytes/limit+1",
	},
})

func cells(byReason map[string][]string) map[string]string {
	out := map[string]string{}
	for reason, names := range byReason {
		for _, name := range names {
			out[name] = reason
		}
	}
	return out
}

// today returns the outcome that the cell asserts: the spec outcome, or its
// opposite for a cell in knownDeviation.
func today(cell string, spec bool) bool {
	_, known := knownDeviation[cell]
	return spec != known
}

// sentinelNames lists the sentinels that requireSentinels tells apart.
var sentinelNames = []struct {
	name string
	err  error
}{
	{"ErrGSR", gsrcore.ErrGSR}, {"ErrSerialization", ErrSerialization}, {"ErrValidation", ErrValidation},
	{"ErrSchemaGeneration", ErrSchemaGeneration}, {"ErrInvalidAvroData", ErrInvalidAvroData},
	{"ErrNilData", ErrNilData}, {"ErrInvalidSchema", ErrInvalidSchema},
}

// requireSentinels checks the whole sentinel set of err: each listed name is
// in the chain and every other name is not.
func requireSentinels(t testing.TB, err error, want ...string) {
	t.Helper()
	require.NotNil(t, err, "want an error")
	for _, s := range sentinelNames {
		if slices.Contains(want, s.name) {
			require.ErrorIs(t, err, s.err, s.name)
		} else {
			require.NotErrorIs(t, err, s.err, s.name)
		}
	}
}

func TestNewAvroSerializer(t *testing.T) {
	config := createAvroConfig()
	serializer := mustNewAvroSerializer(t, config)
	if serializer == nil {
		t.Fatal("NewAvroSerializer() returned nil")
	}

	nilConfig, err := NewAvroSerializer(nil)
	if nilConfig != nil || !errors.Is(err, common.ErrNilConfig) {
		t.Fatalf("NewAvroSerializer(nil) = %v, %v; want nil and ErrNilConfig", nilConfig, err)
	}
}

// Each row is a golden encoding from the Avro specification. Each of the five
// entry points runs as its own leaf. A leaf has its own serializer and record,
// so none reads a cache that another filled. Validate decodes the literal hex,
// not the bytes that Serialize returned.
func TestAvroSerializer_Encode(t *testing.T) {
	type arr2 = [2]byte
	rows := []struct {
		name, schema string
		data         any
		hex          string
		def          string // Java's schema text; empty when it equals the schema
		info         string // the Go type of the data
	}{
		{"hello", testSchema, map[string]any{"message": "Hello, AVRO!"}, "1848656c6c6f2c204156524f21", testSchemaJava, "map[string]interface {}"},
		{"complex", complexTestSchema, map[string]any{"name": "John Doe", "age": 30}, "104a6f686e20446f653c", complexTestSchemaJava, "map[string]interface {}"},
		{"null", `"null"`, nil, "", "", ""},
		{"boolean-true", `"boolean"`, true, "01", "", "bool"},
		{"int-minus-1", `"int"`, -1, "01", "", "int"},
		{"int-64", `"int"`, 64, "8001", "", "int"},
		{"long-300", `"long"`, int64(300), "d804", "", "int64"},
		{"string-abc", `"string"`, "abc", "06616263", "", "string"},
		{"string-empty", `"string"`, "", "00", "", "string"},
		{"bytes-0102", `"bytes"`, []byte{1, 2}, "040102", "", "[]uint8"},
		{"double-3.14", `"double"`, 3.14, "1f85eb51b81e0940", "", "float64"},
		{"enum-B", `{"type":"enum","name":"E","symbols":["A","B"]}`, "B", "02", "", "string"},
		{"fixed-2", `{"type":"fixed","name":"F","size":2}`, arr2{1, 2}, "0102", "", "[2]uint8"},
		{"union-nil", `["null","string"]`, nil, "00", "", ""},
		{"union-x", `["null","string"]`, "x", "020278", "", "string"},
		{"empty-record", `{"type":"record","name":"Empty","fields":[]}`, map[string]any{}, "", "", "map[string]interface {}"},
	}
	for _, tc := range rows {
		wantDef := cmp.Or(tc.def, tc.schema)
		record := func() *AvroRecord { return NewAvroRecord(tc.schema, tc.data) }
		entry := map[string]func(t *testing.T){
			"Serialize": func(t *testing.T) {
				got, err := newSerializer(t).Serialize(record())
				require.NoError(t, err)
				require.NotNil(t, got, "bytes")
				require.Equal(t, tc.hex, hex.EncodeToString(got), "hex")
				require.Len(t, got, len(tc.hex)/2, "length")
			},
			"Validate": func(t *testing.T) {
				golden, err := hex.DecodeString(tc.hex)
				require.NoError(t, err)
				require.NoError(t, newSerializer(t).Validate(tc.schema, golden))
			},
			"ValidateObject": func(t *testing.T) {
				require.Nil(t, newSerializer(t).ValidateObject(record()))
			},
			"GetSchemaDefinition": func(t *testing.T) {
				def, err := newSerializer(t).GetSchemaDefinition(record())
				require.NoError(t, err)
				require.Equal(t, wantDef, def)
			},
			"SetAdditionalSchemaInfo": func(t *testing.T) {
				info := &gsrcore.Schema{}
				require.NoError(t, newSerializer(t).SetAdditionalSchemaInfo(record(), info))
				require.Equal(t, &gsrcore.Schema{SchemaDefinition: wantDef, DataFormat: "AVRO", AdditionalInfo: tc.info}, info)
			},
		}
		for _, name := range []string{"Serialize", "Validate", "ValidateObject", "GetSchemaDefinition", "SetAdditionalSchemaInfo"} {
			t.Run(tc.name+"/"+name, entry[name])
		}
	}
}

type input struct {
	name string
	in   any
	typ  string
}

// badInputs are the inputs that no method accepts. typ is the type that the
// message names, and is empty for a nil input.
var badInputs = []input{
	{"untyped-nil", nil, ""}, {"typed-nil", (*AvroRecord)(nil), ""},
	{"string", "x", "string"}, {"int", 42, "int"}, {"by-value", AvroRecord{}, "avro.AvroRecord"},
}

// Each row is one method on one bad input. The oracle is two hand-written
// lookups: the sentinels and the message of each method, and what each input
// is. A typed nil and an untyped nil are both nil data.
func TestAvroSerializer_MethodByInput(t *testing.T) {
	methods := []struct {
		name, prefix, nilMsg string
		is                   []string
		call                 func(*AvroSerializer, any) error
	}{
		{"Serialize", "avro serialization error", "cannot serialize nil data", []string{"ErrGSR", "ErrSerialization"},
			func(s *AvroSerializer, in any) error { _, err := s.Serialize(in); return err }},
		{"GetSchemaDefinition", "avro serialization error", "cannot get schema from nil data", []string{"ErrGSR", "ErrSerialization", "ErrSchemaGeneration"},
			func(s *AvroSerializer, in any) error { _, err := s.GetSchemaDefinition(in); return err }},
		{"ValidateObject", "avro validation error", "data cannot be nil", []string{"ErrGSR", "ErrValidation"},
			func(s *AvroSerializer, in any) error { return s.ValidateObject(in) }},
		{"SetAdditionalSchemaInfo", "avro serialization error", "data cannot be nil", []string{"ErrGSR", "ErrSerialization"},
			func(s *AvroSerializer, in any) error { return s.SetAdditionalSchemaInfo(in, &gsrcore.Schema{}) }},
	}
	for _, m := range methods {
		for _, in := range badInputs {
			t.Run(m.name+"/"+in.name, func(t *testing.T) {
				err := m.call(newSerializer(t), in.in)
				is, msg := append(slices.Clone(m.is), "ErrNilData"), m.nilMsg
				if in.typ != "" {
					is, msg = append(slices.Clone(m.is), "ErrInvalidAvroData"), "expected *avro.AvroRecord, got "+in.typ
				}
				requireSentinels(t, err, is...)
				require.Contains(t, err.Error(), m.prefix+": "+msg)
			})
		}
	}
}

// With a nil schema, a nil record still wins. Any other input reports the
// missing schema, and is neither nil data nor invalid data.
func TestAvroSerializer_SetAdditionalSchemaInfoNilSchema(t *testing.T) {
	record := input{"record", NewAvroRecord(testSchema, nil), ""}
	for _, in := range append(slices.Clone(badInputs), record) {
		t.Run(in.name, func(t *testing.T) {
			err := newSerializer(t).SetAdditionalSchemaInfo(in.in, nil)
			if in.in == nil {
				requireSentinels(t, err, "ErrGSR", "ErrSerialization", "ErrNilData")
				require.Contains(t, err.Error(), "avro serialization error: data cannot be nil")
				return
			}
			requireSentinels(t, err, "ErrGSR", "ErrSerialization")
			require.Contains(t, err.Error(), "avro serialization error: schema cannot be nil")
		})
	}
}

// The two rejections that no other table owns: a record whose field has the
// wrong type, and Validate without data.
func TestAvroSerializer_Rejects(t *testing.T) {
	rows := []struct {
		name string
		call func(*AvroSerializer) error
		is   []string
		msg  string
	}{
		{"serialize-wrong-field-type", func(s *AvroSerializer) error {
			_, err := s.Serialize(NewAvroRecord(testSchema, map[string]any{"message": 1}))
			return err
		}, []string{"ErrGSR", "ErrSerialization"}, "failed to serialize AVRO data"},
		{"validate-nil-data", func(s *AvroSerializer) error { return s.Validate(testSchema, nil) },
			[]string{"ErrGSR", "ErrValidation", "ErrNilData"}, "data cannot be nil"},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.call(newSerializer(t))
			requireSentinels(t, err, tc.is...)
			require.Contains(t, err.Error(), tc.msg)
		})
	}
}

var avroKinds = []struct{ name, schema string }{
	{"null", `"null"`}, {"boolean", `"boolean"`}, {"int", `"int"`}, {"long", `"long"`},
	{"string", `"string"`}, {"bytes", `"bytes"`}, {"double", `"double"`},
	{"record", avrotest.Rec("R", avrotest.Field("message", avrotest.Prim("string")))},
	{"enum", `{"type":"enum","name":"E","symbols":["A","B"]}`},
	{"fixed", `{"type":"fixed","name":"F","size":2}`},
	{"union", `["null","string"]`},
	{"array", avrotest.Array(avrotest.Prim("int"))},
}

// Validate must accept the bytes of a value and reject bytes that are not one
// value of the schema. The bytes come from hamba/avro, not from Serialize.
// The Avro specification is the oracle. A cell in knownDeviation asserts
// today's outcome instead.
func TestAvroSerializer_ValidateMutations(t *testing.T) {
	mutations := []struct {
		name  string
		apply func([]byte) []byte
		// accepted says whether the specification accepts the result.
		accepted func(encoded []byte) bool
	}{
		{"as-served", func(b []byte) []byte { return b }, func([]byte) bool { return true }},
		{"drop-last", func(b []byte) []byte { return b[:len(b)-1] }, func([]byte) bool { return false }},
		{"append-zero", func(b []byte) []byte { return append(slices.Clone(b), 0) }, func([]byte) bool { return false }},
		{"empty", func([]byte) []byte { return []byte{} }, func(b []byte) bool { return len(b) == 0 }},
	}
	for _, k := range avroKinds {
		encoded := avrotest.Encode(t, k.schema, avrotest.Sample(t, k.schema))
		for _, m := range mutations {
			if m.name == "drop-last" && len(encoded) == 0 {
				continue // an empty encoding has no last byte
			}
			cell := "Validate/" + k.name + "/" + m.name
			t.Run(k.name+"/"+m.name, func(t *testing.T) {
				err := newSerializer(t).Validate(k.schema, m.apply(encoded))
				accepted := today(cell, m.accepted(encoded))
				require.Equal(t, accepted, err == nil, "Validate(%s, %s): %v", k.name, m.name, err)
				if !accepted {
					requireSentinels(t, err, "ErrGSR", "ErrValidation")
				}
			})
		}
	}
}

// Sizes at and over the limit. Each body is written by hand, so the oracle
// does not call the serializer. The limit guards decoding only.
func TestAvroSerializer_ValidateSizeLimits(t *testing.T) {
	const limit = 1 << 20
	sized := func(n int) []byte {
		return append(avrotest.AppendZigzag(nil, int64(n)), bytes.Repeat([]byte{'a'}, n)...)
	}
	arrayOf := func(n int) []byte { return append(avrotest.AppendZigzag(nil, int64(n)), 0) }
	rows := []struct {
		name, schema string
		body         []byte
		data         any    // for Serialize, or nil
		over         bool   // above the limit
		limitName    string // in hamba's error
	}{
		{"string/limit", `"string"`, sized(limit), strings.Repeat("a", limit), false, ""},
		{"string/limit+1", `"string"`, sized(limit + 1), strings.Repeat("a", limit+1), true, "Config.MaxByteSliceSize"},
		{"bytes/limit", `"bytes"`, sized(limit), bytes.Repeat([]byte{'a'}, limit), false, ""},
		{"bytes/limit+1", `"bytes"`, sized(limit + 1), bytes.Repeat([]byte{'a'}, limit+1), true, "Config.MaxByteSliceSize"},
		{"array-of-null/limit", `{"type":"array","items":"null"}`, arrayOf(limit), nil, false, ""},
		{"array-of-null/limit+1", `{"type":"array","items":"null"}`, arrayOf(limit + 1), nil, true, "Config.MaxSliceAllocSize"},
		{"string/huge-prefix", `"string"`, []byte{0x80, 0x80, 0x80, 0x80, 0x08}, nil, true, "Config.MaxByteSliceSize"},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			s := newSerializer(t)
			err := s.Validate(tc.schema, tc.body)
			require.Equal(t, !tc.over, err == nil, "Validate: %v", err)
			if tc.over {
				requireSentinels(t, err, "ErrGSR", "ErrValidation")
				require.Contains(t, err.Error(), tc.limitName)
			}
			if tc.data == nil {
				return
			}
			cell := "Serialize/" + tc.name
			got, err := s.Serialize(NewAvroRecord(tc.schema, tc.data))
			require.Equal(t, today(cell, !tc.over), err == nil, "Serialize: %v", err)
			if err == nil {
				require.Equal(t, tc.body, got, "Serialize: bytes")
			}
		})
	}
}

// Each row is one method on one schema text. A failed parse is never cached.
func TestAvroSerializer_SchemaTextByMethod(t *testing.T) {
	good := avrotest.Encode(t, testSchema, map[string]any{"message": "x"})
	serialize := func(s *AvroSerializer, text string, _ []byte) error {
		_, err := s.Serialize(NewAvroRecord(text, map[string]any{"message": "x"}))
		return err
	}
	validate := func(s *AvroSerializer, text string, data []byte) error { return s.Validate(text, data) }
	object := func(s *AvroSerializer, text string, _ []byte) error {
		return s.ValidateObject(NewAvroRecord(text, nil))
	}
	rows := []struct {
		name, schema string
		call         func(*AvroSerializer, string, []byte) error
		data         []byte
		is           []string // nil means success
		msg          string
		cached       int
	}{
		{"Serialize/valid", testSchema, serialize, nil, nil, "", 1},
		{"Serialize/garbage", "invalid schema", serialize, nil, []string{"ErrGSR", "ErrSerialization"}, "failed to parse AVRO schema", 0},
		{"Serialize/empty", "", serialize, nil, []string{"ErrGSR", "ErrSerialization"}, "avro: unknown type:", 0},
		{"Validate/valid", testSchema, validate, good, nil, "", 1},
		{"Validate/garbage/data", "invalid schema", validate, good, []string{"ErrGSR", "ErrValidation"}, "failed to parse schema definition", 0},
		{"Validate/garbage/zero-byte", "invalid schema", validate, []byte{0}, []string{"ErrGSR", "ErrValidation"}, "failed to parse schema definition", 0},
		{"Validate/garbage/empty-bytes", "not a schema", validate, []byte{}, []string{"ErrGSR", "ErrValidation"}, "failed to parse schema definition", 0},
		{"Validate/empty", "", validate, good, []string{"ErrGSR", "ErrValidation", "ErrInvalidSchema"}, "schema definition cannot be empty", 0},
		{"ValidateObject/valid", testSchema, object, nil, nil, "", 1},
		{"ValidateObject/garbage", "invalid schema", object, nil, []string{"ErrGSR", "ErrValidation"}, "failed to parse AVRO schema", 0},
		{"ValidateObject/empty", "", object, nil, []string{"ErrGSR", "ErrValidation", "ErrInvalidSchema"}, "schema cannot be empty", 0},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			s := newSerializer(t)
			err := tc.call(s, tc.schema, tc.data)
			if tc.is == nil {
				require.NoError(t, err)
			} else {
				requireSentinels(t, err, tc.is...)
				require.Contains(t, err.Error(), tc.msg)
			}
			require.Equal(t, tc.cached, s.schemas.Len(), "cached schemas")
		})
	}
}

// The three methods share one parse cache, and the cache key is the text.
func TestAvroSerializer_SchemaCacheIsShared(t *testing.T) {
	record := NewAvroRecord(testSchema, map[string]any{"message": "x"})
	data := avrotest.Encode(t, testSchema, map[string]any{"message": "x"})
	calls := map[string]func(*AvroSerializer) error{
		"Serialize":      func(s *AvroSerializer) error { _, err := s.Serialize(record); return err },
		"Validate":       func(s *AvroSerializer) error { return s.Validate(testSchema, data) },
		"ValidateObject": func(s *AvroSerializer) error { return s.ValidateObject(record) },
	}
	for warm := range calls {
		t.Run("warmed-by-"+warm, func(t *testing.T) {
			s := newSerializer(t)
			require.NoError(t, calls[warm](s))
			first, err := s.parseSchema(testSchema)
			require.NoError(t, err)
			for name, call := range calls {
				require.NoError(t, call(s), name)
			}
			again, err := s.parseSchema(testSchema)
			require.NoError(t, err)
			require.Same(t, first, again, "the schema is parsed once")
			require.Equal(t, 1, s.schemas.Len())

			_, err = s.parseSchema(testSchema + " ")
			require.NoError(t, err)
			require.Equal(t, 2, s.schemas.Len(), "a whitespace variant is its own entry")
		})
	}
}

// SetAdditionalSchemaInfo overwrites the definition and the data type. It
// keeps a format that is already set.
func TestAvroSerializer_SetAdditionalSchemaInfoOverwrites(t *testing.T) {
	type rec struct{ A string }
	rows := []struct {
		name string
		data any
		info string
	}{
		{"nil", nil, ""},
		{"map", map[string]any{}, "map[string]interface {}"},
		{"struct", rec{}, "avro.rec"},
		{"pointer", &rec{}, "*avro.rec"},
		{"string", "s", "string"},
		{"int", 1, "int"},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			schema := &gsrcore.Schema{SchemaDefinition: "old", AdditionalInfo: "stale", DataFormat: "JSON"}
			require.NoError(t, newSerializer(t).SetAdditionalSchemaInfo(NewAvroRecord(`"string"`, tc.data), schema))
			require.Equal(t, &gsrcore.Schema{SchemaDefinition: `"string"`, AdditionalInfo: tc.info, DataFormat: "JSON"}, schema)
		})
	}
}

// One serializer serves many goroutines. Run it with -race.
func TestAvroSerializer_ConcurrentUse(t *testing.T) {
	s := newSerializer(t)
	record := NewAvroRecord(testSchema, map[string]any{"message": "x"})
	testkit.RunConcurrently(t, 16, func(i int) {
		for range 50 {
			got, err := s.Serialize(record)
			if err != nil {
				t.Errorf("worker %d: Serialize: %v", i, err)
				return
			}
			if err := s.Validate(testSchema, got); err != nil {
				t.Errorf("worker %d: Validate: %v", i, err)
				return
			}
		}
	})
	require.Equal(t, 1, s.schemas.Len())
}

func TestAvroSerializer_SchemaParsedOnce(t *testing.T) {
	s := mustNewAvroSerializer(t, createAvroConfig())
	record := NewAvroRecord(testSchema, map[string]interface{}{"message": "hello"})

	first, err := s.Serialize(record)
	if err != nil {
		t.Fatalf("Serialize() error = %v", err)
	}
	cached, err := s.parseSchema(testSchema)
	if err != nil {
		t.Fatalf("parseSchema() error = %v", err)
	}
	for i := 0; i < 5; i++ {
		got, err := s.Serialize(record)
		if err != nil {
			t.Fatalf("Serialize() error = %v", err)
		}
		if string(got) != string(first) {
			t.Fatalf("Serialize() output changed on call %d", i)
		}
	}
	again, err := s.parseSchema(testSchema)
	if err != nil {
		t.Fatalf("parseSchema() error = %v", err)
	}
	if again != cached {
		t.Error("the schema was parsed again instead of served from the cache")
	}
	if n := s.schemas.Len(); n != 1 {
		t.Errorf("cache holds %d schemas, want 1", n)
	}
}

func TestAvroSerializer_SchemaCacheBounded(t *testing.T) {
	s := mustNewAvroSerializer(t, createAvroConfig())
	for i := 0; i < writerSchemaCacheSize+25; i++ {
		text := fmt.Sprintf(`{"type":"record","name":"R%d","fields":[{"name":"a","type":"string"}]}`, i)
		if _, err := s.Serialize(NewAvroRecord(text, map[string]interface{}{"a": "x"})); err != nil {
			t.Fatalf("Serialize() error = %v", err)
		}
	}
	if n := s.schemas.Len(); n != writerSchemaCacheSize {
		t.Errorf("cache holds %d schemas, want %d", n, writerSchemaCacheSize)
	}
}
