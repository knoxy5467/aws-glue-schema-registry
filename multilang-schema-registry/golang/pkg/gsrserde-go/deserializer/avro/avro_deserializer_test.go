package avro

import (
	"fmt"
	"reflect"
	"testing"

	hambaavro "github.com/hamba/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/avrotest"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
)

// knownDeviation lists the cells whose strict expectation fails today. Each
// cell asserts today's outcome. A change that makes the strict expectation
// hold fails the cell, and that change removes the entry.
var knownDeviation = map[string]string{
	"TestAvroDeserializer_EntryGrid/schema=string/data=trailing-bytes": trailingBytes,
	"TestAvroDeserializer_EntryGrid/schema=record/data=trailing-bytes": trailingBytes,
	"TestAvroDeserializer_EntryGrid/schema=null/data=trailing-bytes":   trailingBytes,
	"TestAvroDeserializer_EntryGrid/schema=null/data=malformed-varint": trailingBytes,
}

// trailingBytes: the Java client also ignores bytes after the first datum
// (AvroDeserializer.java:96).
const trailingBytes = "bytes after the first value are ignored, as the Java client ignores them"

// pinnedCell reports whether the running subtest has a knownDeviation entry.
func pinnedCell(t *testing.T) bool {
	t.Helper()
	_, ok := knownDeviation[t.Name()]
	return ok
}

// createAvroConfig creates a Configuration object for AVRO tests
func createAvroConfig() *common.Configuration {
	configMap := make(map[string]interface{})
	configMap[common.DataFormatTypeKey] = common.DataFormatAvro
	return common.NewConfiguration(configMap)
}

// createAvroData creates AVRO binary data for testing
func createAvroData(schema, data interface{}) ([]byte, error) {
	avroSchema, err := hambaavro.Parse(schema.(string))
	if err != nil {
		return nil, err
	}
	return hambaavro.Marshal(avroSchema, data)
}

// errWant is the expected shape of a failed decode.
type errWant struct {
	is, isNot []error
	// gsr requires the umbrella error of the library.
	gsr  bool
	text string
	// as requires the *AvroDeserializationError wrapper with a cause.
	as bool
}

func assertErr(t *testing.T, err error, w errWant) {
	t.Helper()
	require.Error(t, err)
	for _, target := range w.is {
		assert.ErrorIs(t, err, target)
	}
	for _, target := range w.isNot {
		assert.NotErrorIs(t, err, target)
	}
	if w.gsr {
		assert.ErrorIs(t, err, gsrcore.ErrGSR)
	}
	if w.text != "" {
		assert.Contains(t, err.Error(), w.text)
	}
	if w.as {
		var typed *AvroDeserializationError
		require.ErrorAs(t, err, &typed)
		assert.NotNil(t, typed.Cause, "the underlying error stays for diagnostics")
	}
}

// refDecode decodes body with hamba into a generic value. It is the oracle
// for rows that expect a successful decode.
func refDecode(t *testing.T, def string, body []byte) interface{} {
	t.Helper()
	var want interface{}
	require.NoError(t, hambaUnmarshal(def, body, &want))
	return want
}

func TestNewAvroDeserializer(t *testing.T) {
	t.Run("ValidConfiguration", func(t *testing.T) {
		config := createAvroConfig()
		deserializer, err := NewAvroDeserializer(config)
		assert.Nil(t, err, "err should be nil")
		assert.NotNil(t, deserializer, "NewAvroDeserializer should return a non-nil deserializer")
		assert.Equal(t, config, deserializer.config)
	})

	t.Run("NilConfiguration", func(t *testing.T) {
		deserializer, err := NewAvroDeserializer(nil)
		assert.Nil(t, deserializer, "deserializer should be nil")
		assert.EqualError(t, err, common.ErrNilConfig.Error())
	})
}

// entrySchema is one schema row of the entry grid.
type entrySchema struct {
	name string
	def  string
	// kind is "valid", "empty" or "unparsable".
	kind string
	// zero marks a valid schema whose values take no bytes.
	zero bool
	// wantIs is an extra sentinel of the parse failure.
	wantIs error
}

var entrySchemas = []entrySchema{
	{name: "string", def: `"string"`, kind: "valid"},
	{name: "record", def: `{"type":"record","name":"User","fields":[{"name":"name","type":"string"},{"name":"age","type":"int"}]}`, kind: "valid"},
	{name: "null", def: `"null"`, kind: "valid", zero: true},
	{name: "empty", def: ``, kind: "empty"},
	{name: "truncated-json", def: `{"type": "string", "invalid":}`, kind: "unparsable"},
	{name: "invalid-type", def: `{"type":"invalid"}`, kind: "unparsable"},
	{name: "record-no-fields", def: `{"type":"record","name":"Test"}`, kind: "unparsable"},
	{name: "zero-width-array", def: `{"type":"array","items":"null"}`, kind: "unparsable", wantIs: ErrZeroWidthArrayItems},
}

// outcome gives the check order of Deserialize. It checks the definition
// first, then the empty body unless the schema is zero-width, then the
// decode. A zero-width schema reads no byte. Extra bytes after a value
// are left unread.
func (s entrySchema) outcome(class string, body []byte) string {
	switch {
	case s.kind == "empty":
		return "schema-empty"
	case s.kind == "unparsable":
		return "parse-failure"
	case len(body) == 0 && s.zero:
		return "ok"
	case len(body) == 0:
		return "empty-body"
	case class == "trailing-bytes", class == "malformed-varint" && s.zero:
		return "trailing-bytes"
	case class == "valid":
		return "ok"
	}
	return "malformed"
}

func TestAvroDeserializer_EntryGrid(t *testing.T) {
	for _, s := range entrySchemas {
		valid := []byte{0x02, 'x'}
		if s.kind == "valid" {
			valid = avrotest.Encode(t, s.def, avrotest.Sample(t, s.def))
		}
		bodies := []struct {
			class string
			body  []byte
		}{
			{"nil", nil},
			{"empty", []byte{}},
			{"valid", valid},
			{"malformed-varint", []byte{0xFE, 0xFF, 0xFF, 0xFF, 0x0F}},
			{"trailing-bytes", append(append([]byte{}, valid...), 0x7F, 0x7F)},
		}
		if len(valid) > 0 {
			bodies = append(bodies, struct {
				class string
				body  []byte
			}{"truncated", valid[:len(valid)-1]})
		}
		for _, b := range bodies {
			t.Run("schema="+s.name+"/data="+b.class, func(t *testing.T) {
				d := newDeserializer(t, nil)
				got, err := d.Deserialize(b.body, schemaOf(s.def))
				want := s.outcome(b.class, b.body)
				pinned := pinnedCell(t)
				require.Equal(t, want == "trailing-bytes", pinned, "%s: a pinned cell needs a knownDeviation entry and no other cell has one", t.Name())
				switch want {
				case "ok", "trailing-bytes":
					require.NoError(t, err, "%s: %s", t.Name(), want)
					assert.Equal(t, refDecode(t, s.def, valid), got, t.Name())
					return
				case "schema-empty":
					assertErr(t, err, errWant{is: []error{ErrInvalidSchema}, gsr: true, text: "schema definition cannot be empty"})
				case "parse-failure":
					assertErr(t, err, errWant{is: []error{ErrDeserialization}, gsr: true, text: "failed to parse AVRO schema"})
					if s.wantIs != nil {
						assert.ErrorIs(t, err, s.wantIs, t.Name())
					}
				case "empty-body":
					assertErr(t, err, errWant{is: []error{ErrNilData}, gsr: true, text: "cannot deserialize empty data"})
				case "malformed":
					assertErr(t, err, errWant{
						is:  []error{ErrDeserialization, ErrDeserializationFailed, ErrInvalidAvroData, gsrcore.ErrMalformedAvro},
						gsr: true,
						as:  true,
					})
				}
				assert.Nil(t, got, "%s: no result with an error", t.Name())
			})
		}
	}
}

func TestAvroDeserializer_NilSchema(t *testing.T) {
	got, err := newDeserializer(t, nil).Deserialize([]byte{0x02, 'x'}, nil)
	assertErr(t, err, errWant{is: []error{ErrInvalidSchema}, gsr: true, text: "schema cannot be nil"})
	assert.Nil(t, got)
}

// concurrentRecord is the typed target of the concurrency rows.
type concurrentRecord struct {
	ID    int    `avro:"id"`
	Value string `avro:"value"`
}

func TestAvroDeserializer_ConcurrentAccess(t *testing.T) {
	const writer = `{"type":"record","name":"ConcurrentTest","fields":[{"name":"id","type":"int"},{"name":"value","type":"string"}]}`
	const reader = `{"type":"record","name":"ConcurrentTest","fields":[{"name":"id","type":"long"},{"name":"value","type":"string"}]}`
	const workers = 10
	rows := []struct {
		name   string
		reader string
		typed  bool
	}{
		{"reader=none/target=generic", "", false},
		{"reader=none/target=typed", "", true},
		{"reader=promotion/target=generic", reader, false},
		{"reader=promotion/target=typed", reader, true},
	}
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &common.Configuration{AvroReaderSchema: tc.reader}
			if tc.typed {
				cfg.AvroRecordType = common.AvroRecordTypeSpecific
				cfg.AvroSpecificType = reflect.TypeOf(concurrentRecord{})
			}
			d := newDeserializer(t, cfg)
			bodies := make([][]byte, workers)
			for i := range bodies {
				bodies[i] = avrotest.Encode(t, writer, map[string]interface{}{"id": i, "value": fmt.Sprintf("test-%d", i)})
			}
			got := make([]interface{}, workers)
			errs := make([]error, workers)
			testkit.RunConcurrently(t, workers, func(i int) {
				got[i], errs[i] = d.Deserialize(bodies[i], schemaOf(writer))
			})
			for i := range got {
				want := interface{}(map[string]interface{}{"id": int64(i), "value": fmt.Sprintf("test-%d", i)})
				if tc.reader == "" {
					want = map[string]interface{}{"id": i, "value": fmt.Sprintf("test-%d", i)}
				}
				if tc.typed {
					want = &concurrentRecord{ID: i, Value: fmt.Sprintf("test-%d", i)}
				}
				require.NoError(t, errs[i], "worker %d", i)
				assert.Equal(t, want, got[i], "worker %d", i)
			}
			assert.Equal(t, 1, d.schemas.Len(), "one writer schema is cached")
		})
	}
}

// BenchmarkAvroDeserializer_Deserialize benchmarks the deserialization performance
func BenchmarkAvroDeserializer_Deserialize(b *testing.B) {
	config := createAvroConfig()
	deserializer, err := NewAvroDeserializer(config)
	assert.Nil(b, err, "err should be nil")

	schema := `{
		"type": "record",
		"name": "BenchmarkRecord",
		"fields": [
			{"name": "id", "type": "int"},
			{"name": "name", "type": "string"},
			{"name": "email", "type": "string"},
			{"name": "age", "type": "int"}
		]
	}`

	testData := map[string]interface{}{
		"id":    int32(123),
		"name":  "John Doe",
		"email": "john.doe@example.com",
		"age":   int32(30),
	}

	avroData, err := createAvroData(schema, testData)
	if err != nil {
		b.Fatalf("Failed to create AVRO data: %v", err)
	}

	gsrSchema := &gsrcore.Schema{
		SchemaDefinition: schema,
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		result, err := deserializer.Deserialize(avroData, gsrSchema)
		if err != nil {
			b.Fatalf("Deserialization failed: %v", err)
		}
		if result == nil {
			b.Fatal("Result should not be nil")
		}
	}
}

// hambaUnmarshal decodes body into target with hamba, as the oracle for
// typed rows.
func hambaUnmarshal(def string, body []byte, target interface{}) error {
	return hambaavro.Unmarshal(hambaavro.MustParse(def), body, target)
}
