package avro

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"strconv"
	"testing"
	"time"

	hambaavro "github.com/hamba/avro/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/avrotest"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

var zigzag = avrotest.AppendZigzag

func newDeserializer(t *testing.T, cfg *common.Configuration) *AvroDeserializer {
	t.Helper()
	if cfg == nil {
		cfg = &common.Configuration{}
	}
	d, err := NewAvroDeserializer(cfg)
	require.NoError(t, err)
	return d
}

func schemaOf(def string) *gsrcore.Schema {
	return &gsrcore.Schema{SchemaDefinition: def, DataFormat: "AVRO"}
}

func heapInUse() uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// readerFor returns the configuration of a row: no reader schema, or a
// reader schema identical to the writer.
func readerFor(reader, def string) *common.Configuration {
	if reader == "identical" {
		return &common.Configuration{AvroReaderSchema: def}
	}
	return &common.Configuration{}
}

func TestAvroDeserializer_SchemaCache(t *testing.T) {
	const writer = `{"type":"record","name":"R","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}`
	const reader = `{"type":"record","name":"R","fields":[{"name":"a","type":"long"},{"name":"c","type":"string","default":"x"}]}`
	variant := func(i int) string {
		return fmt.Sprintf(`{"type":"record","name":"R","doc":"%d","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}`, i)
	}
	data := append(zigzag(nil, 7), 0x02, 'z') // a=7, b="z"
	rows := []struct {
		name, reader string
		want         m
	}{
		{"reader=none", "", m{"a": 7, "b": "z"}},
		{"reader=set", reader, m{"a": int64(7), "c": "x"}},
	}
	// The events of one row run in order on one deserializer.
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			d := newDeserializer(t, &common.Configuration{AvroReaderSchema: tc.reader})
			decode := func(t *testing.T, def string) {
				t.Helper()
				got, err := d.Deserialize(data, schemaOf(def))
				require.NoError(t, err)
				assert.Equal(t, tc.want, got)
			}
			var first *writerSchema
			t.Run("first-use", func(t *testing.T) {
				decode(t, writer)
				var ok bool
				first, ok = d.schemas.Get(writer)
				require.True(t, ok, "the writer schema is cached after first use")
				assert.Equal(t, 1, d.schemas.Len())
			})
			t.Run("repeat", func(t *testing.T) {
				for i := 0; i < 5; i++ {
					decode(t, writer)
				}
				again, ok := d.schemas.Get(writer)
				require.True(t, ok)
				assert.Same(t, first, again, "the parsed and resolved schema is reused")
				assert.Equal(t, 1, d.schemas.Len())
			})
			t.Run("bounded", func(t *testing.T) {
				for i := 0; i < schemaCacheSize+25; i++ {
					decode(t, variant(i))
				}
				assert.Equal(t, schemaCacheSize, d.schemas.Len())
				assert.False(t, d.schemas.Contains(writer), "the oldest entry was evicted")
			})
			t.Run("evicted-decodes-again", func(t *testing.T) {
				decode(t, writer)
				assert.True(t, d.schemas.Contains(writer))
				assert.Equal(t, schemaCacheSize, d.schemas.Len())
			})
			t.Run("failure-not-cached", func(t *testing.T) {
				fails := []string{`{"type":"invalid"}`}
				if tc.reader != "" {
					fails = append(fails, `"string"`) // incompatible with the reader
				}
				for _, def := range fails {
					_, err := d.Deserialize(data, schemaOf(def))
					require.Error(t, err, def)
					assert.False(t, d.schemas.Contains(def), def)
				}
				assert.Equal(t, schemaCacheSize, d.schemas.Len())
			})
		})
	}
}

// emptyBodyWriters are the writer schemas of the empty-body grid. A schema
// accepts an empty body exactly when its values encode to zero bytes.
var emptyBodyWriters = []struct{ name, def string }{
	{"null", `"null"`},
	{"empty-record", `{"type":"record","name":"Empty","fields":[]}`},
	{"nested-empty", `{"type":"record","name":"Outer","fields":[{"name":"n","type":"null"},{"name":"e","type":{"type":"record","name":"Inner","fields":[]}}]}`},
	{"fixed-0", `{"type":"fixed","name":"F0","size":0}`},
	{"record-with-fixed-0", `{"type":"record","name":"Holder","fields":[{"name":"f","type":{"type":"fixed","name":"F0","size":0}}]}`},
	{"named-reference-to-empty", `{"type":"record","name":"Top","fields":[{"name":"e","type":{"type":"record","name":"Empty","fields":[]}},{"name":"r","type":"Empty"}]}`},
	{"node", `{"type":"record","name":"Node","fields":[{"name":"v","type":"null"},{"name":"next","type":"null"}]}`},
	{"string", `"string"`},
	{"int", `"int"`},
	{"union-of-null", `["null"]`},
	{"one-symbol-enum", `{"type":"enum","name":"E","symbols":["A"]}`},
	{"array", `{"type":"array","items":"int"}`},
	{"map", `{"type":"map","values":"int"}`},
}

func TestAvroDeserializer_EmptyBody(t *testing.T) {
	bodies := map[string][]byte{"nil": nil, "empty": {}}
	for _, w := range emptyBodyWriters {
		encoded := avrotest.Encode(t, w.def, avrotest.Sample(t, w.def))
		for bodyName, body := range bodies {
			for _, reader := range []string{"none", "identical"} {
				t.Run(fmt.Sprintf("writer=%s/body=%s/reader=%s", w.name, bodyName, reader), func(t *testing.T) {
					got, err := newDeserializer(t, readerFor(reader, w.def)).Deserialize(body, schemaOf(w.def))
					if len(encoded) > 0 {
						assertErr(t, err, errWant{is: []error{ErrNilData}, gsr: true, text: "cannot deserialize empty data"})
						assert.Nil(t, got)
						return
					}
					require.NoError(t, err)
					assert.Equal(t, refDecode(t, w.def, encoded), got)
				})
			}
		}
	}
	// A reader that adds a field with a default fills it from an empty body.
	const empty = `{"type":"record","name":"Empty","fields":[]}`
	const wider = `{"type":"record","name":"Empty","fields":[{"name":"x","type":"int","default":3}]}`
	for bodyName, body := range bodies {
		t.Run("writer=empty-record/body="+bodyName+"/reader=adds-default", func(t *testing.T) {
			got, err := newDeserializer(t, &common.Configuration{AvroReaderSchema: wider}).Deserialize(body, schemaOf(empty))
			require.NoError(t, err)
			assert.Equal(t, m{"x": 3}, got)
		})
	}
}

// oversizeBytes returns the body of a bytes or string value of n bytes.
func oversizeBytes(n int) []byte {
	return append(zigzag(nil, int64(n)), make([]byte, n)...)
}

func TestAvroDeserializer_OversizeValue(t *testing.T) {
	const small = 16
	for _, typ := range []string{"bytes", "string"} {
		for _, target := range []string{"generic", "typed"} {
			for _, limit := range []int{0, small} {
				edge := limit
				if edge == 0 {
					edge = maxByteSliceSize
				}
				for _, n := range []int{edge, edge + 1} {
					t.Run(fmt.Sprintf("type=%s/target=%s/limit=%d/size=%d", typ, target, edge, n), func(t *testing.T) {
						cfg := &common.Configuration{AvroMaxByteSliceSize: limit}
						if target == "typed" {
							cfg.AvroRecordType = common.AvroRecordTypeSpecific
							cfg.AvroSpecificType = reflect.TypeOf("")
							if typ == "bytes" {
								cfg.AvroSpecificType = reflect.TypeOf([]byte{})
							}
						}
						got, err := newDeserializer(t, cfg).Deserialize(oversizeBytes(n), schemaOf(strconv.Quote(typ)))
						if n > edge {
							assert.ErrorIs(t, err, gsrcore.ErrMalformedAvro)
							assert.Nil(t, got)
							return
						}
						require.NoError(t, err)
						if target == "typed" {
							got = reflect.ValueOf(got).Elem().Interface()
						}
						assert.Len(t, got, n)
					})
				}
			}
		}
	}
}

// overflowContainers hold an array that the overflow payloads break. wrap
// places the array body in the container.
var overflowContainers = []struct {
	name, schema string
	wrap         func(array []byte) []byte
	typed        reflect.Type
}{
	{"top-level", avrotest.Array(avrotest.Prim("int")), func(a []byte) []byte { return a }, reflect.TypeOf([]int{})},
	{"record-field", avrotest.Rec("R", avrotest.Field("items", avrotest.Array(avrotest.Prim("int")))), func(a []byte) []byte { return a },
		reflect.TypeOf(struct {
			Items []int `avro:"items"`
		}{})},
	{"array-of-arrays", avrotest.Array(avrotest.Array(avrotest.Prim("int"))),
		func(a []byte) []byte { return append(append(zigzag(nil, 1), a...), 0x00) }, reflect.TypeOf([][]int{})},
	{"map-value", avrotest.Map(avrotest.Array(avrotest.Prim("int"))),
		func(a []byte) []byte { return append(append(zigzag(nil, 1), append([]byte{0x02, 'k'}, a...)...), 0x00) }, reflect.TypeOf(map[string][]int{})},
	{"union-branch", avrotest.Rec("R", avrotest.Field("u", avrotest.Union(avrotest.Prim("null"), avrotest.Array(avrotest.Prim("int"))))),
		func(a []byte) []byte { return append(zigzag(nil, 1), a...) },
		reflect.TypeOf(struct {
			U interface{} `avro:"u"`
		}{})},
}

func TestAvroDeserializer_ArrayCountOverflow(t *testing.T) {
	oneBlock := append(zigzag(nil, 1), 0x00)
	payloads := []struct {
		name string
		body []byte
		// negative says the failure carries ErrNegativeArrayLength. The
		// MinInt64+1 count alone is refused by hamba first.
		negative bool
		valid    bool
	}{
		{"valid-control", []byte{0x04, 0x02, 0x04, 0x00}, false, true},
		{"one-block-then-MaxInt64", append(zigzag(oneBlock, math.MaxInt64), 0x00), true, false},
		{"MinInt64+1", append(zigzag(nil, math.MinInt64+1), 0x00, 0x00), false, false},
		{"one-block-then-MinInt64+1", append(zigzag(oneBlock, math.MinInt64+1), 0x00, 0x00), true, false},
	}
	for _, c := range overflowContainers {
		for _, target := range []string{"generic", "typed"} {
			for _, p := range payloads {
				for _, reader := range []string{"none", "identical"} {
					t.Run(fmt.Sprintf("container=%s/target=%s/payload=%s/reader=%s", c.name, target, p.name, reader), func(t *testing.T) {
						cfg := readerFor(reader, c.schema)
						var want interface{}
						if target == "typed" {
							cfg.AvroRecordType = common.AvroRecordTypeSpecific
							cfg.AvroSpecificType = c.typed
							want = reflect.New(c.typed).Interface()
						} else {
							want = new(interface{})
						}
						body := c.wrap(p.body)
						got, err := newDeserializer(t, cfg).Deserialize(body, schemaOf(c.schema))
						if p.valid {
							require.NoError(t, err)
							require.NoError(t, hambaavro.Unmarshal(hambaavro.MustParse(c.schema), body, want))
							if target == "generic" {
								want = *(want.(*interface{}))
							}
							assert.Equal(t, want, got)
							return
						}
						assert.Nil(t, got)
						assertErr(t, err, errWant{is: []error{gsrcore.ErrMalformedAvro, ErrDeserialization}, gsr: true})
						if p.negative {
							assert.ErrorIs(t, err, ErrNegativeArrayLength)
						}
					})
				}
			}
		}
	}
}

// widthItems are the array items of the zero-width grid. rejected marks the
// items that the decoder cannot bound. decl defines a name that item refers
// to. viaInner marks an item that is rejected for an array inside it.
var widthItems = []struct {
	name, item, decl string
	rejected         bool
	viaInner         bool
}{
	{name: "null", item: `"null"`, rejected: true},
	{name: "array-of-null", item: `{"type":"array","items":"null"}`, rejected: true, viaInner: true},
	{name: "empty-record", item: `{"type":"record","name":"E","fields":[]}`, rejected: true},
	{name: "fixed-0", item: `{"type":"fixed","name":"F0","size":0}`, rejected: true},
	{name: "null-only-record", item: `{"type":"record","name":"N","fields":[{"name":"a","type":"null"}]}`, rejected: true},
	{name: "record-of-empty", item: `{"type":"record","name":"O","fields":[{"name":"i","type":{"type":"record","name":"I","fields":[]}}]}`, rejected: true},
	{name: "named-reference", item: `"Empty"`, decl: `{"type":"record","name":"Empty","fields":[]}`, rejected: true},
	{name: "int", item: `"int"`},
	{name: "union-of-null", item: `["null"]`},
	{name: "enum", item: `{"type":"enum","name":"En","symbols":["A"]}`},
	{name: "fixed-4", item: `{"type":"fixed","name":"F4","size":4}`},
	{name: "array-of-int", item: `{"type":"array","items":"int"}`},
	{name: "map-of-null", item: `{"type":"map","values":"null"}`},
	{name: "recursive-record", item: `{"type":"record","name":"Node","fields":[{"name":"v","type":"int"},{"name":"kids","type":{"type":"array","items":"Node"}}]}`},
}

// widthPositions place an array of the item. body is a valid value that
// holds an empty array at that position.
var widthPositions = []struct {
	name string
	wrap func(item string) string
	body []byte
}{
	{"top-level", avrotest.Array, []byte{0x00}},
	{"record-field", func(i string) string {
		return avrotest.Rec("Top", avrotest.Field("x", avrotest.Prim("int")), avrotest.Field("y", avrotest.Array(i)))
	}, []byte{0x00, 0x00}},
	{"map-value", func(i string) string { return avrotest.Map(avrotest.Array(i)) }, []byte{0x00}},
	{"union-branch", func(i string) string { return avrotest.Union(avrotest.Prim("null"), avrotest.Array(i)) }, []byte{0x00}},
}

// Every item is tried at every position through each way a schema enters the
// package. The oracle is the encoder: an item is rejected when its values
// encode to zero bytes, or when it holds a rejected array.
func TestAvroDeserializer_ZeroWidthArrayItems(t *testing.T) {
	for _, it := range widthItems {
		for _, pos := range widthPositions {
			def := pos.wrap(it.item)
			if it.decl != "" {
				def = avrotest.Rec("Holder", avrotest.Field("d", it.decl), avrotest.Field("w", def))
			}
			cell := "item=" + it.name + "/position=" + pos.name
			t.Run(cell+"/entry=deserialize", func(t *testing.T) {
				got, err := newDeserializer(t, nil).Deserialize(pos.body, schemaOf(def))
				if it.rejected {
					assertErr(t, err, errWant{is: []error{ErrZeroWidthArrayItems}, gsr: true})
					assert.Nil(t, got)
					return
				}
				require.NoError(t, err)
				assert.Equal(t, refDecode(t, def, pos.body), got)
			})
			t.Run(cell+"/entry=reader-schema", func(t *testing.T) {
				_, err := NewAvroDeserializer(&common.Configuration{AvroReaderSchema: def})
				if it.rejected {
					assertErr(t, err, errWant{is: []error{ErrInvalidAvroReaderSchema, ErrZeroWidthArrayItems}})
					return
				}
				require.NoError(t, err)
			})
			t.Run(cell+"/entry=parse", func(t *testing.T) {
				_, containsArray, err := parseSchema(def)
				if it.rejected {
					assert.ErrorIs(t, err, ErrZeroWidthArrayItems)
					return
				}
				require.NoError(t, err)
				assert.True(t, containsArray)
			})
		}
	}
}

// The rejected flag of each row must agree with the encoder.
func TestAvroDeserializer_ZeroWidthOracle(t *testing.T) {
	for _, it := range widthItems {
		if it.viaInner || it.name == "recursive-record" {
			continue
		}
		t.Run(it.name, func(t *testing.T) {
			def := it.item
			if it.decl != "" {
				def = it.decl
			}
			assert.Equal(t, it.rejected, len(avrotest.Encode(t, def, avrotest.Sample(t, def))) == 0)
		})
	}
}

func TestAvroDeserializer_ArrayAboveCapRejected(t *testing.T) {
	d := newDeserializer(t, &common.Configuration{
		AvroRecordType:   common.AvroRecordTypeSpecific,
		AvroSpecificType: reflect.TypeOf([]bool{}),
	})
	const schema = `{"type":"array","items":"boolean"}`

	atCap := append(zigzag(nil, 1<<20), make([]byte, 1<<20)...)
	atCap = append(atCap, 0x00)
	start := time.Now()
	got, err := d.Deserialize(atCap, schemaOf(schema))
	require.NoError(t, err)
	assert.Len(t, *got.(*[]bool), 1<<20)
	elapsed := time.Since(start)
	t.Logf("decoded %d items in %v", 1<<20, elapsed)
	assert.Less(t, elapsed, time.Second)

	// The header alone is enough for the decoder to refuse, so nothing close to
	// the item count is allocated.
	over := zigzag(nil, 1<<20+1)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err = d.Deserialize(over, schemaOf(schema))
	runtime.ReadMemStats(&after)
	require.Error(t, err)
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20))
}

func TestAvroDeserializer_MapHugeCountNoAllocation(t *testing.T) {
	d := newDeserializer(t, nil)
	payload := zigzag(nil, 1<<40)

	before := heapInUse()
	start := time.Now()
	got, err := d.Deserialize(payload, schemaOf(`{"type":"map","values":"int"}`))
	elapsed := time.Since(start)
	after := heapInUse()
	runtime.KeepAlive(got)

	t.Logf("err=%v elapsed=%v heap growth=%d", err, elapsed, int64(after)-int64(before))
	assert.Less(t, elapsed, time.Second)
	assert.Less(t, int64(after)-int64(before), int64(1<<20))
}

func TestAvroDeserializer_MapDecodeWorkBounded(t *testing.T) {
	d := newDeserializer(t, nil)

	// One block of unique four byte keys with int values, about 1 MiB.
	const entries = 190_000
	payload := zigzag(nil, entries)
	for i := 0; i < entries; i++ {
		payload = zigzag(payload, 4)
		payload = binary.BigEndian.AppendUint32(payload, uint32(i))
		payload = zigzag(payload, int64(i&0x3f))
	}
	payload = append(payload, 0x00)
	require.GreaterOrEqual(t, len(payload), 1<<20)
	require.Less(t, len(payload), 2<<20)

	before := heapInUse()
	start := time.Now()
	got, err := d.Deserialize(payload, schemaOf(`{"type":"map","values":"int"}`))
	elapsed := time.Since(start)
	after := heapInUse()
	require.NoError(t, err)
	assert.Len(t, got, entries)
	runtime.KeepAlive(got)

	growth := int64(after) - int64(before)
	t.Logf("payload=%d elapsed=%v heap growth=%d", len(payload), elapsed, growth)
	assert.Less(t, elapsed, 2*time.Second)
	assert.Less(t, growth, int64(64<<20))
}

func TestNewAvroDeserializer_InvalidReaderSchemaKeepsCause(t *testing.T) {
	_, err := NewAvroDeserializer(&common.Configuration{AvroReaderSchema: `{"type":`})
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrInvalidAvroReaderSchema))

	wrapped, ok := err.(interface{ Unwrap() []error })
	require.True(t, ok, "the parse error must stay in the chain")
	assert.Len(t, wrapped.Unwrap(), 2)
}

func TestAvroDeserializer_MapOfNullDecodes(t *testing.T) {
	got, err := newDeserializer(t, nil).Deserialize([]byte{0x00}, schemaOf(`{"type":"map","values":"null"}`))
	require.NoError(t, err)
	assert.Equal(t, m{}, got)
}
