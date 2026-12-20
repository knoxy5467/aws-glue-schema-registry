//go:build integration

package integration_tests

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/integration-tests/testpb"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/avrotest"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/pairwise"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/avro"
)

// The in-process matrix runs the serializer and deserializer over the fake Glue
// client, with no Kafka, Docker or AWS. Each cell builds its own clients.

// user is the record of every kind. Active, Logins and Rating only matter
// to JSON, where they give the record a bool, a nested object and a float.
type user struct {
	ID, Name string
	Age      int
	Email    string
	Active   bool
	Logins   int
	Rating   float64
	Tags     []string
}

// specificUser is the typed Avro record. avroUserSchema describes it.
type specificUser struct {
	ID    string   `avro:"id"`
	Name  string   `avro:"name"`
	Age   int      `avro:"age"`
	Email string   `avro:"email"`
	Tags  []string `avro:"tags"`
}

type jsonUser struct {
	ID     string    `json:"id"`
	Name   string    `json:"name"`
	Age    int       `json:"age"`
	Email  string    `json:"email"`
	Active bool      `json:"active"`
	Stats  jsonStats `json:"stats"`
	Tags   []string  `json:"tags"`
}

type jsonStats struct {
	Logins int     `json:"logins"`
	Rating float64 `json:"rating"`
}

const avroUserSchema = `{"type":"record","name":"TestUser","fields":[
	{"name":"id","type":"string"},{"name":"name","type":"string"},{"name":"age","type":"int"},
	{"name":"email","type":"string"},{"name":"tags","type":{"type":"array","items":"string"}}]}`

const jsonUserSchema = `{"$schema":"http://json-schema.org/draft-07/schema#","type":"object","title":"TestJsonUser",
	"properties":{"id":{"type":"string"},"name":{"type":"string"},
	"age":{"type":"integer","minimum":0,"maximum":150},"email":{"type":"string"},
	"active":{"type":"boolean"},"tags":{"type":"array","items":{"type":"string"}},
	"stats":{"type":"object","properties":{"logins":{"type":"integer"},"rating":{"type":"number"}},"required":["logins","rating"]}},
	"required":["id","name","age","email","active","stats"],"additionalProperties":false}`

// The schema texts that the Java client registers for the three schemas
// above, written out as literals. Java makes the Avro text with
// Schema.toString. It makes the JSON Schema text with Jackson's
// JsonNode.toString. It makes the protobuf text from the file descriptor, as
// the Wire library prints it. The literals are fixed here, so a definition
// that is wrong but agrees with itself fails the cells.
const (
	avroUserDefinition = `{"type":"record","name":"TestUser","fields":[{"name":"id","type":"string"},{"name":"name","type":"string"},{"name":"age","type":"int"},{"name":"email","type":"string"},{"name":"tags","type":{"type":"array","items":"string"}}]}`

	jsonUserDefinition = `{"$schema":"http://json-schema.org/draft-07/schema#","type":"object","title":"TestJsonUser","properties":{"id":{"type":"string"},"name":{"type":"string"},"age":{"type":"integer","minimum":0,"maximum":150},"email":{"type":"string"},"active":{"type":"boolean"},"tags":{"type":"array","items":{"type":"string"}},"stats":{"type":"object","properties":{"logins":{"type":"integer"},"rating":{"type":"number"}},"required":["logins","rating"]}},"required":["id","name","age","email","active","stats"],"additionalProperties":false}`

	protoUserDefinition = `syntax = "proto3";

package test;

option go_package = "github.com/awslabs/aws-glue-schema-registry/native-schema-registry/golang/integration-tests/testpb";

message TestMessage {
  string id = 1;

  string name = 2;

  int32 age = 3;

  string email = 4;

  repeated string tags = 5;
}
`
)

// payload classes, from the smallest record to a 256 KiB string field.
var userClasses = map[string]user{
	"minimal": {Tags: []string{}},
	"typical": {ID: "user-1", Name: "Ada Lovelace", Age: 36, Email: "ada@example.com", Active: true, Logins: 12, Rating: 4.25,
		Tags: []string{"integration", "test", "gsr", "suite"}},
	"unicode": {ID: "u\x00-1", Name: "Zoë 日本語 🎉", Age: 7, Email: "z@example.com", Active: true, Logins: 1 << 40, Rating: -0.5,
		Tags: []string{"a\x00b", "🎉"}},
	"large": {ID: "big", Name: strings.Repeat("abcdefgh", 32*1024), Age: 1, Email: "b@example.com", Active: true,
		Tags: []string{"large"}},
}

// kindSpec describes one record kind. It holds the configuration, the input
// of Serialize and the result that Deserialize must give. Its body field is
// an oracle for the inflated body that does not call the library. Its
// definition field is the schema text that Java registers for the record.
type kindSpec struct {
	opts       serdeOpts
	record     func(user) any
	body       func(testing.TB, user) []byte
	want       func(user) any
	wantType   any
	definition string
}

func testMessage(u user) *testpb.TestMessage {
	return &testpb.TestMessage{Id: u.ID, Name: u.Name, Age: int32(u.Age), Email: u.Email, Tags: u.Tags}
}

func specificOf(u user) *specificUser {
	return &specificUser{ID: u.ID, Name: u.Name, Age: u.Age, Email: u.Email, Tags: u.Tags}
}

// jsonText marshals the record. Marshal cannot fail on this plain struct.
func jsonText(u user) string {
	rec := jsonUser{u.ID, u.Name, u.Age, u.Email, u.Active, jsonStats{u.Logins, u.Rating}, u.Tags}
	text, _ := json.Marshal(rec)
	return string(text)
}

// protoBody is the message index 0, one 0x00 byte, and then the marshalled
// message. The message has only plain fields. They come in field number
// order, as Java writes them.
func protoBody(t testing.TB, u user) []byte {
	t.Helper()
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(testMessage(u))
	require.NoError(t, err)
	return append([]byte{0x00}, data...)
}

func protoOpts(pojo proto.Message) serdeOpts {
	return serdeOpts{Format: common.DataFormatProtobuf, Descriptor: (&testpb.TestMessage{}).ProtoReflect().Descriptor(), POJOType: pojo}
}

// dynamicOf returns the record as a dynamic message of the same descriptor.
func dynamicOf(u user) proto.Message {
	data, _ := proto.Marshal(testMessage(u)) // a generated message always marshals
	dyn := dynamicpb.NewMessage((&testpb.TestMessage{}).ProtoReflect().Descriptor())
	_ = proto.Unmarshal(data, dyn) // the bytes come from the same descriptor
	return dyn
}

var kindSpecs = map[string]kindSpec{
	"avro-generic": {
		opts:   serdeOpts{Format: common.DataFormatAvro},
		record: func(u user) any { return avro.NewAvroRecord(avroUserSchema, specificOf(u)) },
		body: func(t testing.TB, u user) []byte {
			return avrotest.Encode(t, avroUserSchema, *specificOf(u))
		},
		want: func(u user) any {
			tags := make([]any, len(u.Tags))
			for i, tag := range u.Tags {
				tags[i] = tag
			}
			return map[string]any{"id": u.ID, "name": u.Name, "age": u.Age, "email": u.Email, "tags": tags}
		},
		wantType:   map[string]any{},
		definition: avroUserDefinition,
	},
	"avro-specific": {
		opts:   serdeOpts{Format: common.DataFormatAvro, SpecificType: reflect.TypeOf(specificUser{})},
		record: func(u user) any { return avro.NewAvroRecord(avroUserSchema, specificOf(u)) },
		body: func(t testing.TB, u user) []byte {
			return avrotest.Encode(t, avroUserSchema, *specificOf(u))
		},
		want:       func(u user) any { return specificOf(u) },
		wantType:   &specificUser{},
		definition: avroUserDefinition,
	},
	"json": {
		opts: serdeOpts{Format: common.DataFormatJSON},
		record: func(u user) any {
			return mustJSONRecord(jsonUserSchema, jsonText(u))
		},
		body: func(_ testing.TB, u user) []byte { return []byte(jsonText(u)) },
		want: func(u user) any {
			return mustJSONRecord(jsonUserSchema, jsonText(u))
		},
		wantType:   "",
		definition: jsonUserDefinition,
	},
	"proto-static": {
		opts:       protoOpts(nil),
		record:     func(u user) any { return testMessage(u) },
		body:       protoBody,
		want:       func(u user) any { return testMessage(u) },
		wantType:   &dynamicpb.Message{},
		definition: protoUserDefinition,
	},
	"proto-dynamic": {
		opts:       protoOpts(nil),
		record:     func(u user) any { return dynamicOf(u) },
		body:       protoBody,
		want:       func(u user) any { return testMessage(u) },
		wantType:   &dynamicpb.Message{},
		definition: protoUserDefinition,
	},
	"proto-pojo-out": {
		opts:       protoOpts(&testpb.TestMessage{}),
		record:     func(u user) any { return testMessage(u) },
		body:       protoBody,
		want:       func(u user) any { return testMessage(u) },
		wantType:   &testpb.TestMessage{},
		definition: protoUserDefinition,
	},
}

// viewOf reads a decoded value into a user. Each case checks the Go type
// that the library is meant to return for its kind, such as int for an Avro
// int.
func viewOf(t testing.TB, got any) user {
	t.Helper()
	switch v := got.(type) {
	case map[string]any:
		field := func(key string) any { return v[key] }
		id, ok1 := field("id").(string)
		name, ok2 := field("name").(string)
		age, ok3 := field("age").(int)
		email, ok4 := field("email").(string)
		items, ok5 := field("tags").([]any)
		require.True(t, ok1 && ok2 && ok3 && ok4 && ok5, "Avro record has fields of the wrong type: %v", v)
		tags := make([]string, len(items))
		for i, item := range items {
			tag, ok := item.(string)
			require.True(t, ok, "tag %d is a %T", i, item)
			tags[i] = tag
		}
		return user{ID: id, Name: name, Age: age, Email: email, Tags: tags}
	case *specificUser:
		return user{ID: v.ID, Name: v.Name, Age: v.Age, Email: v.Email, Tags: v.Tags}
	case string:
		var j jsonUser
		require.NoError(t, json.Unmarshal([]byte(v), &j))
		return user{j.ID, j.Name, j.Age, j.Email, j.Active, j.Stats.Logins, j.Stats.Rating, j.Tags}
	case proto.Message:
		data, err := proto.Marshal(v)
		require.NoError(t, err)
		var m testpb.TestMessage
		require.NoError(t, proto.Unmarshal(data, &m))
		return user{ID: m.GetId(), Name: m.GetName(), Age: int(m.GetAge()), Email: m.GetEmail(), Tags: m.GetTags()}
	}
	t.Fatalf("viewOf: unsupported result %T", got)
	return user{}
}

// assertView compares the fields that a kind carries, one named check each.
func assertView(t testing.TB, want, got user) {
	t.Helper()
	require.Equal(t, want.ID, got.ID, "id")
	require.Equal(t, want.Name, got.Name, "name")
	require.Equal(t, want.Age, got.Age, "age")
	require.Equal(t, want.Email, got.Email, "email")
	require.Equal(t, want.Active, got.Active, "active")
	require.Equal(t, want.Logins, got.Logins, "logins")
	require.Equal(t, want.Rating, got.Rating, "rating")
	require.Len(t, got.Tags, len(want.Tags), "tag count")
	for i, tag := range want.Tags {
		require.Equal(t, tag, got.Tags[i], "tag %d", i)
	}
}

// carried returns the fields of u that a kind writes. Only JSON carries
// Active, Logins and Rating.
func carried(kind string, u user) user {
	if kind != "json" {
		u.Active, u.Logins, u.Rating = false, 0, 0
	}
	return u
}

// matrixCell is one row of the round-trip product.
type matrixCell struct{ kind, compression, class, second string }

func (c matrixCell) name() string {
	return fmt.Sprintf("%s/%s/%s/%s", c.kind, c.compression, c.class, c.second)
}

var (
	matrixKinds        = []string{"avro-generic", "avro-specific", "json", "proto-static", "proto-dynamic", "proto-pojo-out"}
	matrixCompressions = []string{"NONE", "ZLIB"}
	matrixClasses      = []string{"minimal", "typical", "unicode", "large"}
	matrixSeconds      = []string{"same-instance", "fresh-auto-register", "fresh-pre-registered"}
	compressionByte    = map[string]byte{"NONE": wire.CompressionNone, "ZLIB": wire.CompressionZlib}
)

// matrixDims are the sizes of the four dimensions, in cell order.
func matrixDims() []int {
	return []int{len(matrixKinds), len(matrixCompressions), len(matrixClasses), len(matrixSeconds)}
}

// matrixCells returns the all-pairs rows of the product. Every pair of
// values, such as kind and compression, occurs in at least one row.
func matrixCells() []matrixCell {
	var cells []matrixCell
	for _, r := range pairwise.Generate(matrixDims()...) {
		cells = append(cells, matrixCell{matrixKinds[r[0]], matrixCompressions[r[1]], matrixClasses[r[2]], matrixSeconds[r[3]]})
	}
	return cells
}

// runMatrixCells runs the rows whose kind is in kinds.
func runMatrixCells(t *testing.T, kinds ...string) {
	t.Helper()
	scenarioGate(t, false, true)
	for _, c := range matrixCells() {
		if !containsString(kinds, c.kind) {
			continue
		}
		t.Run(c.name(), func(t *testing.T) { runMatrixCell(t, c) })
	}
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// assertCreatedDefinitions checks that every CreateSchema call sent the
// literal definition that Java registers, and returns the number of calls.
func assertCreatedDefinitions(t testing.TB, h *glueHandle, want string) int {
	t.Helper()
	n := 0
	for _, call := range h.Fake.Calls() {
		if in, ok := call.Input.(*glue.CreateSchemaInput); ok {
			require.Equal(t, want, aws.ToString(in.SchemaDefinition), "definition registered for %s", aws.ToString(in.SchemaName))
			n++
		}
	}
	return n
}

// createdVersionID returns the version id that the fake holds for the schema
// that CreateSchema stored under name. The fake is asked for the literal
// definition want, not for the text that the library sent, and the sent text
// must equal the literal.
func createdVersionID(t testing.TB, h *glueHandle, name, want string) string {
	t.Helper()
	require.Positive(t, assertCreatedDefinitions(t, h, want), "no CreateSchema call for %q", name)
	id, found := h.Fake.VersionIDFor(testRegistryName, name, want)
	require.True(t, found, "the fake holds no version of %s for the literal definition", name)
	return id
}

func runMatrixCell(t *testing.T, c matrixCell) {
	spec := kindSpecs[c.kind]
	u := userClasses[c.class]
	topic := "gsr-it-" + c.kind + "-" + c.class
	h := newGlueHandle(t)

	opts := spec.opts
	opts.Compression = c.compression
	cfg := serdeConfig(opts)
	ser := newSerializerForHandle(t, h, cfg)
	defer func() { _ = ser.Close() }()
	des := newDeserializerForHandle(t, h, cfg)
	defer func() { _ = des.Close() }()

	frame1, err := ser.Serialize(topic, spec.record(u))
	require.NoError(t, err)
	require.NotEmpty(t, frame1)
	f1 := assertFrame(t, frame1, compressionByte[c.compression])
	wantBody := spec.body(t, u)
	require.True(t, bytes.Equal(wantBody, f1.Body), "body: got %d bytes, want %d", len(f1.Body), len(wantBody))
	require.Equal(t, createdVersionID(t, h, topic, spec.definition), f1.VersionID, "header version id")
	if c.class == "large" && c.compression == "ZLIB" {
		require.Less(t, len(frame1), (wire.HeaderLen+len(wantBody))/10, "a repetitive 256 KiB body must shrink to a tenth")
	}

	// The second serializer reuses the instance, or is a fresh one with
	// auto-registration on or off. The decoder is reused or fresh in step.
	ser2, des2 := ser, des
	if c.second != "same-instance" {
		opts2 := opts
		opts2.NoAutoReg = c.second == "fresh-pre-registered"
		ser2 = newSerializerForHandle(t, h, serdeConfig(opts2))
		defer func() { _ = ser2.Close() }()
		des2 = newDeserializerForHandle(t, h, cfg)
		defer func() { _ = des2.Close() }()
	}
	frame2, err := ser2.Serialize(topic, spec.record(u))
	require.NoError(t, err, "a second serializer must find what the first registered")
	f2 := assertFrame(t, frame2, compressionByte[c.compression])
	require.Equal(t, frame1[:wire.HeaderLen], frame2[:wire.HeaderLen], "both serializers must write the same header")
	require.True(t, bytes.Equal(f1.Body, f2.Body), "both serializers must write the same body")

	for i, step := range []struct {
		d     *deserializer.Deserializer
		frame []byte
	}{{des, frame1}, {des2, frame2}} {
		require.True(t, step.d.CanDeserialize(step.frame), "frame %d", i+1)
		got, err := step.d.Deserialize(topic, step.frame)
		require.NoError(t, err)
		require.NotNil(t, got)
		require.IsType(t, spec.wantType, got)
		assertRecordEqual(t, spec.want(u), got)
		assertView(t, carried(c.kind, u), viewOf(t, got))
	}

	wantLookups, wantVersions := 1, 1
	if c.second != "same-instance" {
		wantLookups, wantVersions = 2, 2
	}
	// CreateSchema also flushes one metadata entry that names the topic.
	require.Equal(t, map[string]int{
		"GetSchemaByDefinition": wantLookups, "CreateSchema": 1, "GetSchemaVersion": wantVersions, "PutSchemaVersionMetadata": 1,
	}, h.Fake.Snapshot(), "Glue call counts")
}

// TestAvroIntegrationSuite runs the Avro rows of the
// in-process round-trip product.
func TestAvroIntegrationSuite(t *testing.T) { runMatrixCells(t, "avro-generic", "avro-specific") }

// TestJsonIntegrationSuite runs the JSON rows of the product.
func TestJsonIntegrationSuite(t *testing.T) { runMatrixCells(t, "json") }

// TestProtobufIntegrationSuite runs the protobuf rows of the product.
func TestProtobufIntegrationSuite(t *testing.T) {
	runMatrixCells(t, "proto-static", "proto-dynamic", "proto-pojo-out")
}

// TestInProcessMatrix_RowsCoverEveryPair keeps the all-pairs claim honest:
// every pair of values from two dimensions occurs in a row.
func TestInProcessMatrix_RowsCoverEveryPair(t *testing.T) {
	var rows [][]int
	for _, c := range matrixCells() {
		rows = append(rows, []int{
			indexOf(matrixKinds, c.kind), indexOf(matrixCompressions, c.compression),
			indexOf(matrixClasses, c.class), indexOf(matrixSeconds, c.second),
		})
	}
	require.Empty(t, pairwise.Uncovered(matrixDims(), rows))
	require.GreaterOrEqual(t, len(rows), len(matrixKinds)*len(matrixClasses), "a pair of kind and class needs a row each")
	require.Less(t, len(rows), 64, "all pairs must stay smaller than the product")
}

func indexOf(list []string, s string) int {
	for i, v := range list {
		if v == s {
			return i
		}
	}
	return -1
}

// cacheCell is one row of the encoder-cache product. ops lists the names
// that are encoded in order, as indexes. gone lists the names the cache
// must have evicted afterwards. lookups is the GetSchemaByDefinition count
// after ops.
type cacheCell struct {
	name     string
	capacity int
	ops      []int
	gone     []int
	lookups  int
}

// TestEncoderCache_Eviction pins least-recently-used eviction. Inserting
// one name more than the capacity drops the least recently used name. When
// the oldest name is touched first, the next one goes instead.
func TestEncoderCache_Eviction(t *testing.T) {
	scenarioGate(t, false, true)
	tests := []cacheCell{
		{"capacity=1/insert-only", 1, []int{0, 1}, []int{0}, 2},
		{"capacity=3/insert-only", 3, []int{0, 1, 2, 3}, []int{0}, 4},
		{"capacity=1/touch-oldest", 1, []int{0, 0, 1}, []int{0}, 2},
		{"capacity=3/touch-oldest", 3, []int{0, 1, 2, 0, 3}, []int{1}, 4},
		{"capacity=4/no-eviction", 4, []int{0, 1, 2, 3, 0}, nil, 4},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newGlueHandle(t)
			enc := newEncoder(t, h, func(o *gsrcore.GsrEncoderOptions) { o.CacheSize = tc.capacity })
			names := make([]string, 4)
			for i := range names {
				names[i] = fmt.Sprintf("gsr-it-evict-%d", i)
			}
			encode := func(i int) {
				_, err := enc.Encode([]byte("p"), names[i], schemaOf(names[i], avroUserSchema, "AVRO"))
				require.NoError(t, err)
			}
			for _, i := range tc.ops {
				encode(i)
			}
			require.Equal(t, tc.lookups, h.Fake.Count("GetSchemaByDefinition"), "lookups after the ops")
			for i, name := range names {
				wantGone := containsInt(tc.gone, i)
				seen := containsInt(tc.ops, i)
				require.Equal(t, seen && !wantGone, gsrcore.EncoderCacheHas(enc, name, "AVRO"), "cache holds %s", name)
			}
			for _, i := range tc.gone {
				before := h.Fake.Count("GetSchemaByDefinition")
				encode(i)
				require.Equal(t, before+1, h.Fake.Count("GetSchemaByDefinition"), "an evicted name must be fetched again")
				require.True(t, gsrcore.EncoderCacheHas(enc, names[i], "AVRO"), "a fetched name is cached again")
			}
			require.Equal(t, countDistinct(tc.ops), h.Fake.Count("CreateSchema"), "one CreateSchema for each distinct name")
		})
	}
}

func containsInt(list []int, n int) bool {
	for _, v := range list {
		if v == n {
			return true
		}
	}
	return false
}

func countDistinct(list []int) int {
	seen := map[int]bool{}
	for _, v := range list {
		seen[v] = true
	}
	return len(seen)
}

// sharedCell is one row of the shared-instance product. 16 goroutines run
// 8 operations each on one serializer and one deserializer.
type sharedCell struct {
	kind      string
	names     int
	cacheSize int // 0 selects the default of 200
	expire    bool
	decode    bool
}

func (c sharedCell) name() string {
	return fmt.Sprintf("kind=%s/names=%d/cache=%d/expire=%t/decode=%t", c.kind, c.names, c.cacheSize, c.expire, c.decode)
}

// sharedResult is what one operation saw. The goroutines only record; the
// test goroutine does every assertion.
type sharedResult struct {
	topic string
	rec   user
	frame []byte
	got   any
	err   error
}

func runSharedCell(t *testing.T, c sharedCell) {
	const goroutines, phaseOps = 16, 4
	spec := kindSpecs[c.kind]
	h := newGlueHandle(t)
	clock := gsrcore.NewFakeClock(time.Unix(1_700_000_000, 0))
	opts := spec.opts
	opts.Compression = "ZLIB"
	cfg := serdeConfig(opts)
	enc := newEncoder(t, h, func(o *gsrcore.GsrEncoderOptions) {
		o.CompressionType = "ZLIB"
		o.CacheSize = c.cacheSize
		o.Clock = clock
	})
	ser, err := serializer.NewSerializerWithEncoder(cfg, enc)
	require.NoError(t, err)
	defer func() { _ = ser.Close() }()
	dec, err := gsrcore.NewGsrDecoderForTest(h.Client, gsrcore.GsrDecoderOptions{
		RegistryName: testRegistryName, CacheSize: c.cacheSize, Clock: clock})
	require.NoError(t, err)
	des, err := deserializer.NewDeserializerWithDecoder(cfg, dec)
	require.NoError(t, err)
	defer func() { _ = des.Close() }()

	names := make([]string, c.names)
	for i := range names {
		names[i] = fmt.Sprintf("gsr-it-shared-%s-%d", c.kind, i)
	}
	results := make([]sharedResult, 2*goroutines*phaseOps)
	var mu sync.Mutex
	phase := func(p int) {
		testkit.RunConcurrently(t, goroutines, func(g int) {
			for i := 0; i < phaseOps; i++ {
				op := p*phaseOps + i
				slot := g*2*phaseOps + op
				r := sharedResult{topic: names[(g*2*phaseOps+op)%len(names)]}
				r.rec = user{ID: fmt.Sprintf("g%d-op%d", g, op), Name: "shared", Age: g, Email: "s@example.com", Active: true,
					Tags: []string{fmt.Sprintf("op%d", op)}}
				r.frame, r.err = ser.Serialize(r.topic, spec.record(r.rec))
				if r.err == nil && c.decode {
					r.got, r.err = des.Deserialize(r.topic, r.frame)
				}
				mu.Lock()
				results[slot] = r
				mu.Unlock()
			}
		})
	}
	phase(0)
	if c.expire {
		clock.Advance(time.Duration(gsrcore.DefaultCacheTTLMillis)*time.Millisecond + time.Millisecond)
	}
	phase(1)

	versionOf := map[string]string{}
	for _, r := range results {
		require.NoError(t, r.err, "op of %s", r.rec.ID)
		f := assertFrame(t, r.frame, wire.CompressionZlib)
		require.True(t, bytes.Equal(spec.body(t, r.rec), f.Body), "%s: the body holds another goroutine's record", r.rec.ID)
		if prev, ok := versionOf[r.topic]; ok {
			require.Equal(t, prev, f.VersionID, "version id of %s", r.topic)
		}
		versionOf[r.topic] = f.VersionID
		if c.decode {
			require.IsType(t, spec.wantType, r.got)
			assertRecordEqual(t, spec.want(r.rec), r.got)
			assertView(t, carried(c.kind, r.rec), viewOf(t, r.got))
		}
	}
	distinct := map[string]bool{}
	for _, id := range versionOf {
		distinct[id] = true
	}
	require.Len(t, distinct, len(names), "one version id for each name")

	require.Equal(t, len(names), h.Fake.Count("CreateSchema"), "one CreateSchema for each name")
	assertCreatedDefinitions(t, h, spec.definition)
	for _, name := range names {
		id, found := h.Fake.VersionIDFor(testRegistryName, name, spec.definition)
		require.True(t, found, "the fake holds no version of %s for the literal definition", name)
		require.Equal(t, versionOf[name], id, "version id of %s", name)
	}
	require.Zero(t, h.Fake.Count("RegisterSchemaVersion"))
	wantLookups := len(names)
	if c.expire {
		wantLookups *= 2
	}
	if c.cacheSize == 0 {
		require.Equal(t, wantLookups, h.Fake.Count("GetSchemaByDefinition"), "one lookup for each name and each expiry")
	} else {
		require.GreaterOrEqual(t, h.Fake.Count("GetSchemaByDefinition"), wantLookups, "a small cache looks up at least as often")
	}
}

// sharedCells returns the rows of the shared-instance product. Each row has
// its own leaf name, made of dimension values only. A row that an earlier
// loop made is not added again.
func sharedCells() []sharedCell {
	var cells []sharedCell
	seen := map[string]bool{}
	add := func(c sharedCell) {
		if !seen[c.name()] {
			seen[c.name()] = true
			cells = append(cells, c)
		}
	}
	// The cache-state matrix runs on one kind.
	for _, names := range []int{1, 4} {
		for _, size := range []int{0, 2} {
			for _, expire := range []bool{false, true} {
				for _, decode := range []bool{false, true} {
					add(sharedCell{"avro-generic", names, size, expire, decode})
				}
			}
		}
	}
	// The format axis runs each kind once, with four names, the default
	// cache and a decode. The Avro generic row is already in the matrix above.
	for _, kind := range matrixKinds {
		add(sharedCell{kind, 4, 0, false, true})
	}
	return cells
}

// TestInProcessMatrix_LeafNamesAreUniqueDimensionValues keeps every leaf name
// of the two products distinct. A repeated name would get a "#01" suffix,
// which is not a dimension value and would run one configuration twice.
func TestInProcessMatrix_LeafNamesAreUniqueDimensionValues(t *testing.T) {
	var names []string
	for _, c := range matrixCells() {
		names = append(names, "matrix/"+c.name())
	}
	for _, c := range sharedCells() {
		names = append(names, "shared/"+c.name())
	}
	seen := map[string]bool{}
	for _, name := range names {
		require.False(t, seen[name], "leaf name %q occurs twice", name)
		require.NotContains(t, name, "#", "leaf name %q holds a suffix that is not a dimension value", name)
		seen[name] = true
	}
	// 16 cache-state rows plus the five kinds that the matrix does not hold.
	require.Len(t, sharedCells(), 16+len(matrixKinds)-1)
}

// TestMultiThreadedIntegrationSuite keeps its name. It runs shared
// serializer and deserializer instances on 16 goroutines.
func TestMultiThreadedIntegrationSuite(t *testing.T) {
	scenarioGate(t, false, true)
	for _, c := range sharedCells() {
		t.Run(c.name(), func(t *testing.T) { runSharedCell(t, c) })
	}
}
