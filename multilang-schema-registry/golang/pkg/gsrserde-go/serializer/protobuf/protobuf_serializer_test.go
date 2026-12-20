package protobuf

import (
	"fmt"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/testhelpers"
)

// createProtobufConfig creates a Configuration object for Protobuf tests
func createProtobufConfig() *common.Configuration {
	return testkit.Config(common.DataFormatProtobuf, nil)
}

func mustNewProtobufSerializer(t testing.TB, config *common.Configuration) *ProtobufSerializer {
	t.Helper()
	return testkit.MustNew(t, NewProtobufSerializer, config)
}

// newSerializer gives a row its own serializer, and so its own text cache.
func newSerializer(t testing.TB) *ProtobufSerializer {
	t.Helper()
	return mustNewProtobufSerializer(t, createProtobufConfig())
}

// dynFile compiles a file of messages that each hold one string field. The
// file is not registered, so rows never see each other's files.
func dynFile(t testing.TB, name string, messages ...string) protoreflect.FileDescriptor {
	t.Helper()
	file := &descriptorpb.FileDescriptorProto{Name: proto.String(name), Package: proto.String("dyn")}
	for _, m := range messages {
		file.MessageType = append(file.MessageType, &descriptorpb.DescriptorProto{
			Name: proto.String(m),
			Field: []*descriptorpb.FieldDescriptorProto{{
				Name: proto.String("value"), Number: proto.Int32(1), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
			}},
		})
	}
	fd, err := protodesc.NewFile(file, protoregistry.GlobalFiles)
	require.NoError(t, err)
	return fd
}

// dynMessage builds a message of a dynFile with its field set.
func dynMessage(fd protoreflect.FileDescriptor, name string) proto.Message {
	md := fd.Messages().ByName(protoreflect.Name(name))
	msg := dynamicpb.NewMessage(md)
	msg.Set(md.Fields().ByName("value"), protoreflect.ValueOfString("v"))
	return msg
}

// userImportMessage builds a message of a file that imports another file of
// the caller's own, which the serializer registers by name.
func userImportMessage(t testing.TB) proto.Message {
	t.Helper()
	files := &protoregistry.Files{}
	custom, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: proto.String("acme/custom.proto"), Package: proto.String("acme"),
		MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("Custom")}},
	}, files)
	require.NoError(t, err)
	require.NoError(t, files.RegisterFile(custom))
	fd, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: proto.String("user_import.proto"), Package: proto.String("dyn"),
		Dependency: []string{"acme/custom.proto"},
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Holder"),
			Field: []*descriptorpb.FieldDescriptorProto{{
				Name: proto.String("custom"), Number: proto.Int32(1),
				Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".acme.Custom"),
			}},
		}},
	}, files)
	require.NoError(t, err)
	md := fd.Messages().ByName("Holder")
	msg := dynamicpb.NewMessage(md)
	msg.Set(md.Fields().ByName("custom"), protoreflect.ValueOfMessage(dynamicpb.NewMessage(custom.Messages().ByName("Custom"))))
	return msg
}

// input is one value that the method grid passes to every method. Each row
// calls val for a value of its own.
type input struct {
	name     string
	val      func() any
	sentinel error  // every method reports it, and nil means a valid message.
	got      string // the type text in the "expected proto.Message" error.
	full     string // the full name of a valid message.
}

func fileProto() any { return &descriptorpb.FileDescriptorProto{Name: proto.String("valid.proto")} }

var inputs = []input{
	{name: "nil", val: func() any { return nil }, sentinel: ErrNilMessage},
	{name: "string", val: func() any { return "not a proto message" }, sentinel: ErrInvalidProtoMessage, got: "string"},
	{name: "int", val: func() any { return 42 }, sentinel: ErrInvalidProtoMessage, got: "int"},
	{name: "map", val: func() any { return map[string]int{"count": 42} }, sentinel: ErrInvalidProtoMessage, got: "map[string]int"},
	{name: "bytes", val: func() any { return []byte{1, 2, 3} }, sentinel: ErrInvalidProtoMessage, got: "[]uint8"},
	{name: "strings", val: func() any { return []string{"not", "proto"} }, sentinel: ErrInvalidProtoMessage, got: "[]string"},
	{name: "struct", val: func() any { return struct{ Value string }{"test"} }, sentinel: ErrInvalidProtoMessage, got: "struct { Value string }"},
	{name: "string-pointer", val: func() any { s := "x"; return &s }, sentinel: ErrInvalidProtoMessage, got: "*string"},
	{name: "FileDescriptorProto", val: fileProto, full: "google.protobuf.FileDescriptorProto"},
	{name: "DescriptorProto", val: func() any { return &descriptorpb.DescriptorProto{Name: proto.String("ValidMessage")} }, full: "google.protobuf.DescriptorProto"},
	{name: "dynamic", val: func() any { return testhelpers.GenerateTestProtoMessage() }, full: "test.TestMessage"},
}

func inputNamed(t testing.TB, name string) input {
	t.Helper()
	for _, in := range inputs {
		if in.name == name {
			return in
		}
	}
	require.FailNow(t, "no input named "+name)
	return input{}
}

// result is what one call of a method returns, reduced to what rows check.
type result struct {
	err  error
	none bool // the call returned no bytes or text.
	size int
}

// method is one of the four calls that take an arbitrary value.
type method struct {
	name    string
	as      func() any // a fresh errors.As target for the error type.
	minSize int        // the least size of a result for a valid message, or 0 for none.
	call    func(s *ProtobufSerializer, v any) result
}

var methods = []method{
	{"Serialize", func() any { return new(*ProtobufSerializationError) }, 1, func(s *ProtobufSerializer, v any) result {
		out, err := s.Serialize(v)
		return result{err, out == nil, len(out)}
	}},
	{"GetSchemaDefinition", func() any { return new(*ProtobufSerializationError) }, 11, func(s *ProtobufSerializer, v any) result {
		out, err := s.GetSchemaDefinition(v)
		return result{err, out == "", len(out)}
	}},
	{"ValidateObject", func() any { return new(*ProtobufValidationError) }, 0, func(s *ProtobufSerializer, v any) result {
		return result{err: s.ValidateObject(v), none: true}
	}},
	{"SetAdditionalSchemaInfo", func() any { return new(*ProtobufSerializationError) }, 0, func(s *ProtobufSerializer, v any) result {
		return result{err: s.SetAdditionalSchemaInfo(v, &gsrcore.Schema{}), none: true}
	}},
}

// errWant is the shape of an error that a row expects. Every typed error of
// the package must also match ErrGSR.
type errWant struct {
	is, isNot []error
	text      string
	as        any // a fresh errors.As target.
}

func checkErr(t testing.TB, err error, w errWant) {
	t.Helper()
	require.Error(t, err)
	assert.ErrorAs(t, err, w.as)
	assert.ErrorIs(t, err, gsrcore.ErrGSR)
	for _, target := range w.is {
		assert.ErrorIs(t, err, target)
	}
	for _, target := range w.isNot {
		assert.NotErrorIs(t, err, target)
	}
	if w.text != "" {
		assert.Contains(t, err.Error(), w.text)
	}
}

// wantInputError is the error that every method gives for a bad input. The
// chain holds the sentinel of the input and ErrInvalidProtobufPayload. It does
// not hold the other sentinel.
func wantInputError(in input, as any) errWant {
	want := errWant{is: []error{in.sentinel, gsrcore.ErrInvalidProtobufPayload}, as: as}
	if in.sentinel == ErrNilMessage {
		want.isNot = []error{ErrInvalidProtoMessage}
	} else {
		want.isNot = []error{ErrNilMessage}
		want.text = "expected proto.Message, got " + in.got + ":"
	}
	return want
}

// Every method is called with every kind of input. A bad input gives the typed
// error of the method with the sentinel of the input and no result. A valid
// message gives no error, and a result for the methods that return one.
func TestProtobufSerializer_MethodByInput(t *testing.T) {
	for _, m := range methods {
		t.Run(m.name, func(t *testing.T) {
			for _, in := range inputs {
				t.Run(in.name, func(t *testing.T) {
					res := m.call(newSerializer(t), in.val())
					if in.sentinel != nil {
						checkErr(t, res.err, wantInputError(in, m.as()))
						assert.True(t, res.none, "a failed call returns no result")
						return
					}
					require.NoError(t, res.err)
					if m.minSize > 0 {
						assert.False(t, res.none, "a valid message gives a result")
						assert.GreaterOrEqual(t, res.size, m.minSize)
					}
				})
			}
		})
	}
}

// SetAdditionalSchemaInfo checks its arguments in a fixed order: nil data,
// then a nil schema, then a non-proto value. Only then does it write the
// full name, and the format when it is empty.
func TestProtobufSerializer_SetAdditionalSchemaInfo_Rules(t *testing.T) {
	schemas := []struct {
		name  string
		build func() *gsrcore.Schema
	}{
		{"nil", func() *gsrcore.Schema { return nil }},
		{"empty", func() *gsrcore.Schema { return &gsrcore.Schema{} }},
		{"preset-format", func() *gsrcore.Schema { return &gsrcore.Schema{DataFormat: "EXISTING_FORMAT"} }},
		{"stale-info", func() *gsrcore.Schema { return &gsrcore.Schema{AdditionalInfo: "stale"} }},
	}
	for _, dataName := range []string{"nil", "string", "FileDescriptorProto", "DescriptorProto", "dynamic"} {
		for _, sc := range schemas {
			t.Run(dataName+"/"+sc.name, func(t *testing.T) {
				in, schema := inputNamed(t, dataName), sc.build()
				err := newSerializer(t).SetAdditionalSchemaInfo(in.val(), schema)
				asErr := new(*ProtobufSerializationError)
				switch {
				case in.sentinel == ErrNilMessage:
					checkErr(t, err, errWant{is: []error{ErrNilMessage}, as: asErr})
				case schema == nil:
					checkErr(t, err, errWant{text: "schema is nil", isNot: []error{ErrInvalidProtoMessage}, as: asErr})
				case in.sentinel != nil:
					checkErr(t, err, errWant{is: []error{ErrInvalidProtoMessage}, as: asErr})
				default:
					require.NoError(t, err)
					wantFormat := sc.build().DataFormat
					if wantFormat == "" {
						wantFormat = "PROTOBUF"
					}
					assert.Equal(t, in.full, schema.AdditionalInfo)
					assert.NotEmpty(t, schema.AdditionalInfo)
					assert.Equal(t, wantFormat, schema.DataFormat)
					return
				}
				if schema != nil {
					assert.Equal(t, sc.build(), schema, "a failed call leaves the schema as it was")
				}
			})
		}
	}
}

// corpusMessage is a message that every method must handle. text holds the
// parts that its registered schema text must contain.
type corpusMessage struct {
	name  string
	build func(testing.TB) proto.Message
	full  string
	text  []string
}

func descriptorFile(name string, message string) func(testing.TB) proto.Message {
	return func(testing.TB) proto.Message {
		return &descriptorpb.FileDescriptorProto{
			Name: proto.String(name), Package: proto.String("test"),
			MessageType: []*descriptorpb.DescriptorProto{{
				Name: proto.String(message),
				Field: []*descriptorpb.FieldDescriptorProto{{
					Name: proto.String("id"), Number: proto.Int32(1), Type: descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum(),
				}},
			}},
		}
	}
}

var corpus = []corpusMessage{
	{"generated", func(testing.TB) proto.Message { return testhelpers.GenerateTestProtoMessage() }, "test.TestMessage", []string{"message TestMessage"}},
	{"complex", func(testing.TB) proto.Message { return testhelpers.GenerateComplexTestMessage(12345, "complex-test") }, "test.ComplexTestMessage", []string{"message ComplexTestMessage"}},
	{"descriptor-file", descriptorFile("test.proto", "TestMessage"), "google.protobuf.FileDescriptorProto", []string{"message FileDescriptorProto"}},
	{"schema-test-file", descriptorFile("schema_test.proto", "SchemaTestMessage"), "google.protobuf.FileDescriptorProto", []string{"message FileDescriptorProto"}},
	{"DescriptorProto", func(testing.TB) proto.Message { return &descriptorpb.DescriptorProto{Name: proto.String("M")} }, "google.protobuf.DescriptorProto", []string{"message DescriptorProto"}},
	{"FieldDescriptorProto", func(testing.TB) proto.Message {
		return &descriptorpb.FieldDescriptorProto{Name: proto.String("f"), Number: proto.Int32(1), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()}
	}, "google.protobuf.FieldDescriptorProto", []string{"message FieldDescriptorProto"}},
	{"dynamic", func(t testing.TB) proto.Message {
		return dynMessage(dynFile(t, "corpus.proto", "Alpha", "Beta"), "Beta")
	}, "dyn.Beta", []string{"message Alpha", "message Beta"}},
	{"user-import", userImportMessage, "dyn.Holder", []string{`import "acme/custom.proto";`, "message Holder"}},
}

// Every message of the corpus goes through every method. The bytes of Serialize
// read back as an equal message and pass Validate. The schema text names the
// message, and the schema info carries its full name.
func TestProtobufSerializer_Corpus(t *testing.T) {
	checks := []struct {
		name  string
		check func(t *testing.T, s *ProtobufSerializer, msg proto.Message, row corpusMessage)
	}{
		{"Serialize", func(t *testing.T, s *ProtobufSerializer, msg proto.Message, _ corpusMessage) {
			out, err := s.Serialize(msg)
			require.NoError(t, err)
			require.NotEmpty(t, out)
			back := msg.ProtoReflect().New().Interface()
			require.NoError(t, proto.Unmarshal(out, back))
			assert.True(t, proto.Equal(msg, back), "the bytes read back as an equal message")
			assert.NoError(t, s.Validate("", out), "the bytes are well-formed")
		}},
		{"GetSchemaDefinition", func(t *testing.T, s *ProtobufSerializer, msg proto.Message, row corpusMessage) {
			text, err := s.GetSchemaDefinition(msg)
			require.NoError(t, err)
			for _, part := range row.text {
				assert.Contains(t, text, part)
			}
		}},
		{"ValidateObject", func(t *testing.T, s *ProtobufSerializer, msg proto.Message, _ corpusMessage) {
			assert.NoError(t, s.ValidateObject(msg))
		}},
		{"SetAdditionalSchemaInfo", func(t *testing.T, s *ProtobufSerializer, msg proto.Message, row corpusMessage) {
			schema := &gsrcore.Schema{}
			require.NoError(t, s.SetAdditionalSchemaInfo(msg, schema))
			assert.Equal(t, row.full, schema.AdditionalInfo)
			assert.Equal(t, "PROTOBUF", schema.DataFormat)
		}},
	}
	for _, row := range corpus {
		for _, m := range checks {
			t.Run(row.name+"/"+m.name, func(t *testing.T) {
				msg := row.build(t)
				require.NotNil(t, msg, "the fixture builds a message")
				m.check(t, newSerializer(t), msg, row)
			})
		}
	}
}

// The shared helper hands back as many messages as it is asked for, and every
// one of them goes through the serializer. The counts are literals, so the
// expected length does not come from the helper.
func TestProtobufSerializer_GenerateTestProtoMessages_Count(t *testing.T) {
	for _, row := range []struct {
		name  string
		count int
	}{
		{"count-0", 0},
		{"count-1", 1},
		{"count-3", 3},
	} {
		t.Run(row.name, func(t *testing.T) {
			messages := testhelpers.GenerateTestProtoMessages(row.count)
			require.Len(t, messages, row.count, "the helper returns the requested number of messages")
			s := newSerializer(t)
			for i, msg := range messages {
				require.NotNil(t, msg, "message %d", i)
				out, err := s.Serialize(msg)
				require.NoError(t, err, "message %d serializes", i)
				assert.NotEmpty(t, out, "message %d has bytes", i)
			}
		})
	}
}

// Validate walks the bytes as wire-format fields. Nil bytes fail with the nil
// sentinel, malformed bytes fail as a validation error, and the schema string
// never changes the outcome.
func TestProtobufSerializer_Validate_Bytes(t *testing.T) {
	wellFormed, err := proto.Marshal(&descriptorpb.FileDescriptorProto{Name: proto.String("v.proto"), Package: proto.String("test")})
	require.NoError(t, err)
	require.NotEmpty(t, wellFormed)
	varint := []byte{0x08, 0x96, 0x01}
	text := []byte{0x0A, 0x04, 't', 'e', 's', 't'}
	schemaStrings := []struct{ name, text string }{{"schema-empty", ""}, {"schema-text", "not a schema"}}
	classes := []struct {
		name   string
		data   []byte
		reject bool
	}{
		{"nil", nil, false},
		{"empty", []byte{}, false},
		{"varint", varint, false},
		{"string-field", text, false},
		{"two-fields", append(append([]byte{}, varint...), 0x12, 0x04, 't', 'e', 's', 't'), false},
		{"marshalled-message", wellFormed, false},
		{"wire-type-7", []byte{0x0F}, true},
		{"truncated-length", []byte{0x0A, 0x10, 0x01, 0x02, 0x03}, true},
		{"ascii-noise", []byte("not a proto message"), true},
		{"truncated-varint", []byte{0x08, 0x96}, true},
		{"field-number-0", []byte{0x00, 0x01}, true},
		{"balanced-group", []byte{0x0B, 0x0C}, false},
		{"unterminated-group", []byte{0x0B}, true},
		{"varint-11-bytes", []byte{0x08, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01}, true},
	}
	for _, class := range classes {
		for _, schema := range schemaStrings {
			t.Run(class.name+"/"+schema.name, func(t *testing.T) {
				err := newSerializer(t).Validate(schema.text, class.data)
				as := new(*ProtobufValidationError)
				switch {
				case class.data == nil:
					checkErr(t, err, errWant{is: []error{ErrNilMessage}, isNot: []error{ErrValidation}, as: as})
				case class.reject:
					checkErr(t, err, errWant{
						is:   []error{ErrValidation, gsrcore.ErrInvalidProtobufPayload},
						text: "bytes are not well-formed protobuf", as: as,
					})
				default:
					assert.NoError(t, err)
				}
			})
		}
	}
}

func TestNewProtobufSerializer(t *testing.T) {
	config := createProtobufConfig()
	serializer := mustNewProtobufSerializer(t, config)
	assert.NotNil(t, serializer, "NewProtobufSerializer should return a non-nil serializer")

	nilConfig, err := NewProtobufSerializer(nil)
	assert.Nil(t, nilConfig)
	assert.ErrorIs(t, err, common.ErrNilConfig)
}

func TestProtobufSerializer_ErrorTypes(t *testing.T) {
	// Test ProtobufSerializationError
	baseErr := fmt.Errorf("base error")
	serErr := &ProtobufSerializationError{
		Message: "test serialization error",
		Cause:   baseErr,
	}

	assert.Contains(t, serErr.Error(), "test serialization error", "Error message should contain message")
	assert.Contains(t, serErr.Error(), "base error", "Error message should contain cause")
	assert.Equal(t, baseErr, serErr.Unwrap(), "Unwrap should return cause")

	// Test ProtobufSerializationError without cause
	serErrNoCause := &ProtobufSerializationError{
		Message: "no cause error",
	}
	assert.Equal(t, "protobuf serialization error: no cause error", serErrNoCause.Error())
	assert.Nil(t, serErrNoCause.Unwrap(), "Unwrap should return nil when no cause")

	// Test ProtobufValidationError
	valErr := &ProtobufValidationError{
		Message: "test validation error",
		Cause:   baseErr,
	}

	assert.Contains(t, valErr.Error(), "test validation error", "Error message should contain message")
	assert.Contains(t, valErr.Error(), "base error", "Error message should contain cause")
	assert.Equal(t, baseErr, valErr.Unwrap(), "Unwrap should return cause")

	// Test ProtobufValidationError without cause
	valErrNoCause := &ProtobufValidationError{
		Message: "no cause validation error",
	}
	assert.Equal(t, "protobuf validation error: no cause validation error", valErrNoCause.Error())
	assert.Nil(t, valErrNoCause.Unwrap(), "Unwrap should return nil when no cause")
}

// BenchmarkProtobufSerializer_Serialize benchmarks the serialization performance
func BenchmarkProtobufSerializer_Serialize(b *testing.B) {
	config := createProtobufConfig()
	serializer := mustNewProtobufSerializer(b, config)

	// Setup test data
	testMsg := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("benchmark.proto"),
		Package: proto.String("benchmark"),
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("BenchmarkMessage"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{
						Name:   proto.String("id"),
						Number: proto.Int32(1),
						Type:   descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum(),
					},
					{
						Name:   proto.String("name"),
						Number: proto.Int32(2),
						Type:   descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
					},
				},
			},
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		result, err := serializer.Serialize(testMsg)
		if err != nil {
			b.Fatalf("Serialization failed: %v", err)
		}
		if len(result) == 0 {
			b.Fatal("Result should not be empty")
		}
	}
}

// BenchmarkProtobufSerializer_GetSchemaDefinition benchmarks schema definition extraction
func BenchmarkProtobufSerializer_GetSchemaDefinition(b *testing.B) {
	config := createProtobufConfig()
	serializer := mustNewProtobufSerializer(b, config)

	testMsg := &descriptorpb.FileDescriptorProto{
		Name:    proto.String("benchmark_schema.proto"),
		Package: proto.String("benchmark"),
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: proto.String("SchemaMessage"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{
						Name:   proto.String("value"),
						Number: proto.Int32(1),
						Type:   descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
					},
				},
			},
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		result, err := serializer.GetSchemaDefinition(testMsg)
		if err != nil {
			b.Fatalf("Schema definition failed: %v", err)
		}
		if len(result) == 0 {
			b.Fatal("Schema definition should not be empty")
		}
	}
}

// A second GetSchemaDefinition call for a message from the same file returns
// the cached text. The two results share backing storage, so the text was not
// generated again.
func TestProtobufSerializer_SchemaTextCached(t *testing.T) {
	serializer := mustNewProtobufSerializer(t, createProtobufConfig())
	msg := testhelpers.GenerateTestProtoMessage()

	first, err := serializer.GetSchemaDefinition(msg)
	require.NoError(t, err)
	require.NotEmpty(t, first)
	require.Equal(t, 1, serializer.schemaText.Len())

	second, err := serializer.GetSchemaDefinition(msg)
	require.NoError(t, err)

	assert.Equal(t, first, second)
	assert.Same(t, unsafe.StringData(first), unsafe.StringData(second),
		"the second call must return the cached string, not a regenerated one")
	assert.Equal(t, 1, serializer.schemaText.Len())
}

// schemaText returns the registered text of a message and fails the test on
// an error.
func schemaText(t testing.TB, s *ProtobufSerializer, msg proto.Message) string {
	t.Helper()
	text, err := s.GetSchemaDefinition(msg)
	require.NoError(t, err)
	return text
}

// The cache holds one text for each file. Messages of one file share it.
// Serializers do not share it. The cache keeps 200 files, and the oldest
// file is printed again when it comes back.
func TestProtobufSerializer_SchemaTextCache(t *testing.T) {
	rows := []struct {
		name string
		run  func(t *testing.T, s *ProtobufSerializer)
	}{
		{"same-message-twice", func(t *testing.T, s *ProtobufSerializer) {
			msg := testhelpers.GenerateComplexTestMessage(1, "n")
			first, second := schemaText(t, s, msg), schemaText(t, s, msg)
			assert.Same(t, unsafe.StringData(first), unsafe.StringData(second))
			assert.Equal(t, 1, s.schemaText.Len())
		}},
		{"two-messages-one-file", func(t *testing.T, s *ProtobufSerializer) {
			fd := dynFile(t, "pair.proto", "A", "B")
			a, b := schemaText(t, s, dynMessage(fd, "A")), schemaText(t, s, dynMessage(fd, "B"))
			assert.Same(t, unsafe.StringData(a), unsafe.StringData(b))
			assert.Equal(t, 1, s.schemaText.Len())
		}},
		{"two-files", func(t *testing.T, s *ProtobufSerializer) {
			one := schemaText(t, s, dynMessage(dynFile(t, "one.proto", "A"), "A"))
			two := schemaText(t, s, dynMessage(dynFile(t, "two.proto", "A"), "A"))
			assert.Equal(t, one, two, "the two files print the same text")
			assert.Equal(t, 2, s.schemaText.Len())
		}},
		{"two-serializers", func(t *testing.T, s *ProtobufSerializer) {
			other := newSerializer(t)
			msg := dynMessage(dynFile(t, "shared.proto", "A"), "A")
			first, second := schemaText(t, s, msg), schemaText(t, other, msg)
			assert.Equal(t, first, second)
			assert.NotSame(t, unsafe.StringData(first), unsafe.StringData(second))
			assert.Equal(t, 1, s.schemaText.Len())
			assert.Equal(t, 1, other.schemaText.Len())
		}},
		{"201-files", func(t *testing.T, s *ProtobufSerializer) {
			oldest := dynMessage(dynFile(t, "f000.proto", "A"), "A")
			first := schemaText(t, s, oldest)
			for i := 1; i <= 200; i++ {
				schemaText(t, s, dynMessage(dynFile(t, fmt.Sprintf("f%03d.proto", i), "A"), "A"))
			}
			assert.Equal(t, 200, s.schemaText.Len())
			again := schemaText(t, s, oldest)
			assert.Equal(t, first, again)
			assert.NotSame(t, unsafe.StringData(first), unsafe.StringData(again), "the oldest file was printed again")
			assert.Equal(t, 200, s.schemaText.Len())
		}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) { row.run(t, newSerializer(t)) })
	}
}

// Each typed error matches ErrGSR and its own sentinels, with or without a
// cause. A wrapped cause stays reachable. The other sentinels do not match.
func TestProtobufSerializer_ErrorChains(t *testing.T) {
	rows := []struct {
		name  string
		mk    func(cause error) error
		bare  []error // matched without a cause
		not   []error // never matched without a cause
		cause error   // reachable once wrapped
	}{
		{"serialization", func(c error) error { return &ProtobufSerializationError{Message: "m", Cause: c} },
			[]error{gsrcore.ErrGSR, ErrSerialization}, []error{ErrValidation}, ErrInvalidProtoMessage},
		{"validation", func(c error) error { return &ProtobufValidationError{Message: "m", Cause: c} },
			[]error{gsrcore.ErrGSR}, []error{ErrSerialization, ErrValidation}, ErrValidation},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			bare, wrapped := row.mk(nil), row.mk(row.cause)
			for _, target := range row.bare {
				assert.ErrorIs(t, bare, target)
			}
			for _, target := range row.not {
				assert.NotErrorIs(t, bare, target)
			}
			assert.ErrorIs(t, wrapped, row.cause)
			assert.ErrorIs(t, wrapped, gsrcore.ErrGSR)
		})
	}
}
