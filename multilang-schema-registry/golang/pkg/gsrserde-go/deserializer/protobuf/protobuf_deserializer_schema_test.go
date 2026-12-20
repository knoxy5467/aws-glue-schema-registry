package protobuf

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/testhelpers"
)

// A resolution cell sets which message a call decodes into. Its axes are the
// mode, the configured type, the wire name and the schema text. POJO mode
// without a template adds the resolver and the allowlist.
type resolution struct{ mode, typ, wire, text, resolver, allow string }

func (c resolution) name() string {
	n := fmt.Sprintf("mode=%s/type=%s/wire=%s/schema=%s", c.mode, c.typ, c.wire, c.text)
	if c.resolver != "" {
		n += "/resolver=" + c.resolver + "/allow=" + c.allow
	}
	return n
}

func resolutions() []resolution {
	var out []resolution
	for _, wire := range []string{"unset", "A", "B", "absent"} {
		for _, text := range []string{"AB", "onlyB", "unparseable"} {
			for _, typ := range []string{"none", "A", "B"} {
				out = append(out, resolution{"dynamic", typ, wire, text, "", ""})
			}
			for _, typ := range []string{"A", "B"} {
				out = append(out, resolution{"pojo", typ, wire, text, "", ""})
			}
			for _, res := range []string{"global", "onlyA", "empty"} {
				for _, allow := range []string{"unset", "onlyA", "other"} {
					out = append(out, resolution{"pojo", "none", wire, text, res, allow})
				}
			}
		}
	}
	return out
}

var (
	wireNames = map[string]string{"unset": "", "A": nameA, "B": nameB, "absent": nameGone}
	typeNames = map[string]string{"none": "", "A": nameA, "B": nameB}
	// defines lists the messages that each schema text holds.
	defines = map[string][]string{"AB": {nameA, nameB}, "onlyB": {nameB}, "unparseable": nil}
	// registered lists the types that each resolver holds.
	registered = map[string][]string{"global": {nameA, nameB}, "onlyA": {nameA}, "empty": nil}
	// allowlists holds the protobufMessageAllowlist value of each allow axis
	// value. An empty list allows every name.
	allowlists = map[string]string{"unset": "", "onlyA": nameA, "other": "other.Message"}
	goTypes    = map[string]string{nameA: "*wrapperspb.StringValue", nameB: "*wrapperspb.Int32Value"}
)

// Java parses the schema text first (ProtobufDeserializer.java:72-73). Go
// checks the allowlist first. Both reject the frame.
const devAllowFirst = "the allowlist is checked before the schema text is parsed"

// knownDeviation names each cell that fails the spec today, with its reason.
// The cell asserts today's outcome. A fix removes the entries.
var knownDeviation = map[string]string{
	"mode=pojo/type=none/wire=A/schema=onlyB/resolver=empty/allow=other":             devAllowFirst,
	"mode=pojo/type=none/wire=A/schema=onlyB/resolver=global/allow=other":            devAllowFirst,
	"mode=pojo/type=none/wire=A/schema=onlyB/resolver=onlyA/allow=other":             devAllowFirst,
	"mode=pojo/type=none/wire=A/schema=unparseable/resolver=empty/allow=other":       devAllowFirst,
	"mode=pojo/type=none/wire=A/schema=unparseable/resolver=global/allow=other":      devAllowFirst,
	"mode=pojo/type=none/wire=A/schema=unparseable/resolver=onlyA/allow=other":       devAllowFirst,
	"mode=pojo/type=none/wire=B/schema=unparseable/resolver=empty/allow=onlyA":       devAllowFirst,
	"mode=pojo/type=none/wire=B/schema=unparseable/resolver=empty/allow=other":       devAllowFirst,
	"mode=pojo/type=none/wire=B/schema=unparseable/resolver=global/allow=onlyA":      devAllowFirst,
	"mode=pojo/type=none/wire=B/schema=unparseable/resolver=global/allow=other":      devAllowFirst,
	"mode=pojo/type=none/wire=B/schema=unparseable/resolver=onlyA/allow=onlyA":       devAllowFirst,
	"mode=pojo/type=none/wire=B/schema=unparseable/resolver=onlyA/allow=other":       devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=AB/resolver=empty/allow=onlyA":           devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=AB/resolver=empty/allow=other":           devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=AB/resolver=global/allow=onlyA":          devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=AB/resolver=global/allow=other":          devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=AB/resolver=onlyA/allow=onlyA":           devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=AB/resolver=onlyA/allow=other":           devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=onlyB/resolver=empty/allow=onlyA":        devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=onlyB/resolver=empty/allow=other":        devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=onlyB/resolver=global/allow=onlyA":       devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=onlyB/resolver=global/allow=other":       devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=onlyB/resolver=onlyA/allow=onlyA":        devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=onlyB/resolver=onlyA/allow=other":        devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=unparseable/resolver=empty/allow=onlyA":  devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=unparseable/resolver=empty/allow=other":  devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=unparseable/resolver=global/allow=onlyA": devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=unparseable/resolver=global/allow=other": devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=unparseable/resolver=onlyA/allow=onlyA":  devAllowFirst,
	"mode=pojo/type=none/wire=absent/schema=unparseable/resolver=onlyA/allow=other":  devAllowFirst,
}

// allowed reports whether the allowlist of a cell lets the name through.
func (c resolution) allowed(name string) bool {
	list := allowlists[c.allow]
	return list == "" || list == name
}

// expected is the rule table, written from the documented behavior. With
// today set it follows what the code does where that differs from the spec.
func (c resolution) expected(today bool) outcome {
	wire, typ := wireNames[c.wire], typeNames[c.typ]
	unparseable := c.text == "unparseable"
	inText := func(n string) bool { return slices.Contains(defines[c.text], n) }
	decoded := func(n string) outcome {
		if c.mode == "dynamic" {
			return outcome{goType: "*dynamicpb.Message", name: protoreflect.FullName(n)}
		}
		return outcome{goType: goTypes[n], name: protoreflect.FullName(n)}
	}
	mismatch := []error{ErrDescriptorMismatch, gsrcore.ErrInvalidProtobufPayload, gsrcore.ErrGSR}

	if wire == "" {
		switch {
		case typ == "" && c.mode == "dynamic":
			return fault(ErrNilDescriptor, "message descriptor cannot be nil")
		case typ == "":
			return fault(ErrMissingProtobufPOJOType, "POJO requires ProtobufPOJOMessage")
		case unparseable:
			return fault(ErrInvalidSchema)
		case !inText(typ):
			return outcome{is: mismatch, texts: []string{typ}}
		}
		return decoded(typ)
	}
	denied := outcome{is: []error{ErrProtobufTypeNotAllowed, gsrcore.ErrInvalidProtobufPayload, gsrcore.ErrGSR}, texts: []string{wire}}
	registry := typ == "" && c.mode == "pojo"
	switch {
	case typ != "" && typ != wire:
		return outcome{is: mismatch, texts: []string{typ, wire}}
	case registry && today && !c.allowed(wire):
		return denied
	case unparseable:
		return fault(ErrInvalidSchema)
	case !inText(wire):
		return fault(ErrMessageDescriptorNotFound, wire)
	case registry && !c.allowed(wire):
		return denied
	case registry && !slices.Contains(registered[c.resolver], wire):
		return outcome{is: []error{ErrProtobufTypeNotRegistered, ErrMissingProtobufPOJOType, gsrcore.ErrGSR}, texts: []string{wire}}
	}
	return decoded(wire)
}

// config builds the extra keys of a cell. The template is nil unless the
// cell sets one.
func (c resolution) config(t *testing.T) (extra map[string]any, template proto.Message) {
	extra = map[string]any{}
	types := &protoregistry.Types{}
	if c.mode == "pojo" {
		extra[common.ProtobufMessageTypeKey] = common.ProtobufMessageTypePOJO
	}
	switch {
	case c.mode == "dynamic" && c.typ != "none":
		extra[common.ProtobufMessageDescriptorKey] = map[string]protoreflect.MessageDescriptor{"A": descA, "B": descB}[c.typ]
	case c.mode == "pojo" && c.typ != "none":
		template = map[string]proto.Message{"A": &wrapperspb.StringValue{}, "B": &wrapperspb.Int32Value{}}[c.typ]
		extra[common.ProtobufPOJOTypeKey] = template
		extra[common.ProtobufTypeResolverKey] = types
	case c.resolver == "onlyA":
		require.NoError(t, types.RegisterMessage((&wrapperspb.StringValue{}).ProtoReflect().Type()))
		extra[common.ProtobufTypeResolverKey] = types
	case c.resolver == "empty":
		extra[common.ProtobufTypeResolverKey] = types
	}
	if list := allowlists[c.allow]; list != "" {
		extra[common.GSRConfigPathKey] = map[string]string{"protobufMessageAllowlist": list}
	}
	return extra, template
}

func TestProtobufDeserializer_DescriptorResolution(t *testing.T) {
	for _, c := range resolutions() {
		t.Run(c.name(), func(t *testing.T) {
			extra, template := c.config(t)
			schema := &gsrcore.Schema{SchemaDefinition: schemaTexts[c.text], DataFormat: "PROTOBUF", AdditionalInfo: wireNames[c.wire]}
			d := newDeserializer(t, extra)
			assert.Equal(t, c.mode == "pojo", d.config.ProtobufMessageType == common.ProtobufMessageTypePOJO)
			assert.Equal(t, template != nil, d.config.ProtobufPOJOMessage != nil)
			got, err := decode(t, d, bodyA, schema)
			want := c.expected(false)
			if now := c.expected(true); !reflect.DeepEqual(want, now) {
				assert.Contains(t, knownDeviation, c.name(), "the cell differs from the spec and needs an entry")
				want = now
			} else {
				assert.NotContains(t, knownDeviation, c.name(), "the cell meets the spec, so its entry must go")
			}
			want.check(t, got, err)
			if want.goType == "" {
				return
			}
			m := got.(proto.Message).ProtoReflect()
			if want.name == nameA {
				assert.Equal(t, secret, m.Get(m.Descriptor().Fields().ByNumber(1)).String())
				assert.Empty(t, m.GetUnknown())
			} else {
				assert.Equal(t, string(bodyA), string(m.GetUnknown()), "bytes written as A are unknown fields of B")
			}
			if template != nil {
				assert.NotSame(t, template, got)
				assert.True(t, proto.Equal(template, template.ProtoReflect().New().Interface()), "the template is not changed")
			}
		})
	}
}

// Every knownDeviation key names a cell whose spec outcome differs from
// today's, and every such cell has a key with a reason.
func TestProtobufDeserializer_KnownDeviationsNameCells(t *testing.T) {
	differs := map[string]bool{}
	for _, c := range resolutions() {
		if !reflect.DeepEqual(c.expected(false), c.expected(true)) {
			differs[c.name()] = true
		}
	}
	for key, reason := range knownDeviation {
		assert.True(t, differs[key], "%q does not name a deviating cell", key)
		assert.Contains(t, []string{devAllowFirst}, reason)
	}
	for name := range differs {
		assert.Contains(t, knownDeviation, name)
	}
	assert.Len(t, knownDeviation, len(differs))
}

// A content cell checks the decoded fields, the unknown fields and the
// re-marshaled bytes. The bodies come from protowire, not from the library.
type content struct {
	name, text, msg string
	body, unknown   []byte
	again           []byte // expected re-marshal; the body when nil
	want            map[int]any
	configured      bool
}

func contents() []content {
	nested := cat(wString(1, "n"), wVarint(2, 9))
	test := cat(wVarint(1, 150), wString(2, "bob"), wVarint(3, 1), wString(4, "a"), wString(4, "b"), wBytes(5, nested))
	another := cat(wString(1, "d"), wDouble(2, 2.5))
	unknown := wVarint(99, 7)
	type population struct {
		name          string
		body, unknown []byte
		want          map[int]any
	}
	testAll := map[int]any{1: int64(150), 2: "bob", 3: true, 4: []string{"a", "b"}, 5: map[int]any{1: "n", 2: int64(9)}}
	anotherAll := map[int]any{1: "d", 2: 2.5}
	nestedAll := map[int]any{1: "n", 2: int64(9)}
	messages := []struct {
		msg  string
		pops []population
	}{
		{"test.TestMessage", []population{
			{"empty", []byte{}, nil, map[int]any{}},
			{"one-field", wVarint(1, 150), nil, map[int]any{1: int64(150)}},
			{"all-fields", test, nil, testAll},
			{"all-fields+unknown", cat(test, unknown), unknown, testAll},
		}},
		{"test.AnotherMessage", []population{
			{"empty", []byte{}, nil, map[int]any{}},
			{"one-field", wString(1, "d"), nil, map[int]any{1: "d"}},
			{"all-fields", another, nil, anotherAll},
			{"all-fields+unknown", cat(another, unknown), unknown, anotherAll},
		}},
		{"test.TestMessage.NestedMessage", []population{
			{"empty", []byte{}, nil, map[int]any{}},
			{"all-fields+unknown", cat(nested, unknown), unknown, nestedAll},
		}},
	}
	var out []content
	for _, m := range messages {
		for _, p := range m.pops {
			for _, configured := range []bool{false, true} {
				mode := map[bool]string{false: "none", true: "configured"}[configured]
				out = append(out, content{
					name: fmt.Sprintf("message=%s/population=%s/descriptor=%s", strings.TrimPrefix(m.msg, "test."), p.name, mode),
					text: testhelpers.CreateTestProtoSchema(), msg: m.msg, body: p.body, unknown: p.unknown, want: p.want, configured: configured,
				})
			}
		}
	}
	out = append(out,
		content{name: "shape=no-package/field=int64", text: `syntax = "proto3"; message Simple { int64 value = 1; }`, msg: "Simple",
			body: []byte{0x08, 0x96, 0x01}, want: map[int]any{1: int64(150)}},
		content{name: "shape=no-package/field=string", text: `syntax = "proto3"; message StringMsg { string text = 1; }`, msg: "StringMsg",
			body: []byte{0x0A, 0x04, 't', 'e', 's', 't'}, want: map[int]any{1: "test"}},
		content{name: "shape=explicit-zero", text: testhelpers.CreateTestProtoSchema(), msg: "test.TestMessage",
			body: []byte{0x08, 0x00}, again: []byte{}, want: map[int]any{}},
	)
	// The generator writes fields in map order, so the re-marshal is canonical.
	for i, msg := range testhelpers.GenerateTestProtoMessages(3) {
		body, err := proto.Marshal(msg)
		if err != nil {
			panic(err)
		}
		out = append(out, content{name: fmt.Sprintf("generated/index=%d", i), text: testhelpers.CreateTestProtoSchema(),
			msg: "test.TestMessage", body: body, want: map[int]any{1: int64(12345), 2: "test-message", 3: true},
			again: cat(wVarint(1, 12345), wString(2, "test-message"), wVarint(3, 1))})
	}
	return out
}

// fieldsOf lists the populated fields of a message by number.
func fieldsOf(m protoreflect.Message) map[int]any {
	out := map[int]any{}
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList():
			var list []string
			for i := 0; i < v.List().Len(); i++ {
				list = append(list, v.List().Get(i).String())
			}
			out[int(fd.Number())] = list
		case fd.Message() != nil:
			out[int(fd.Number())] = fieldsOf(v.Message())
		case fd.Kind() == protoreflect.StringKind:
			out[int(fd.Number())] = v.String()
		case fd.Kind() == protoreflect.BoolKind:
			out[int(fd.Number())] = v.Bool()
		case fd.Kind() == protoreflect.DoubleKind:
			out[int(fd.Number())] = v.Float()
		default:
			out[int(fd.Number())] = v.Int()
		}
		return true
	})
	return out
}

func TestProtobufDeserializer_DecodeContent(t *testing.T) {
	for _, c := range contents() {
		t.Run(c.name, func(t *testing.T) {
			var extra map[string]any
			if c.configured {
				entry, err := protoschema.Lookup(c.text)
				require.NoError(t, err)
				desc, ok := entry.MessageDescriptor(c.msg)
				require.True(t, ok)
				extra = map[string]any{common.ProtobufMessageDescriptorKey: desc}
			}
			schema := &gsrcore.Schema{SchemaDefinition: c.text, DataFormat: "PROTOBUF", AdditionalInfo: c.msg}
			got, err := decode(t, newDeserializer(t, extra), c.body, schema)
			outcome{goType: "*dynamicpb.Message", name: protoreflect.FullName(c.msg)}.check(t, got, err)
			m, ok := got.(*dynamicpb.Message)
			require.True(t, ok)
			assert.Equal(t, c.want, fieldsOf(m))
			assert.Equal(t, string(c.unknown), string(m.GetUnknown()))
			again, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
			require.NoError(t, err)
			wantAgain := c.body
			if c.again != nil {
				wantAgain = c.again
			}
			assert.Equal(t, wantAgain, again)
		})
	}
}
