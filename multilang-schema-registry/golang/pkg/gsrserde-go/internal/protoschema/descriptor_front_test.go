package protoschema

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/dynamicpb"

	pst "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema/protoschematest"
)

// nativeMessages are the messages of the two rich schemas, with their map entries.
var nativeMessages = []struct{ schema, text, name string }{
	{"proto2", pst.RichProto2, "rich.Outer"}, {"proto2", pst.RichProto2, "rich.Outer.Inner"}, {"proto2", pst.RichProto2, "rich.Outer.CountsEntry"},
	{"proto3", pst.RichProto3, "rich3.Item"}, {"proto3", pst.RichProto3, "rich3.Item.ChildrenEntry"},
}

// checkNative compares the protodesc conversion of a message with the parser's descriptor.
func checkNative(t *testing.T, text, fullName, check string) {
	t.Helper()
	entry, err := NewCache(4).Get(text)
	require.NoError(t, err, t.Name())
	native, ok := entry.MessageDescriptor(fullName)
	require.True(t, ok, t.Name())
	parsedMessage, ok := entry.ByName(fullName)
	require.True(t, ok, t.Name())
	parsed := parsedMessage.UnwrapMessage()
	require.NotNil(t, entry.nativeFiles, "%s: the conversion fell back to the parser", t.Name())
	assert.Equal(t, fullName, string(native.FullName()), t.Name())

	switch check {
	case "descriptor-proto":
		assert.False(t, native == parsed, "%s: must come from the protodesc conversion", t.Name())
		assert.True(t, proto.Equal(protodesc.ToDescriptorProto(parsed), protodesc.ToDescriptorProto(native)), "%s: descriptor differs", t.Name())
	case "field-flags":
		require.Equal(t, parsed.Fields().Len(), native.Fields().Len(), t.Name())
		for i := 0; i < native.Fields().Len(); i++ {
			nf, pf := native.Fields().Get(i), parsed.Fields().Get(i)
			assert.Equal(t, pf.HasPresence(), nf.HasPresence(), "%s.%s presence", t.Name(), nf.Name())
			assert.Equal(t, pf.IsPacked(), nf.IsPacked(), "%s.%s packed", t.Name(), nf.Name())
			assert.Equal(t, pf.Cardinality(), nf.Cardinality(), "%s.%s cardinality", t.Name(), nf.Name())
		}
	case "wire-decode":
		wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(pst.Populated(parsed, 2))
		require.NoError(t, err, t.Name())
		viaNative, viaParsed := dynamicpb.NewMessage(native), dynamicpb.NewMessage(parsed)
		require.NoError(t, proto.Unmarshal(wire, viaNative), t.Name())
		require.NoError(t, proto.Unmarshal(wire, viaParsed), t.Name())
		again, err := proto.MarshalOptions{Deterministic: true}.Marshal(viaNative)
		require.NoError(t, err, t.Name())
		assert.Equal(t, wire, again, "%s: the wire changed in the native message", t.Name())
		for i := 0; i < parsed.Fields().Len(); i++ {
			assert.Equal(t, viaParsed.Has(parsed.Fields().Get(i)), viaNative.Has(native.Fields().Get(i)), "%s.%s is set", t.Name(), parsed.Fields().Get(i).Name())
		}
	}
}

// The conversion of each rich message gives the descriptor, field flags and wire decoding of the parser.
func TestEntry_NativeDescriptor(t *testing.T) {
	for _, m := range nativeMessages {
		for _, check := range []string{"descriptor-proto", "field-flags", "wire-decode"} {
			t.Run("schema="+m.schema+"/message="+m.name+"/check="+check, func(t *testing.T) { checkNative(t, m.text, m.name, check) })
		}
	}
}

func TestEntry_MessageDescriptorDecodesLikeParserDescriptor(t *testing.T) {
	entry, err := NewCache(4).Get(pst.RichProto3)
	require.NoError(t, err)
	native, ok := entry.MessageDescriptor("rich3.Item")
	require.True(t, ok)
	parsed, ok := entry.ByName("rich3.Item")
	require.True(t, ok)

	// id="x", qty=0 (present), tags=["a","b"].
	wire := []byte{0x0a, 0x01, 'x', 0x10, 0x00, 0x1a, 0x01, 'a', 0x1a, 0x01, 'b'}
	viaNative, viaParsed := dynamicpb.NewMessage(native), dynamicpb.NewMessage(parsed.UnwrapMessage())
	require.NoError(t, proto.Unmarshal(wire, viaNative))
	require.NoError(t, proto.Unmarshal(wire, viaParsed))

	a, err := proto.MarshalOptions{Deterministic: true}.Marshal(viaNative)
	require.NoError(t, err)
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(viaParsed)
	require.NoError(t, err)
	assert.Equal(t, b, a)
	assert.True(t, viaNative.Has(native.Fields().ByName("qty")), "explicit presence of an optional proto3 field")
}

func TestEntry_MessageDescriptorFallsBackToParserDescriptor(t *testing.T) {
	entry, err := NewCache(4).Get(pst.NestedSchema)
	require.NoError(t, err)
	// A failed conversion leaves no converted files.
	entry.nativeOnce.Do(func() {})

	got, ok := entry.MessageDescriptor("B.A")
	require.True(t, ok)
	parsed, _ := entry.ByName("B.A")
	assert.Equal(t, parsed.UnwrapMessage(), got)

	_, ok = entry.MessageDescriptor("missing.Name")
	assert.False(t, ok)
}

func TestEntry_MessageDescriptorIsStable(t *testing.T) {
	entry, err := NewCache(4).Get(pst.NestedSchema)
	require.NoError(t, err)
	first, ok := entry.MessageDescriptor("B")
	require.True(t, ok)
	second, ok := entry.MessageDescriptor("B")
	require.True(t, ok)
	assert.Equal(t, first, second)
}

func TestCache_HitInFrontSlotKeepsSchemaRecent(t *testing.T) {
	c := NewCache(3)
	hot, err := c.Get(pst.SchemaWithName(0))
	require.NoError(t, err)

	// Each new schema would evict the hot one if its hits left it idle. The
	// hits refresh recency about one time in 64, so 2000 of them make a miss
	// practically impossible.
	for i := 1; i < 12; i++ {
		_, err := c.Get(pst.SchemaWithName(i))
		require.NoError(t, err)
		for j := 0; j < 2000; j++ {
			again, err := c.Get(pst.SchemaWithName(0))
			require.NoError(t, err)
			require.Same(t, hot, again)
		}
	}
	assert.Equal(t, 3, c.Len())
}

func TestCache_GetFillsFrontSlot(t *testing.T) {
	c := NewCache(4)
	e, err := c.Get(pst.NestedSchema)
	require.NoError(t, err)
	assert.Same(t, e, c.front[frontIndex(pst.NestedSchema)].Load())

	// A hit on the front slot does not allocate.
	allocs := testing.AllocsPerRun(100, func() {
		if _, err := c.Get(pst.NestedSchema); err != nil {
			t.Fatal(err)
		}
	})
	assert.Zero(t, allocs)
}

// An entry that the LRU evicts before the front store must not stay in a front slot.
func TestCache_EvictionBeforePublishLeavesNoFrontEntry(t *testing.T) {
	a, b := pst.SchemaWithName(1), pst.SchemaWithName(2)
	for name, lookupHit := range map[string]bool{"lookup hit": true, "fresh parse": false} {
		t.Run(name, func(t *testing.T) {
			c := NewCache(1)
			if lookupHit {
				_, err := c.Get(a)
				require.NoError(t, err)
				for i := range c.front {
					c.front[i].Store(nil)
				}
			}
			c.beforePublish = func() {
				c.beforePublish = nil
				c.entries.Add(b, &Entry{text: b})
			}
			e, err := c.Get(a)
			require.NoError(t, err)
			require.NotNil(t, e)

			assert.Equal(t, 1, c.Len())
			for i := range c.front {
				assert.NotSame(t, e, c.front[i].Load(), "slot %d keeps the evicted entry", i)
			}
		})
	}
}

// stressRow is a concurrent run. Every goroutine reads the texts in turn, and
// each text has the given number of messages.
type stressRow struct {
	name               string
	goroutines, rounds int
	size, messages     int
	texts              []string
}

// checkStress runs the row. Every Get returns an entry with the expected message
// count. Afterwards the cache is within its size, no front slot holds an entry
// that the LRU dropped, and a text read again returns one entry.
func checkStress(t *testing.T, row stressRow) {
	t.Helper()
	c := NewCache(row.size)
	var wg sync.WaitGroup
	for g := 0; g < row.goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < row.rounds; i++ {
				e, err := c.Get(row.texts[(g*7+i)%len(row.texts)])
				if !assert.NoError(t, err, "%s: goroutine %d round %d", t.Name(), g, i) || !assert.NotNil(t, e, "%s: goroutine %d round %d", t.Name(), g, i) {
					return
				}
				assert.Equal(t, row.messages, e.Len(), "%s: goroutine %d round %d", t.Name(), g, i)
			}
		}(g)
	}
	wg.Wait()

	assert.LessOrEqual(t, c.Len(), row.size, t.Name())
	resident := map[*Entry]bool{}
	for _, key := range c.entries.Keys() {
		e, ok := c.entries.Peek(key)
		require.True(t, ok, t.Name())
		resident[e] = true
	}
	for i := range c.front {
		if e := c.front[i].Load(); e != nil {
			assert.True(t, resident[e], "%s: slot %d holds an entry the LRU dropped", t.Name(), i)
		}
	}
	final, err := c.Get(row.texts[0])
	require.NoError(t, err, t.Name())
	for i := 0; i < 3; i++ {
		again, err := c.Get(row.texts[0])
		require.NoError(t, err, t.Name())
		assert.Same(t, final, again, t.Name())
	}
}

// The cache stays correct under concurrent reads. The rows read one text, more
// texts than the cache holds, and an import that each goroutine links first.
func TestCache_Stress(t *testing.T) {
	var many []string
	for i := 0; i < 9; i++ {
		many = append(many, pst.SchemaWithName(i))
	}
	rows := []stressRow{
		{name: "one-text-16-goroutines", goroutines: 16, rounds: 1, size: 8, messages: 4, texts: []string{pst.NestedSchema}},
		{name: "nine-texts-in-four-slots", goroutines: 8, rounds: 300, size: 4, messages: 1, texts: many},
		{name: "six-texts-in-two-slots", goroutines: 8, rounds: 200, size: 2, messages: 1, texts: many[:6]},
		{name: "import-linked-by-every-goroutine", goroutines: 8, rounds: 1, size: 4, messages: 1,
			texts: []string{pst.EncodeFile(t, pst.ImportingFile("google/type/interval.proto", ".google.type.Interval"))}},
	}
	for _, row := range rows {
		t.Run("row="+row.name, func(t *testing.T) { checkStress(t, row) })
	}
}
