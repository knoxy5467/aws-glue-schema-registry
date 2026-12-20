//lint:file-ignore SA1019 The native form is parsed with jhump, as protoschema does.

package protoschematest_test

import (
	"fmt"
	"testing"

	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/desc/protoparse"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/pairwise"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema"
	pst "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema/protoschematest"
)

// The fixtures must be valid input for protoschema, or the tests that use
// them would test the fixtures.
func TestFixtures_Parse(t *testing.T) {
	texts := map[string]string{
		"nested": pst.NestedSchema, "rich proto2": pst.RichProto2, "rich proto3": pst.RichProto3,
		"named": pst.SchemaWithName(3), "simple": pst.SimpleMessage("Simple"),
		"base64": pst.Base64Of(t, pst.RichProto3),
	}
	for name, text := range texts {
		t.Run(name, func(t *testing.T) {
			_, err := protoschema.Parse(text)
			require.NoError(t, err)
		})
	}
	entry, err := protoschema.NewCache(2).Get(pst.NestedSchema)
	require.NoError(t, err)
	require.Equal(t, pst.NestedNames, entry.Names())
	require.NotEqual(t, pst.SchemaWithName(1), pst.SchemaWithName(2))
}

// Each import row links in both forms, and the Holder field has the row's
// type. Each form is its own subtest.
func TestSupportedImports_LinkInBothForms(t *testing.T) {
	require.Len(t, pst.SupportedImports, 28)
	for _, c := range pst.SupportedImports {
		t.Run(c.Path, func(t *testing.T) {
			forms := []struct {
				name string
				text func(t *testing.T) string
			}{
				{"form=text", func(*testing.T) string { return c.Text() }},
				{"form=base64", func(t *testing.T) string { return pst.EncodeFile(t, c.File()) }},
			}
			for _, form := range forms {
				t.Run(form.name, func(t *testing.T) {
					file, err := protoschema.Parse(form.text(t))
					require.NoError(t, err)
					require.Equal(t, c.Path, file.GetDependencies()[0].GetName())
					field := file.FindMessage("uses.Holder").FindFieldByName("value")
					switch {
					case c.TypeName == "":
						require.Nil(t, field.GetMessageType())
					case c.IsEnum:
						require.Equal(t, c.TypeName, field.GetEnumType().GetFullyQualifiedName())
					default:
						require.Equal(t, c.TypeName, field.GetMessageType().GetFullyQualifiedName())
					}
				})
			}
		})
	}
}

// The Java form must parse through protoschema and the native form through
// the plain parser, and both must give a map field. The layouts come from an
// all-pairs grid over the five layout dimensions. Each form is its own
// subtest, and the leaf name holds the value of every dimension.
func TestMapText_BothFormsGiveAMap(t *testing.T) {
	packages := []string{"maps.demo", ""}
	packageNames := []string{"maps.demo", "none"}
	values := []pst.ValueKind{pst.ValueInt64, pst.ValueString, pst.ValueMessage, pst.ValueEnum, pst.ValueTimestamp}
	valueNames := []string{"int64", "string", "message", "enum", "timestamp"}
	befores := []pst.Preceding{pst.PrecedingNone, pst.PrecedingEnum, pst.PrecedingOneof, pst.PrecedingEmptyMessage}
	beforeNames := []string{"none", "enum", "oneof", "empty-message"}
	refs := []pst.RefStyle{pst.RefQualified, pst.RefHolder, pst.RefBare}
	refNames := []string{"qualified", "holder", "bare"}
	for _, r := range pairwise.Generate(len(values), len(packages), 3, len(befores), len(refs)) {
		l := pst.MapLayout{Value: values[r[0]], Package: packages[r[1]], Depth: r[2], Before: befores[r[3]], Ref: refs[r[4]]}
		name := fmt.Sprintf("value=%s/package=%s/depth=%d/before=%s/ref=%s",
			valueNames[r[0]], packageNames[r[1]], r[2], beforeNames[r[3]], refNames[r[4]])
		holder := "Holder"
		for _, outer := range []string{"Mid", "Outer"}[2-l.Depth:] {
			holder = outer + "." + holder
		}
		if l.Package != "" {
			holder = l.Package + "." + holder
		}
		t.Run(name, func(t *testing.T) {
			t.Run("form=java", func(t *testing.T) {
				java, err := protoschema.Parse(pst.JavaMapText(l))
				require.NoError(t, err, pst.JavaMapText(l))
				require.True(t, java.FindMessage(holder).FindFieldByName("labels").IsMap())
			})
			t.Run("form=native", func(t *testing.T) {
				native := parseNative(t, pst.NativeMapText(l))
				require.True(t, native.FindMessage(holder).FindFieldByName("labels").IsMap())
			})
		})
	}
}

// Twelve key types are legal map keys; enum, message, bytes, float and double
// are not. Both forms agree on which is which. Each key and form is its own
// subtest.
func TestMapText_KeyTypes(t *testing.T) {
	legal := []string{"string", "int32", "int64", "uint32", "uint64", "sint32", "sint64", "fixed32", "fixed64", "sfixed32", "sfixed64", "bool"}
	for _, k := range legal {
		l := pst.MapLayout{Package: "maps.demo", Key: k}
		t.Run("legal/key="+k, func(t *testing.T) {
			t.Run("form=java", func(t *testing.T) {
				_, err := protoschema.Parse(pst.JavaMapText(l))
				require.NoError(t, err)
			})
			t.Run("form=native", func(t *testing.T) {
				parseNative(t, pst.NativeMapText(l))
			})
		})
	}
	for _, k := range []string{"double", "float", "bytes", "enum", "message"} {
		l := pst.MapLayout{Package: "maps.demo", Key: k}
		t.Run("illegal/key="+k, func(t *testing.T) {
			t.Run("form=java", func(t *testing.T) {
				_, err := protoschema.Parse(pst.JavaMapText(l))
				require.ErrorContains(t, err, "cannot be a map key")
			})
		})
	}
}

func parseNative(t *testing.T, text string) *desc.FileDescriptor {
	t.Helper()
	files, err := protoparse.Parser{Accessor: protoparse.FileContentsFromMap(map[string]string{"n.proto": text})}.ParseFiles("n.proto")
	require.NoError(t, err, text)
	return files[0]
}

func TestLRUModel(t *testing.T) {
	m := &pst.LRUModel{Cap: 2}
	steps := []struct {
		key     string
		hit     bool
		evicted string
	}{{"a", false, ""}, {"b", false, ""}, {"a", true, ""}, {"c", false, "b"}, {"b", false, "a"}, {"c", true, ""}}
	for i, s := range steps {
		hit, evicted := m.Access(s.key)
		require.Equal(t, s.hit, hit, "step %d", i)
		require.Equal(t, s.evicted, evicted, "step %d", i)
	}
	require.Equal(t, []string{"b", "c"}, m.Keys())
}
