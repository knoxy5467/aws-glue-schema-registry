package gluefake

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/require"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

const (
	stored    = "default-registry"
	knownName = "known"
	knownDef  = "def-1"
	seededID  = "00000000-0000-0000-0000-000000000001"
)

// lookup looks a definition up. A nil registry leaves RegistryName unset.
func lookup(f *Fake, registry *string, name, def string) (string, error) {
	out, err := f.GetSchemaByDefinition(context.Background(), &glue.GetSchemaByDefinitionInput{
		SchemaId:         &types.SchemaId{RegistryName: registry, SchemaName: aws.String(name)},
		SchemaDefinition: aws.String(def),
	})
	if err != nil {
		return "", err
	}
	return aws.ToString(out.SchemaVersionId), nil
}

// notFoundMsg requires an EntityNotFound error and returns its message.
func notFoundMsg(t *testing.T, err error) string {
	t.Helper()
	require.Error(t, err)
	var enf *types.EntityNotFoundException
	require.ErrorAs(t, err, &enf)
	return aws.ToString(enf.Message)
}

// createKnown stores the known schema through CreateSchema.
func createKnown(t *testing.T, f *Fake, tags map[string]string) string {
	t.Helper()
	created, err := f.CreateSchema(context.Background(), &glue.CreateSchemaInput{
		RegistryId:       &types.RegistryId{RegistryName: aws.String(stored)},
		SchemaName:       aws.String(knownName),
		SchemaDefinition: aws.String(knownDef),
		DataFormat:       types.DataFormatAvro,
		Tags:             tags,
	})
	require.NoError(t, err)
	return aws.ToString(created.SchemaVersionId)
}

func TestFakeSatisfiesInterface(t *testing.T) {
	var _ gsrcore.GlueClient = (*Fake)(nil)
	var _ gsrcore.GlueClient = (*Scripted)(nil)
}

func TestCreateSchemaThenLookup(t *testing.T) {
	f := New()
	ctx := context.Background()
	id := createKnown(t, f, map[string]string{"team": "a"})
	require.NotEmpty(t, id)

	got, err := lookup(f, aws.String(stored), knownName, knownDef)
	require.NoError(t, err)
	require.Equal(t, id, got)

	ver, err := f.GetSchemaVersion(ctx, &glue.GetSchemaVersionInput{SchemaVersionId: aws.String(id)})
	require.NoError(t, err)
	require.Equal(t, knownDef, aws.ToString(ver.SchemaDefinition))
	require.Equal(t, types.DataFormatAvro, ver.DataFormat)
	require.Equal(t, SchemaARN(stored, knownName), aws.ToString(ver.SchemaArn))

	tags, err := f.GetTags(ctx, &glue.GetTagsInput{ResourceArn: ver.SchemaArn})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"team": "a"}, tags.Tags)
	tags.Tags["team"] = "changed"
	again, _ := f.GetTags(ctx, &glue.GetTagsInput{ResourceArn: ver.SchemaArn})
	require.Equal(t, "a", again.Tags["team"], "GetTags must return a copy")
	require.Equal(t, 1, f.Count("CreateSchema"))
	require.Equal(t, 1, f.Count("GetSchemaByDefinition"))
	require.Equal(t, 1, f.Count("GetSchemaVersion"))
	require.Equal(t, map[string]int{"CreateSchema": 1, "GetSchemaByDefinition": 1, "GetSchemaVersion": 1, "GetTags": 2}, f.Snapshot(), "no other method was called")
}

// Glue and the Java client use these messages. The encoder picks CreateSchema
// or RegisterSchemaVersion from them.
func TestNotFoundMessagesFollowGlue(t *testing.T) {
	byDef := func(name, def string) func(f *Fake) error {
		return func(f *Fake) error { _, err := lookup(f, aws.String(stored), name, def); return err }
	}
	cases := []struct {
		name string
		call func(f *Fake) error
		want string
	}{
		{"lookup/schema=unknown", byDef("unknown", knownDef), SchemaNotFound},
		{"lookup/schema=known/def=def-2", byDef(knownName, "def-2"), SchemaVersionNotFound},
		{"GetSchemaVersion/id=unknown", func(f *Fake) error {
			_, err := f.GetSchemaVersion(context.Background(), &glue.GetSchemaVersionInput{SchemaVersionId: aws.String("no-such-version")})
			return err
		}, SchemaVersionNotFound},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := New()
			createKnown(t, f, nil)
			require.Equal(t, c.want, notFoundMsg(t, c.call(f)))
		})
	}
}

func TestFake_CountsEachMethod(t *testing.T) {
	ctx := context.Background()
	id := aws.String(seededID)
	calls := map[string]func(f *Fake) any{
		"GetSchemaByDefinition": func(f *Fake) any {
			in := &glue.GetSchemaByDefinitionInput{}
			_, _ = f.GetSchemaByDefinition(ctx, in)
			return in
		},
		"GetSchemaVersion": func(f *Fake) any {
			in := &glue.GetSchemaVersionInput{SchemaVersionId: id}
			_, _ = f.GetSchemaVersion(ctx, in)
			return in
		},
		"CreateSchema": func(f *Fake) any {
			in := &glue.CreateSchemaInput{SchemaName: aws.String("s")}
			_, _ = f.CreateSchema(ctx, in)
			return in
		},
		"RegisterSchemaVersion": func(f *Fake) any {
			in := &glue.RegisterSchemaVersionInput{}
			_, _ = f.RegisterSchemaVersion(ctx, in)
			return in
		},
		"PutSchemaVersionMetadata": func(f *Fake) any {
			in := &glue.PutSchemaVersionMetadataInput{SchemaVersionId: id}
			_, _ = f.PutSchemaVersionMetadata(ctx, in)
			return in
		},
		"QuerySchemaVersionMetadata": func(f *Fake) any {
			in := &glue.QuerySchemaVersionMetadataInput{SchemaVersionId: id}
			_, _ = f.QuerySchemaVersionMetadata(ctx, in)
			return in
		},
		"GetTags": func(f *Fake) any {
			in := &glue.GetTagsInput{}
			_, _ = f.GetTags(ctx, in)
			return in
		},
	}
	for method, call := range calls {
		t.Run("method="+method, func(t *testing.T) {
			f := New()
			in := call(f)
			require.Equal(t, 1, f.Count(method))
			snap := f.Snapshot()
			require.Equal(t, map[string]int{method: 1}, snap)
			snap[method] = 99
			require.Equal(t, 1, f.Count(method), "Snapshot must return a copy")
			require.Equal(t, []Call{{Method: method, Input: in}}, f.Calls())
			require.Same(t, in, f.Calls()[0].Input)
		})
	}
}

func TestFake_Knobs(t *testing.T) {
	ctx := context.Background()
	errForced := errors.New("forced")
	statuses := func(f *Fake, n int) (out []types.SchemaVersionStatus, err error) {
		for i := 0; i < n && err == nil; i++ {
			var v *glue.GetSchemaVersionOutput
			if v, err = f.GetSchemaVersion(ctx, &glue.GetSchemaVersionInput{SchemaVersionId: aws.String(seededID)}); err == nil {
				out = append(out, v.Status)
			}
		}
		return out, err
	}
	pending, available := types.SchemaVersionStatusPending, types.SchemaVersionStatusAvailable
	register := func(f *Fake) (types.SchemaVersionStatus, error) {
		out, err := f.RegisterSchemaVersion(ctx, &glue.RegisterSchemaVersionInput{
			SchemaId:         &types.SchemaId{RegistryName: aws.String(stored), SchemaName: aws.String(knownName)},
			SchemaDefinition: aws.String("def-2"),
		})
		if err != nil {
			return "", err
		}
		return out.Status, nil
	}
	cases := []struct {
		name  string
		set   func(f *Fake)
		check func(t *testing.T, f *Fake)
	}{
		{"ForceRegisterPending", func(f *Fake) { f.ForceRegisterPending = true }, func(t *testing.T, f *Fake) {
			status, err := register(f)
			require.NoError(t, err)
			require.Equal(t, pending, status)
			got, err := statuses(f, 1)
			require.NoError(t, err)
			require.Equal(t, []types.SchemaVersionStatus{available}, got, "only the pending count delays AVAILABLE")
		}},
		{"ForcePendingCount=2", func(f *Fake) { f.ForcePendingCount = 2 }, func(t *testing.T, f *Fake) {
			got, err := statuses(f, 3)
			require.NoError(t, err)
			require.Equal(t, []types.SchemaVersionStatus{pending, pending, available}, got)
		}},
		{"ForceGetVersionError+ForcePendingCount=1", func(f *Fake) {
			f.ForceGetVersionError, f.ForcePendingCount = errForced, 1
		}, func(t *testing.T, f *Fake) {
			_, err := statuses(f, 1)
			require.ErrorIs(t, err, errForced)
			require.Equal(t, 1, f.ForcePendingCount, "the error must not use up the pending count")
		}},
		{"ForceCreateError", func(f *Fake) { f.ForceCreateError = errForced }, func(t *testing.T, f *Fake) {
			_, err := f.CreateSchema(ctx, &glue.CreateSchemaInput{SchemaName: aws.String("new"), SchemaDefinition: aws.String("d")})
			require.ErrorIs(t, err, errForced)
			_, ok := f.VersionIDFor("", "new", "d")
			require.False(t, ok, "a failed CreateSchema must store nothing")
		}},
		{"ForceGetSchemaError", func(f *Fake) { f.ForceGetSchemaError = errForced }, func(t *testing.T, f *Fake) {
			_, err := f.GetSchemaByDefinition(ctx, &glue.GetSchemaByDefinitionInput{
				SchemaId:         &types.SchemaId{RegistryName: aws.String(stored), SchemaName: aws.String(knownName)},
				SchemaDefinition: aws.String(knownDef),
			})
			require.ErrorIs(t, err, errForced, "the error wins over a stored schema")
		}},
		{"ForceRegisterError", func(f *Fake) { f.ForceRegisterError = errForced }, func(t *testing.T, f *Fake) {
			_, err := register(f)
			require.ErrorIs(t, err, errForced)
			_, ok := f.VersionIDFor(stored, knownName, "def-2")
			require.False(t, ok, "a failed RegisterSchemaVersion must store nothing")
		}},
	}
	for _, c := range cases {
		t.Run("knob="+c.name, func(t *testing.T) {
			f := New()
			f.Seed(stored, knownName, knownDef, types.DataFormatAvro, seededID)
			c.set(f)
			c.check(t, f)
		})
	}
}

func TestFake_Metadata(t *testing.T) {
	ctx := context.Background()
	f := New()
	f.Seed(stored, knownName, knownDef, types.DataFormatAvro, seededID)
	put := func(id, k, v string) error {
		_, err := f.PutSchemaVersionMetadata(ctx, &glue.PutSchemaVersionMetadataInput{
			SchemaVersionId:  aws.String(id),
			MetadataKeyValue: &types.MetadataKeyValuePair{MetadataKey: aws.String(k), MetadataValue: aws.String(v)},
		})
		return err
	}
	for _, kv := range [][2]string{{"k", "v1"}, {"k", "v2"}, {"k", "v1"}, {"x", "y"}} {
		require.NoError(t, put(seededID, kv[0], kv[1]))
	}
	var enf *types.EntityNotFoundException
	require.ErrorAs(t, put("no-such-version", "k", "v"), &enf)
	require.Equal(t, SchemaVersionNotFound, aws.ToString(enf.Message))

	query := func(filters ...types.MetadataKeyValuePair) map[string]types.MetadataInfo {
		out, err := f.QuerySchemaVersionMetadata(ctx, &glue.QuerySchemaVersionMetadataInput{
			SchemaVersionId: aws.String(seededID), MetadataList: filters,
		})
		require.NoError(t, err)
		return out.MetadataInfoMap
	}
	k := types.MetadataInfo{MetadataValue: aws.String("v1"),
		OtherMetadataValueList: []types.OtherMetadataValueListItem{{MetadataValue: aws.String("v2")}}}
	x := types.MetadataInfo{MetadataValue: aws.String("y")}
	require.Equal(t, map[string]types.MetadataInfo{"k": k, "x": x}, query(), "a repeated pair is kept once")
	require.Equal(t, map[string]types.MetadataInfo{"x": x}, query(types.MetadataKeyValuePair{MetadataKey: aws.String("x")}))
	require.Equal(t, map[string]types.MetadataInfo{"k": {MetadataValue: aws.String("v2")}},
		query(types.MetadataKeyValuePair{MetadataKey: aws.String("k"), MetadataValue: aws.String("v2")}))
}

// TestFake_LookupKeyGrid stores one schema and looks it up by every registry,
// name and definition. Only the exact triple finds it.
func TestFake_LookupKeyGrid(t *testing.T) {
	registries := map[string]*string{"default-registry": aws.String(stored), "other-registry": aws.String("other-registry"), "nil": nil}
	for regName, reg := range registries {
		for _, name := range []string{knownName, "other"} {
			for _, def := range []string{knownDef, "def-2"} {
				t.Run(fmt.Sprintf("registry=%s/name=%s/def=%s", regName, name, def), func(t *testing.T) {
					f := New()
					f.Seed(stored, knownName, knownDef, types.DataFormatAvro, seededID)
					sameSchema := regName == "default-registry" && name == knownName
					wantID, wantMsg := "", SchemaNotFound
					switch {
					case sameSchema && def == knownDef:
						wantID, wantMsg = seededID, ""
					case sameSchema:
						wantMsg = SchemaVersionNotFound
					}
					id, err := lookup(f, reg, name, def)
					require.Equal(t, wantID, id)
					if wantMsg == "" {
						require.NoError(t, err)
						return
					}
					require.Equal(t, wantMsg, notFoundMsg(t, err))
				})
			}
		}
	}
}

// TestFake_FormatInheritanceGrid registers a second version under every
// registry and name. It inherits the prior format only from its own schema.
func TestFake_FormatInheritanceGrid(t *testing.T) {
	for _, prior := range []types.DataFormat{types.DataFormatAvro, types.DataFormatJson, types.DataFormatProtobuf} {
		for _, registry := range []string{stored, "other-registry"} {
			for _, name := range []string{knownName, "other"} {
				t.Run(fmt.Sprintf("prior=%s/registry=%s/name=%s", prior, registry, name), func(t *testing.T) {
					ctx := context.Background()
					f := New()
					f.Seed(stored, knownName, knownDef, prior, seededID)
					reg, err := f.RegisterSchemaVersion(ctx, &glue.RegisterSchemaVersionInput{
						SchemaId:         &types.SchemaId{RegistryName: aws.String(registry), SchemaName: aws.String(name)},
						SchemaDefinition: aws.String("def-2"),
					})
					require.NoError(t, err)
					ver, err := f.GetSchemaVersion(ctx, &glue.GetSchemaVersionInput{SchemaVersionId: reg.SchemaVersionId})
					require.NoError(t, err)
					var want types.DataFormat
					if registry == stored && name == knownName {
						want = prior
					}
					require.Equal(t, want, ver.DataFormat)
				})
			}
		}
	}
}
