//go:build integration

package integration_tests

import (
	"errors"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	smithy "github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// Compatibility / evolution scenarios. Real cross-version compatibility
// enforcement happens on the Glue service side. fakeglue does NOT model
// Glue's BACKWARD / FORWARD / FULL compatibility-check semantics.

const (
	schemaV1 = `{"type":"record","name":"User","fields":[{"name":"id","type":"string"}]}`
	schemaV2 = `{"type":"record","name":"User","fields":[{"name":"id","type":"string"},{"name":"email","type":["null","string"],"default":null}]}`
	schemaV3 = `{"type":"record","name":"User","fields":[{"name":"id","type":"string"},{"name":"email","type":["null","string"],"default":null},{"name":"age","type":["null","int"],"default":null}]}`
)

// compatCase is one evolution scenario. Fresh encoders register the
// definitions in order under the mode. Writes counts the CreateSchema and
// RegisterSchemaVersion calls the fake must see.
type compatCase struct {
	name   string
	mode   string
	defs   []string
	writes int
}

var (
	compatBackward    = compatCase{"compat-18", "BACKWARD", []string{schemaV1, schemaV2}, 2}
	compatBackwardAll = compatCase{"compat-19", "BACKWARD_ALL", []string{schemaV1, schemaV2, schemaV3}, 3}
	compatForward     = compatCase{"compat-20", "FORWARD", []string{schemaV2, schemaV1}, 2}
	compatFull        = compatCase{"compat-21", "FULL", []string{schemaV1, schemaV2}, 2}
)

// runCompatibility is the body of the eight tests below. Each definition
// gets a new encoder, so the cache cannot hide a Glue call. The fake variant
// also checks the mode sent to CreateSchema and the write count. The _Real
// variants run only on real Glue and the plain names only on the fake, so a
// real run never bills twice.
func runCompatibility(t *testing.T, real bool, tc compatCase) {
	t.Parallel()
	scenarioGate(t, real, !real)
	base := tc.name
	if real {
		requireAWSIntegration(t)
		base += "-real"
	}
	h := newGlueHandle(t)
	schemaName := randomGlueName(t, base)
	if real {
		h.Cleanup.TrackSchema(testRegistryName, schemaName)
	}
	dec := newDecoder(t, h)

	for i, def := range tc.defs {
		enc := newEncoder(t, h, func(o *gsrcore.GsrEncoderOptions) { o.Compatibility = tc.mode })
		encoded, err := enc.Encode([]byte("payload"), schemaName, schemaOf(schemaName, def, "AVRO"))
		require.NoError(t, err, "iteration %d (Compatibility=%s) encode", i+1, tc.mode)

		decoded, err := dec.Decode(encoded)
		require.NoError(t, err, "iteration %d decode", i+1)
		require.Equal(t, []byte("payload"), decoded)
	}
	if real {
		return
	}
	writes := h.Fake.Count("CreateSchema") + h.Fake.Count("RegisterSchemaVersion")
	require.Equal(t, tc.writes, writes, "every definition must reach Glue once")
	for _, call := range h.Fake.Calls() {
		if in, ok := call.Input.(*glue.CreateSchemaInput); ok {
			require.Equal(t, tc.mode, string(in.Compatibility), "mode sent to CreateSchema")
		}
	}
}

func TestCompatibility_BackwardV1ToV2(t *testing.T) { runCompatibility(t, false, compatBackward) }
func TestCompatibility_BackwardAll_ThreeVersions(t *testing.T) {
	runCompatibility(t, false, compatBackwardAll)
}
func TestCompatibility_ForwardV2ToV1(t *testing.T)       { runCompatibility(t, false, compatForward) }
func TestCompatibility_FullBothDirections(t *testing.T)  { runCompatibility(t, false, compatFull) }
func TestCompatibility_BackwardV1ToV2_Real(t *testing.T) { runCompatibility(t, true, compatBackward) }
func TestCompatibility_BackwardAll_ThreeVersions_Real(t *testing.T) {
	runCompatibility(t, true, compatBackwardAll)
}
func TestCompatibility_ForwardV2ToV1_Real(t *testing.T)      { runCompatibility(t, true, compatForward) }
func TestCompatibility_FullBothDirections_Real(t *testing.T) { runCompatibility(t, true, compatFull) }

// TestCompatibility_IncompatibleRejected_Real is the requiresReal companion.
// Against real Glue.
func TestCompatibility_IncompatibleRejected_Real(t *testing.T) {
	t.Parallel()
	scenarioGate(t, true, false)
	h := newGlueHandle(t)

	schemaName := randomGlueName(t, "compat-22-real")
	h.Cleanup.TrackSchema("default-registry", schemaName)

	enc, err := gsrcore.NewGsrEncoderForTest(h.Client, gsrcore.GsrEncoderOptions{
		RegistryName:                  "default-registry",
		Compatibility:                 "BACKWARD",
		SchemaAutoRegistrationEnabled: true,
	})
	require.NoError(t, err)

	_, err = enc.Encode([]byte("payload-v1"), schemaName, &gsrcore.Schema{
		SchemaDefinition: schemaV1,
		SchemaName:       schemaName,
		DataFormat:       "AVRO",
	})
	require.NoError(t, err, "v1 should register cleanly")

	// v2-incompatible: rename "id" → "userId", a non-default-bearing
	// required field swap. BACKWARD requires consumers using v2 schema
	// to read v1 data; renaming a required field breaks that.
	incompatibleV2 := `{"type":"record","name":"User","fields":[{"name":"userId","type":"string"}]}`
	encFresh, err := gsrcore.NewGsrEncoderForTest(h.Client, gsrcore.GsrEncoderOptions{
		RegistryName:                  "default-registry",
		Compatibility:                 "BACKWARD",
		SchemaAutoRegistrationEnabled: true,
	})
	require.NoError(t, err)
	_, err = encFresh.Encode([]byte("payload-v2"), schemaName, &gsrcore.Schema{
		SchemaDefinition: incompatibleV2,
		SchemaName:       schemaName,
		DataFormat:       "AVRO",
	})
	require.Error(t, err, "real Glue must reject incompatible v2 under BACKWARD compatibility")

	// Code-plain require.Error here passes on ANY error. A transient
	// ThrottlingException or IAM-denied would falsely satisfy the test and we'd
	// ship a regression where the encoder silently dropped server-side
	// compatibility enforcement.
	var inv *types.InvalidInputException
	if errors.As(err, &inv) {
		return // valid; this is the explicit Glue type for compat rejection
	}
	var apiErr smithy.APIError
	require.True(t, errors.As(err, &apiErr),
		"compatibility-rejection error must wrap a typed Glue / smithy error (got %T: %v)", err, err)
	require.NotEqual(t, "ThrottlingException", apiErr.ErrorCode(),
		"ThrottlingException is not a valid compatibility-rejection — re-run after throttling clears")
	lowerMsg := strings.ToLower(apiErr.ErrorMessage())
	require.True(t,
		strings.Contains(lowerMsg, "compat") || strings.Contains(lowerMsg, "invalid"),
		"compatibility-rejection error message must mention compatibility or invalid input (got code=%q msg=%q)",
		apiErr.ErrorCode(), apiErr.ErrorMessage())
}

func ptr[T any](v T) *T { return &v }
