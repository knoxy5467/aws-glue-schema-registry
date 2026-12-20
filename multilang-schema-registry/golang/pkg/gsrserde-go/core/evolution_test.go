// Unit tests for schema evolution and the cached-second-encode round-trip
// for (BACKWARD / BACKWARD_ALL / FORWARD / FULL compatibility) and the
// (EntityNotFoundException + auto-register fall-through).

package gsrserde

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
)

// TestEncoder_EntityNotFound_TwoEncodes_OnlyOneCreateSchema pins the
// full-round-trip contract.
func TestEncoder_EntityNotFound_TwoEncodes_OnlyOneCreateSchema(t *testing.T) {
	const (
		schemaName       = "evo-item25-schema"
		schemaDefinition = `{"type":"string"}`
		dataFormat       = "JSON"
	)
	createdVersionID := testUUIDString

	enc, mockClient := newEncoderWithMock(t, true)

	// GetSchemaByDefinition returns EntityNotFoundException only on the
	// first encode; the second encode is expected to never call it
	// (cache hit). Wiring it as a standing expectation (no .Once()) is
	// safe because we assert the cumulative call count, not the queue.
	mockClient.On("GetSchemaByDefinition", mock.Anything, mock.Anything).
		Return((*glue.GetSchemaByDefinitionOutput)(nil), newEntityNotFoundError())
	mockClient.On("CreateSchema", mock.Anything, mock.Anything).
		Return(&glue.CreateSchemaOutput{
			SchemaVersionId:     &createdVersionID,
			LatestSchemaVersion: ptrInt64(1),
		}, nil)

	schema := &Schema{
		SchemaName:       schemaName,
		SchemaDefinition: schemaDefinition,
		DataFormat:       dataFormat,
	}

	// First encode: cache miss → fall-through path.
	firstOut, err := enc.Encode([]byte("payload-1"), "topic", schema)
	require.NoError(t, err, "first encode must succeed via auto-register fall-through")
	require.GreaterOrEqual(t, len(firstOut), WireFormatHeaderSize,
		"first encode must produce a full wire-format prefix (%d bytes) plus payload", WireFormatHeaderSize)

	mockClient.AssertNumberOfCalls(t, "GetSchemaByDefinition", 1)
	mockClient.AssertNumberOfCalls(t, "CreateSchema", 1)

	// Second encode: same (schemaName, dataFormat) → cached path. The
	// encoder MUST NOT invoke either Glue API again. AssertNumberOfCalls
	// is cumulative across the whole test, so the expected counts stay
	// at 1, not 0.
	secondOut, err := enc.Encode([]byte("payload-2"), "topic", schema)
	require.NoError(t, err, "second encode must succeed from the cached version-id")
	require.GreaterOrEqual(t, len(secondOut), WireFormatHeaderSize,
		"second encode must produce a full wire-format prefix (%d bytes) plus payload", WireFormatHeaderSize)

	mockClient.AssertNumberOfCalls(t, "GetSchemaByDefinition", 1)
	mockClient.AssertNumberOfCalls(t, "CreateSchema", 1)

	// Bytes [2..17] (the 16-byte UUID portion of the wire-format header — see
	// wire_format.go layout comment) must be identical across both encodes.
	firstUUIDBytes := firstOut[2:WireFormatHeaderSize]
	secondUUIDBytes := secondOut[2:WireFormatHeaderSize]
	require.True(t, bytes.Equal(firstUUIDBytes, secondUUIDBytes),
		"wire-format UUID portion must be identical across two encodes of the same schema (first=%x, second=%x)",
		firstUUIDBytes, secondUUIDBytes)
}

// Shared schema fixtures for the wire-flow tests. Each is a
// minimal JSON-formatted Avro record; v2 adds one optional field to v1, v3
// adds a second optional field on top of v2.
const (
	evolutionSchemaName = "evo-evolution-schema"
	evolutionV1Def      = `{"type":"record","name":"Payload","namespace":"evo","fields":[{"name":"id","type":"string"}]}`
	evolutionV2Def      = `{"type":"record","name":"Payload","namespace":"evo","fields":[{"name":"id","type":"string"},{"name":"note","type":["null","string"],"default":null}]}`
	evolutionV3Def      = `{"type":"record","name":"Payload","namespace":"evo","fields":[{"name":"id","type":"string"},{"name":"note","type":["null","string"],"default":null},{"name":"flag","type":["null","boolean"],"default":null}]}`

	evolutionUUIDV1 = "11111111-1111-1111-1111-111111111111"
	evolutionUUIDV2 = "22222222-2222-2222-2222-222222222222"
	evolutionUUIDV3 = "33333333-3333-3333-3333-333333333333"
)

type evolutionStep struct {
	def, uuid string
	payload   []byte
}

var (
	evolutionV1 = evolutionStep{evolutionV1Def, evolutionUUIDV1, []byte(`{"id":"v1"}`)}
	evolutionV2 = evolutionStep{evolutionV2Def, evolutionUUIDV2, []byte(`{"id":"v2","note":null}`)}
	evolutionV3 = evolutionStep{evolutionV3Def, evolutionUUIDV3, []byte(`{"id":"v3","note":null,"flag":null}`)}
)

// TestEvolution_WireFlow is a table of version flows. The encoder never reads the
// compatibility mode, so the modes differ only by version order and count.
// Each step encodes on a fresh encoder whose lookup misses, so it calls
// CreateSchema. The frame must carry that step's version id, and no two
// steps may share a prefix.
func TestEvolution_WireFlow(t *testing.T) {
	rows := []struct {
		mode, order string
		steps       []evolutionStep
	}{
		{"BACKWARD", "v1,v2", []evolutionStep{evolutionV1, evolutionV2}},
		{"BACKWARD_ALL", "v1,v2,v3", []evolutionStep{evolutionV1, evolutionV2, evolutionV3}},
		{"FORWARD", "v2,v1", []evolutionStep{evolutionV2, evolutionV1}},
		{"FULL", "v1,v2", []evolutionStep{evolutionV1, evolutionV2}},
	}
	for _, r := range rows {
		name := "compatibility=" + r.mode + "/order=" + r.order
		t.Run(name, func(t *testing.T) {
			// The steps form one sequence: each later step checks its
			// prefix against every earlier one.
			seen := map[string]int{}
			previous := ""
			for i, step := range r.steps {
				t.Run(fmt.Sprintf("step=%d", i), func(t *testing.T) {
					label := fmt.Sprintf("%s/step=%d", name, i)
					s := &gluefake.Scripted{
						OnGetSchemaByDefinition:    lookupReturns(nil, newEntityNotFoundError()),
						OnCreateSchema:             createReturns(&glue.CreateSchemaOutput{SchemaVersionId: aws.String(step.uuid)}, nil),
						OnPutSchemaVersionMetadata: gluefake.AcceptsMetadata,
					}
					enc := newScriptedEncoder(t, s, withAutoRegister(), withCompatibility(r.mode))

					out, err := enc.Encode(step.payload, "topic",
						&Schema{SchemaName: evolutionSchemaName, SchemaDefinition: step.def, DataFormat: "AVRO"})
					require.NoError(t, err, "%s: encode must auto-register through CreateSchema", label)
					require.GreaterOrEqual(t, len(out), wire.HeaderLen, "%s: frame length", label)
					f := wire.Parse(t, out)
					require.Equal(t, step.uuid, f.VersionID, "%s: wire prefix", label)
					require.Equal(t, step.payload, f.Body, "%s: body", label)
					if i > 0 {
						require.NotEqual(t, previous, f.VersionID, "%s: prefix equals the previous step", label)
					}
					prior, dup := seen[f.VersionID]
					require.False(t, dup, "%s: prefix repeats step %d", label, prior)
					seen[f.VersionID], previous = i, f.VersionID
					require.Equal(t, 1, s.Count("CreateSchema"), "%s: CreateSchema calls", label)
					require.Equal(t, 1, s.Count("GetSchemaByDefinition"), "%s: a fresh encoder looks up once", label)
				})
			}
		})
	}
}
