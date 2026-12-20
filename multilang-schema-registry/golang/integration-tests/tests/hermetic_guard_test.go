//go:build integration

package integration_tests

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/serializer/avro"
)

// productionGlueConstructors are the selector calls that build a real
// Glue SDK client through the production config loader.
var productionGlueConstructors = map[string]bool{
	"serializer.NewSerializer":     true,
	"deserializer.NewDeserializer": true,
	"gsrcore.NewGsrEncoder":        true,
	"gsrcore.NewGsrDecoder":        true,
}

// realGlueGates are the calls that confine a test file to real-Glue runs.
var realGlueGates = []string{"requireKafkaInterop(t)", "scenarioGate(t, true, false)"}

// TestHermeticGuard_FakeModeNeverDialsGlue fails when fake mode could reach a
// Glue endpoint. Three checks.
func TestHermeticGuard_FakeModeNeverDialsGlue(t *testing.T) {
	if resolveGlueMode(t) != glueModeFake {
		t.Skip("hermeticity guard only applies to GSR_GLUE=fake")
	}

	require.Equal(t, unroutableGlueEndpoint, os.Getenv("AWS_ENDPOINT_URL_GLUE"),
		"fake mode must pin the Glue endpoint to the unroutable address")
	require.Equal(t, "true", os.Getenv("AWS_EC2_METADATA_DISABLED"),
		"fake mode must disable IMDS credential lookups")

	h := newGlueHandle(t)
	cfg := common.NewConfiguration(map[string]interface{}{
		common.DataFormatTypeKey: common.DataFormatAvro,
		common.GSRConfigPathKey: map[string]string{
			"region":                        defaultAWSRegion,
			"registry.name":                 testRegistryName,
			"schemaAutoRegistrationEnabled": "true",
		},
	})
	ser := newSerializerForHandle(t, h, cfg)
	defer func() { _ = ser.Close() }()
	des := newDeserializerForHandle(t, h, cfg)
	defer func() { _ = des.Close() }()

	record := avro.NewAvroRecord(`{"type":"record","name":"Guard","fields":[{"name":"id","type":"string"}]}`, map[string]any{"id": "guard"})
	encoded, err := ser.Serialize("hermetic-guard", record)
	require.NoError(t, err)
	_, err = des.Deserialize("hermetic-guard", encoded)
	require.NoError(t, err)
	require.NotEmpty(t, h.Fake.Snapshot(), "round trip must have been served by the fake")

	assertProductionClientsGatedToRealGlue(t)
}

// assertProductionClientsGatedToRealGlue parses every test file in this
// package and fails for any that builds a production Glue client without
// a real-Glue gate.
func assertProductionClientsGatedToRealGlue(t *testing.T) {
	t.Helper()
	files, err := filepath.Glob("*_test.go")
	require.NoError(t, err)
	require.NotEmpty(t, files)

	for _, file := range files {
		if file == "hermetic_guard_test.go" {
			continue
		}
		src, err := os.ReadFile(file)
		require.NoError(t, err)
		parsed, err := parser.ParseFile(token.NewFileSet(), file, src, 0)
		require.NoError(t, err)

		var offending []string
		ast.Inspect(parsed, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			pkg, ok := sel.X.(*ast.Ident)
			if !ok {
				return true
			}
			if name := pkg.Name + "." + sel.Sel.Name; productionGlueConstructors[name] {
				offending = append(offending, name)
			}
			return true
		})
		if len(offending) == 0 {
			continue
		}
		gated := false
		for _, gate := range realGlueGates {
			if strings.Contains(string(src), gate) {
				gated = true
				break
			}
		}
		require.True(t, gated,
			"%s builds a production Glue client (%s) without a real-Glue gate; route it through newGlueHandle",
			file, strings.Join(offending, ", "))
	}
}
