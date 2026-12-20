package gsrserde

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
)

// TestDecode_GetSchemaErrorReachesEveryEntry fails the schema lookup and
// calls each decode entry point on a fresh decoder. Every entry point
// returns the lookup error with its cause in the chain and caches nothing.
func TestDecode_GetSchemaErrorReachesEveryEntry(t *testing.T) {
	cause := errors.New("schema not found")
	failures := []struct {
		name  string
		reply func(*glue.GetSchemaVersionInput) (*glue.GetSchemaVersionOutput, error)
		text  string
		cause error
	}{
		{"glue-error", func(*glue.GetSchemaVersionInput) (*glue.GetSchemaVersionOutput, error) { return nil, cause },
			"failed to get schema", cause},
		{"no-definition", func(in *glue.GetSchemaVersionInput) (*glue.GetSchemaVersionOutput, error) {
			return &glue.GetSchemaVersionOutput{SchemaVersionId: in.SchemaVersionId, SchemaArn: aws.String("arn")}, nil
		}, "GetSchemaVersion returned no SchemaDefinition", nil},
	}
	entries := map[string]func(*GsrDecoder, []byte) error{
		"getSchemaByVersionID": func(d *GsrDecoder, _ []byte) error { _, err := d.getSchemaByVersionID(testUUIDString); return err },
		"Decode":               func(d *GsrDecoder, f []byte) error { _, err := d.Decode(f); return err },
		"DecodeSchema":         func(d *GsrDecoder, f []byte) error { _, err := d.DecodeSchema(f); return err },
		"DecodeWithSchema":     func(d *GsrDecoder, f []byte) error { _, _, err := d.DecodeWithSchema(f); return err },
	}
	for _, fc := range failures {
		for name, call := range entries {
			t.Run(fc.name+"/"+name, func(t *testing.T) {
				glue := &gluefake.Scripted{OnGetSchemaVersion: fc.reply}
				dec, err := NewGsrDecoderForTest(glue, GsrDecoderOptions{RegistryName: "test-registry"})
				require.NoError(t, err, "decoder fixture")
				frame := wire.Build(t, testUUIDString, wire.CompressionNone, []byte("test-payload"))

				err = call(dec, frame)
				require.Error(t, err, "a failed lookup must fail the call")
				assert.Contains(t, err.Error(), fc.text)
				if name != "getSchemaByVersionID" {
					assert.ErrorIs(t, err, ErrGSR, "a decode entry wraps ErrGSR")
				}
				if fc.cause != nil {
					assert.ErrorIs(t, err, fc.cause, "the Glue error stays in the chain")
				}
				assert.False(t, DecoderCacheHas(dec, testUUIDString), "a failed lookup is not cached")
				assert.Equal(t, 1, glue.Count("GetSchemaVersion"), "one Glue call")
			})
		}
	}
}
