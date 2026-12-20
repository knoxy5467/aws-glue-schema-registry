package protobuf

import (
	"fmt"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// The allowlist limits the wire names that the POJO resolver may load.
// An empty list allows every name.
func TestProtobufDeserializer_POJOAllowlist(t *testing.T) {
	allowed := map[string][2]bool{
		"unset":            {true, true},
		"exact=A":          {true, false},
		"package-wildcard": {true, true},
		"other-names":      {false, false},
	}
	lists := map[string]string{
		"unset":            "",
		"exact=A":          nameA,
		"package-wildcard": "google.protobuf.*",
		"other-names":      "other.Message,other.pkg.*",
	}
	for list, text := range lists {
		for i, wire := range []string{nameA, nameB} {
			t.Run(fmt.Sprintf("list=%s/wire=%s", list, "AB"[i:i+1]), func(t *testing.T) {
				extra := map[string]any{common.ProtobufMessageTypeKey: common.ProtobufMessageTypePOJO}
				if text != "" {
					extra[common.GSRConfigPathKey] = map[string]string{"protobufMessageAllowlist": text}
				}
				schema := &gsrcore.Schema{SchemaDefinition: schemaTexts["AB"], DataFormat: "PROTOBUF", AdditionalInfo: wire}
				got, err := decode(t, newDeserializer(t, extra), bodyA, schema)
				want := outcome{goType: goTypes[wire], name: protoreflect.FullName(wire)}
				if !allowed[list][i] {
					want = outcome{is: []error{ErrProtobufTypeNotAllowed, gsrcore.ErrInvalidProtobufPayload, gsrcore.ErrGSR}}
				}
				want.check(t, got, err)
			})
		}
	}
}
