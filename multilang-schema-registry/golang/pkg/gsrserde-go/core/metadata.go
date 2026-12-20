package gsrserde

import (
	"context"
	"fmt"
	"log"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
)

// putSchemaVersionMetadataBatch puts each entry, the transport entry too, in
// turn. It logs each failure, AlreadyExists included, as Java does, and
// returns an ErrGSR error only when every entry fails.
func (s *GsrEncoder) putSchemaVersionMetadataBatch(
	ctx context.Context,
	schemaVersionId, transportName string,
) error {
	// Merge order matters. Start with the transport entry, then overlay the
	// configured metadata. If `metadata.x-amz-meta-transport=foo` is configured,
	// the result has len(s.metadata) entries, not len+1. The transport value is
	// `foo`, not the per-call transportName. Java does the same in
	// putSchemaVersionMetadata.
	merged := make(map[string]string, len(s.metadata)+1)
	merged[TransportMetadataKey] = transportName
	for k, v := range s.metadata {
		merged[k] = v
	}

	if len(merged) == 0 {
		// Defensive guard. With the always-injected transport entry above
		// the merged map can never reach zero entries in normal flow, but
		// the explicit early return keeps the contract readable.
		return nil
	}

	total := len(merged)
	failed := 0
	for k, v := range merged {
		// Copy loop variables into locals so &k / &v point at stable
		// addresses (Glue's *string inputs require pointers; using the
		// loop variable's address would alias across iterations and
		// race against future Go versions that reuse the loop slot).
		key := k
		val := v
		_, err := s.client.PutSchemaVersionMetadata(ctx, &glue.PutSchemaVersionMetadataInput{
			SchemaVersionId: &schemaVersionId,
			MetadataKeyValue: &types.MetadataKeyValuePair{
				MetadataKey:   &key,
				MetadataValue: &val,
			},
		})
		if err != nil {
			// Java parity: AWSSchemaRegistryClient.putSchemaVersionMetadata — log a WARN
			// and continue. Go stdlib log has no WARN level; the "gsr: "
			// prefix marks GSR-originated warnings.
			log.Printf("gsr: put schema version metadata key=%s value=%s: %v", key, val, err)
			failed++
		}
	}

	if failed == total {
		// All entries failed: surface an aggregated error chained through
		// ErrGSR. The encoder MUST NOT propagate this to Encode's return —
		// A metadata-write failure is never fatal to Encode. The
		// signal exists for future telemetry hooks and for unit tests
		// asserting the all-failure aggregation shape.
		return fmt.Errorf("%w: put schema version metadata: all %d entries failed for schemaVersionId=%s",
			ErrGSR, total, schemaVersionId)
	}
	return nil
}
