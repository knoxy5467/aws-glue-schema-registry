# Integration tests

This module is separate from the library module. It has its own `go.mod`. It holds the scenarios that exercise the serializer and deserializer end to end, the Kafka adapters, the Java interop sidecar and the demo binary.

Every file under `tests/` starts with `//go:build integration`. Without the tag, `go test` finds no integration tests. The scenarios also check `AWS_INTEGRATION=1` at run time.

## Fake mode and real AWS

`GSR_GLUE` selects the Glue backend.

| `GSR_GLUE` | Backend | Needs |
| --- | --- | --- |
| unset or `fake` | in-memory fake in `pkg/fakeglue` | Docker for the Kafka containers |
| `real` | real AWS Glue through `pkg/realglue` | AWS credentials and `AWS_INTEGRATION=1` |

Fake mode is the default. It never builds a real Glue client, and a guard test fails if it ever does. Real mode bills the AWS account in use. See `REAL-AWS-RUNBOOK.md` before you use it.

Each scenario states which backend it needs through `scenarioGate`. A scenario that does not match the active backend skips.

### Scenarios that run in fake mode

- Avro, JSON and Protobuf suites over the supported Kafka clients, including the round-trip matrix of format, compression and client.
- Avro SPECIFIC_RECORD round trips and Protobuf round trips into a caller-supplied message type.
- Compatibility scenarios for BACKWARD, BACKWARD_ALL, FORWARD and FULL, and the incompatible-schema rejection.
- Schema lifecycle scenarios: auto-registration then cache reuse, cache expiry, cache size eviction, auto-registration disabled and a pre-registered schema id.
- Metadata lifecycle: the pending-to-available poll.
- Negative scenarios: unknown version id, malformed and truncated payloads, non-UTF-8 JSON, missing schema, access denied and throttling.
- Concurrency: shared encoders and decoders under the race detector, and the single-flight first encode.
- Configuration keys, assume-role settings, wire format header checks and the helper packages.

The scenarios that force Glue errors or count calls need fake mode. They use the `Force*` and `Count` affordances of `pkg/fakeglue`. They skip when `GSR_GLUE=real`.

### Scenarios that need real AWS

These skip in fake mode.

- `TestFixtureAvroEvolution_Real`, `TestFixtureAvroNegativeEvolution_Real`, `TestFixtureAvroSameVersionInterop_Real`, `TestFixtureAvroCrossVersionInterop_Real` and `TestFixtureProtoInterop_Real`.
- `TestCompatibility_BackwardV1ToV2_Real`, `TestCompatibility_ForwardV2ToV1_Real`, `TestCompatibility_FullBothDirections_Real`, `TestCompatibility_BackwardAll_ThreeVersions_Real` and `TestCompatibility_IncompatibleRejected_Real`.
- `TestLifecycle_CacheSizeEviction_Real` and `TestNegative_EntityNotFound_FallsThroughToCreate_Real`.
- `TestMetadataLifecycle_TagsAndDescriptionPropagate` and `TestMetadataLifecycle_QueryMetadataAndTagsFlow`. They check that Glue stores tags and metadata.
- `TestMultiThreadedShared_NoRaces_NoDoubleRegister`.

Run them with `make test-integ-real` from the library directory. Every schema they create has the prefix `gsr-go-it-`, and the cleanup helper deletes it when the test ends.

## Java interop

The interop scenarios compare the Go client against the Java library. The sidecar in `java-interop/` runs the Java library, version 3.0.1. Its `gsr.version` is pinned in `java-interop/pom.xml`.

The sidecar needs a built jar. Build it from the library directory:

```sh
make java-sidecar-build
```

This writes `java-interop/target/java-interop-sidecar.jar`, and it builds the container image `gsr-go-it-java-sidecar:latest`. Maven 3.9 or later and Java 17 or later are required for local mode.

The JSON consume path needs no class name opt-in. Java 3.0.1 returns a `JsonDataWithSchema` by default, because it only resolves `className` when `jsonClassNameResolutionEnabled` is true and the class is in `jsonClassNameAllowlist`. The sidecar does not set either key.

These scenarios skip when the jar is missing, and they never call AWS:

- `TestInterop_GoEncode_JavaDecode`
- `TestInterop_JavaEncode_GoDecode`
- `TestInterop_CorruptZlibRejectedByBothClients`

These scenarios need the jar and also real AWS, Kafka in a container and `GSR_INTEROP_MODE=local`:

- `TestInterop_KafkaJavaProduce_GoConsume`
- `TestInterop_KafkaGoProduce_JavaConsume`
- `TestInterop_CrossVersion_JavaProduce_GoConsume`
- `TestInterop_CrossVersion_GoProduce_JavaConsume`

They also set `GSR_GLUE=real` and `AWS_INTEGRATION=1`. Run them with `make test-integ-interop-real`.

`TestRealJVM_HealthAndRoundTrip` in `pkg/javasidecar` needs the jar and `GSR_INTEROP_SMOKE=1`.

Set `GSR_INTEROP_MODE=container` to run the sidecar in Docker instead of on the host. Container mode cannot reach the Kafka container, so the Kafka scenarios skip in it. See `java-interop/README.md` for the sidecar HTTP interface.

## Make targets

Run these from the library directory.

| Target | What it does |
| --- | --- |
| `make test-integ` | all scenarios in fake mode |
| `make test-integ-real` | all scenarios against real AWS |
| `make test-integ-confluent` | adds the confluent-kafka-go adapter, which needs a C toolchain |
| `make test-integ-interop` | Java interop scenarios in local mode |
| `make test-integ-interop-container` | Java interop scenarios in container mode |
| `make test-integ-interop-real` | Kafka interop scenarios against real AWS |
| `make demo-interop` | the narrated interop demo against real AWS |

## Layout

- `tests/`: the scenarios.
- `pkg/fakeglue`, `pkg/realglue`: the two Glue backends.
- `pkg/clients`: Kafka client adapters.
- `pkg/kafkaharness`: the Kafka container harness.
- `pkg/javasidecar`: the launcher and client for the Java sidecar.
- `cmd/demo-interop`: the demo binary.
