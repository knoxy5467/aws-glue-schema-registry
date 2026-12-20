# Go Client Changelog

Go client changes live here. The top-level `CHANGELOG.md` tracks Java releases.

## Unreleased

State parity was checked against Java 3.0.1 (upstream master at ade4f07). Wire bytes did not change.

### Behavior changes

- Configuration: region is now required. The client resolves it through the AWS SDK provider chain first. It falls back to EC2 instance metadata. A missing region fails at construction with `ErrMissingRegion`.
- Configuration: the `endpoint` key is now applied to the Glue client. A malformed value is an error.
- Configuration: the proxy setting keeps the SDK default transport timeouts.
- Configuration: `compatibility` is matched case-insensitive, so `backward` works as in Java. The value is upper-cased before validation.
- Retries: the Glue client uses an equal-jitter retry policy. It has a 200 ms base, a 20 s cap and three retries. `ConcurrentModificationException` is retried, as in Java.
- Compression: inflate output is capped at 64 MiB for every format. A larger payload is rejected.
- Compression: decompression failures now return errors that match `ErrGSR`.
- JSON: the deserializer no longer checks the payload against the schema on read. It checks that the payload is UTF-8 and well-formed JSON. It returns the payload as a string.
- JSON: external schema references are rejected with `ErrExternalSchemaRef`. This includes bundled meta-schema references.
- Protobuf: the message descriptor is resolved from the writer schema. A configured descriptor or template that does not match the wire message is an error.
- Protobuf: when the schema does not name the message, a configured descriptor or template message must be in the schema text. Otherwise the call returns `ErrDescriptorMismatch`.
- Avro: the decoder enforces limits. Bytes and strings are limited to 1 MiB. Arrays are limited to 1<<20 elements. Schemas with zero-width array items are rejected at parse time.
- Errors: every error from `Serialize` and `Deserialize` matches `ErrGSR`. That now includes `ErrMissingAvroSpecificType`, `ErrMissingProtobufPOJOType` and `ErrProtobufTypeNotRegistered`, which report caller configuration mistakes.
- Cache: the schema caches are keyed on the schema definition, the data format and the name, as in Java. An evolved schema no longer reuses a stale version id.
- Schema name: the Java `schemaName` key is honored. It wins over the schema name strategy.
- Schema name: the serializer calls `SchemaName(topic, data, isKey)` on the strategy. It passes the value given to `Serialize` as `interface{}` and the new `IsKeyKey` flag.
- Deserializer: each message's format comes from its schema's registry data format, as in Java. `DataFormatTypeKey` is optional on the read side. A deserializer configured for JSON now decodes an Avro message. It no longer fails with `ErrMalformedJSON`.
- Close: a `Serialize` or `Deserialize` call that races `Close` no longer reaches Glue after `Close` returns. It returns `ErrClosed` instead of a format error. The core encoder and decoder return `ErrClosed` from `core` in that case. `Close` waits for Glue calls already admitted to finish.
- Serializer: `Serializer.Encode(transportName, schema, data)` frames bytes that are already in the data format, like Java `GlueSchemaRegistrySerializer.encode`. It rejects JSON bytes that fail the schema before registering anything. `JsonSerializer.Validate` now rejects empty data, as Java does.
- Configuration: `CredentialsProviderKey` takes an `aws.CredentialsProvider` that signs the Glue requests. The Java constructors that take a credentials provider do the same. `core.NewGsrEncoder`, `core.NewGsrDecoder` and `core.LoadConfigFromMap` accept `core.WithCredentialsProvider`.
- Configuration: the Java `dataFormat` key is read from the `GsrConfig` map or the top level. The value is matched regardless of letter case. `DataFormatTypeKey` also takes a string now.
- Configuration values of the wrong type are reported by `Configuration.Validate`. String forms of the record type and message type enums are accepted.
- Interop: Java-written protobuf schema text that contains map fields now parses.
- Protobuf: schema text imports resolve against the Java dependency set. It holds the well-known types, `google/type/*`, `additionalTypes/decimal.proto`, `metadata/metadata.proto` and `wire/extensions.proto`. Schema text with any other import fails to parse with an error that names it.
- Constructors: `NewAvroSerializer`, `NewJsonSerializer` and `NewProtobufSerializer` return an error for a nil configuration instead of failing on first use.
- Configuration: an unsupported `DataFormat`, `AvroRecordType` or `ProtobufMessageType` value is reported by `NewConfiguration` and `Validate`. Serializers and deserializers keep their own copy of the configuration, and `GetConfiguration` returns a copy.
- Serializer: `ValidateData` runs the format serializer and drops the bytes, so it reports what `Serialize` would report. A typed nil value is rejected like a nil value.
- Deserializer: `GetSchema` returns a copy of the cached schema. An empty JSON payload is an error that matches `ErrMalformedJSON`.
- Errors: serialization and deserialization errors from the format layer match `ErrSerialization` and `ErrDeserialization`.
- Strings: `AvroRecord` and `JsonDataWithSchema` print lengths, not schemas or payloads, under every `fmt` verb and inside any other value.
- Schema text: Go now registers the same schema text as the Java client for Avro, JSON Schema and Protobuf. Java registers the text its own printer writes, not the string it was given. A Go producer that registered the old text gets one new schema version the first time it runs. The exception is a schema whose old text already was the Java form. A Java producer is not affected.
- Schema text: `GetSchemaDefinition` of the Avro and JSON Schema serializers fails on a schema that is not JSON. It also fails on an Avro schema with text after it. A JSON Schema with text after its first value is accepted. As in Java, the first value is what registers. The raw string was returned before. A schema given through `json.JsonSchemaProvider` is printed the same way.
- Schema text: Go reads every protobuf schema text that the Java client registers. These include bare extension option names, `option php_generic_services` and bytes defaults without quotes. Such text failed to parse before.
- Schema text: doubles in schema text print as Java 19 and later print them, with the shortest digits that read back as the same value. Java 17 and earlier print extra digits for a few values, for example `9.999999999999999E22` for `1e23`. A schema that holds such a number registers other text than a Java client on Java 17 or earlier.
- Schema text: Glue documents that `GetSchemaByDefinition` canonicalizes the definition before it hashes it. It does not document how canonicalization works per data format. It does not document whether registration compares exact text. The clients register the same text and do not rely on either.
- Protobuf: the registered text drops custom options such as `(wire.since)` and keeps the import, as Java does. The Go deserializer reads a group as an unknown field under that text, because Java prints a group as a message field.

- Glue responses: a nil output no longer panics. `CreateSchema`, `RegisterSchemaVersion` and the status poll return an `ErrGSR` error. A nil `QuerySchemaVersionMetadata` output gives an empty map. A nil tag lookup returns an `ErrGSR` error, and a nil `GetTags` output gives nil tags.
- Metadata: an `AlreadyExistsException` from `PutSchemaVersionMetadata` is logged as a failed entry, as in Java. The code did this already, and the doc comment that called it a success is corrected.
- Errors: `ErrSchemaAutoRegistrationDisabled` wraps the `EntityNotFoundException` that caused it. `DecodeSchema` errors match `ErrGSR`. A secondary deserializer error matches `ErrGSR` and keeps its cause.
- Configuration: a present but empty `compression`, `compatibility`, `timeToLiveMillis` or `cacheSize` value is rejected, as in Java. A `timeToLiveMillis` of zero or less returns `ErrInvalidCacheTTL`. A negative `cacheSize` returns `ErrInvalidCacheSize`.
- Configuration: an empty `region` value is stored. It fails only when the client builds its own Glue client. An empty `description` is kept, not replaced by the default.
- Configuration: an empty `avroRecordType` or `protobufMessageType` value is rejected. It was read as unset.
- Protobuf: the serializer marshals with `Deterministic: true`, so equal messages give equal bytes. Plain fields come out in field number order, as Java writes them. Four shapes come out in another order, which README.md lists. A oneof in that list is a non-synthetic one. Parsers accept both orders.
- Avro: a body that ends early is an `ErrGSR` error. It decoded before, and a corrupt body could return a nil value with no error. A specific type with several pointer levels decodes into a pointer to the struct.
- Protobuf: schema text is read token by token, so a valid `map_entry` option is no longer refused. `map_entry = false` reads as false. A `map_entry` option outside a message is rejected. A field whose type is a `descriptor.proto` message is refused.
- Protobuf: the plain old Java object (POJO) paths read the schema text, so a corrupt schema fails as it does in dynamic mode.
- JSON: `ValidateObject` checks the payload against the schema. It keeps large numbers exact and checks the value of a `JsonSchemaProvider`.
- JSON: with class name resolution on, an allowed `className` that has no Go type returns `ErrClassTypeNotRegistered`. It returned the payload string. A field the type lacks fails the decode, a `null` payload returns nil, and schema text that does not parse returns `ErrInvalidSchema`.

### API simplification

- The format factories are gone. Removed: `serializer.SerializerFactory`, `serializer.DataFormatSerializerFactory`, `serializer.GetInstance`, `serializer.GetSerializerFactory`, `deserializer.DeserializerFactory`, `deserializer.DataFormatDeserializerFactory`, `deserializer.GetInstance` and `deserializer.GetDeserializerFactory`. `NewSerializer` and `NewDeserializer` pick the format serializer from the configuration. `ErrUnsupportedDataFormat` stays in both packages.
- `SchemaNameStrategy` has one method, `SchemaName(transportName string, data interface{}, isKey bool) string`. `SchemaNameForData` and `SchemaNameForKey` are removed from the interface and from `DefaultSchemaNameStrategy`. A strategy that implemented the three methods keeps the body of `SchemaNameForKey` as `SchemaName`.
- Compression: the `CompressionHandler` interface, the `CompressionFactory` type and `ZlibCompressionHandler.CompressionByte` are removed. The encoder and decoder call two unexported functions that choose zlib or no compression. `ZlibCompressionHandler` stays with `Compress` and `Decompress`, and the `CompressionType` constants stay.
- Configuration: the Go-only `compressionType` key is removed. Use the Java key `compression`. A map that sets only `compressionType` gets the default compression, which is none.
- `AvroRecord` and `NewAvroRecord` moved from `pkg/gsrserde-go/avro` to `pkg/gsrserde-go/serializer/avro`. The top-level `avro` package is gone. `AvroRecord.GetSchema` is removed. Call the `Schema` and `Data` methods. The fields are unexported, so build a record with `NewAvroRecord`.
- `JsonDataWithSchema.GetSchema`, `GetPayload`, `WithSchema`, `WithPayload` and `Equals` are removed. Call the `Schema` and `Payload` methods. The fields are unexported, so build a value with `NewJsonDataWithSchema`.
- `AvroDeserializer.ValidateData`, `ValidateSchema` and `GetConfiguration` are removed.
- `core.ConvertBase64SchemaToStringSchema` is removed. It printed protoprint text, which is not the text Java registers, and the library no longer called it. `ProtobufSerializer.GetSchemaDefinition` returns the Java text.
- `GsrDecoder.CanDecode` is removed. Use `CanDecodeData`. `Deserializer.CanDeserialize` returns a `bool`, and it no longer returns `ErrClosed` after `Close`.
- The `pkg/gsrserde-go/test_helpers` package moved to `pkg/gsrserde-go/internal/testhelpers`. It held benchmark and test fixtures, so it is no longer importable from other modules.

### Configuration

- `userAgentApp` is an application name. The user agent is `glue-schema-registry-go/<name>`, and the default name is `default`.
- `avroReaderSchema` is a Go-only key. Java has no such key. See the README section "Go-only configuration keys".
- `avroReaderSchema` set in the `GsrConfig` map is now applied. It was validated but never applied. The typed top-level key still wins when both are set.
- The Jackson feature keys and `protobufClassNameAllowlist` are accepted and ignored.

### Java feature parity

- Cache: `cacheSize` of `0` turns the schema cache off, as `maximumSize(0)` does in Java. Every encode and decode calls Glue. A negative size is rejected with `ErrInvalidCacheSize`, as Java rejects it. `core.CacheOptions` has a new `Disabled` field.

- Secondary deserializer: the typed key `common.SecondaryDeserializerKey` takes a `common.SecondaryDeserializer`. `Deserializer.Deserialize` sends a message whose first byte is not 3 to it, as Java does, and makes no Glue call. Without one, such a message still returns `ErrIncompatibleData`. A class name under `secondaryDeserializer` in the `GsrConfig` map is still ignored.
- User agent: every Glue request carries the Java telemetry token `autoreg/<0|1>:compress/<0|1>:secdeser/<0|1>:app/<name>/<version>` after `glue-schema-registry-go/<name>`. There is no new key. The version is 3.0.1.
- Clients: `core.WithHTTPClient` replaces the SDK transport, and `proxyUrl` is then ignored, as in Java. `core.WithGlueClient` supplies the Glue client. `serializer.NewSerializer` and `deserializer.NewDeserializer` take `...core.ClientOption`, so existing calls compile unchanged.
- Avro: `common.AvroSpecificTypesKey` maps writer schema full names to Go struct types. In SPECIFIC_RECORD mode the writer full name selects the type, as in Java, so one deserializer reads several record types. `AvroSpecificTypeKey` is the fallback. A name with neither returns the new `ErrAvroSpecificTypeNotRegistered`, which wraps `ErrMissingAvroSpecificType`.
- JSON: `common.JsonClassTypesKey` maps a schema `className` to a Go type. With `jsonClassNameResolutionEnabled` true and the name in `jsonClassNameAllowlist`, as in Java, `Deserialize` returns a pointer to that type filled by `encoding/json`. Otherwise it returns the payload string, as before. `Configuration` has new fields `JsonClassTypes`, `JsonClassNameResolutionEnabled` and `JsonClassNameAllowlist`, and the method `JsonClassNameAllowed`.
- JSON: the serializer accepts a value that implements the new `json.JsonSchemaProvider`, whose one method is `JsonSchema() string`. The value is written with `encoding/json` and checked against its schema. Go does not generate schemas from types. Any other value that is not a `*JsonDataWithSchema` still fails.
- JSON Schema: the draft for a schema without `$schema` is Draft 4, as in Java, which uses everit. It was Draft-07. The new key `jsonSchemaDefaultDraft` takes `4`, `6`, `7`, `2019-09` or `2020-12`. A schema that declares `$schema` keeps its draft. An invalid value fails at construction with the new `ErrInvalidJSONSchemaDraft`. Set `7` to keep the old default.
- Protobuf: in POJO mode without a template, `Deserialize` looks up the generated type. It uses the message name on the wire, as Java does. The default resolver is `protoregistry.GlobalTypes`, and `common.ProtobufTypeResolverKey` replaces it. The new `protobufMessageAllowlist` key limits the names, and an empty list allows all, as in Java. A name with no type returns the new `ErrProtobufTypeNotRegistered`. A name outside the list returns `ErrProtobufTypeNotAllowed`. A call that sets `ProtobufPOJOTypeKey` behaves as before. A call with no template and no name in the schema still returns `ErrMissingProtobufPOJOType`. A well-known type, such as `google.protobuf.StringValue`, now resolves from the global registry without a template. `Configuration` has new fields `ProtobufTypeResolver` and `ProtobufMessageAllowlist`, and the method `ProtobufMessageAllowed`.
- Protobuf: `wire/extensions.proto` is bundled, as in Java. The text is the file from the Wire 7.0.1 jar, license header included. A schema that imports it and uses options such as `(wire.since)` now parses, serializes and decodes in text and base64 form. It failed before with an unresolved import.
- Protobuf: a message whose file imports a file outside the supported set now serializes, as in Java. It failed before with an unresolved import. Go registers the text that Java registers, byte for byte. That text is the root file alone, with the import kept by name. The message index comes from the compiled descriptor and matches Java. The record bytes match for the plain-field fixtures that the tests cover. Other protobuf shapes can differ in field order. Neither client can decode such records, because the registry holds only the root file.
- Limits: the Go-only keys `maxDecompressedBytes`, `avroMaxByteSliceSize` and `avroMaxSliceAllocSize` raise or lower the inflate cap, the Avro bytes and string limit, and the Avro array limit. The defaults are 64 MiB, 1 MiB and 1<<20, so a record that Java reads with a 2 MiB string can now decode. A value that is not a positive integer fails at construction, and so does an empty value. `maxDecompressedBytes` must also be below the largest `int`. `core.ErrInvalidMaxDecompressedBytes` reports the first key, and `common.ErrInvalidAvroLimit` reports the other two. `core.Config` has a new field `MaxDecompressedBytes`, and `common.Configuration` has `AvroMaxByteSliceSize` and `AvroMaxSliceAllocSize`. `ZlibCompressionHandler.Decompress` keeps its signature and the default cap.

### Performance

- The Avro and Protobuf serializers cache parsed schemas. The Avro deserializer caches writer schemas.
- The decoder parses the header once. It looks up the schema once per message.

### Tests and tooling

- Fuzz targets cover frame parsing, inflate and message-index stripping.
- Integration scenarios run against a fake Glue backend by default. Java interop scenarios skip when the sidecar jar is missing.
- The Java interop sidecar runs Java 3.0.1.
- `make release-check` requires go1.27.5 or later. It runs the vulnerability gate.
- `make vuln-gate` also scans the Kafka demo.
- The Makefile has fewer targets. Removed: `cover`, `cover-%`, `cover-test-integ-dockerized`, `test-all`, `generate-protos-custom`, `clean-protos`, `build-dockerized-test-image` and `clean-dockerized`. Coverage is a variable now. Run `make test COVERAGE=true`, `make test-integ COVERAGE=true` or `make test-integ-dockerized COVERAGE=true`.
- The integration-tests module has its own README. It lists scenarios that need real AWS.
- The real Glue cleanup deletes a schema that two prefixes match only once, and it no longer races on its list. The Kafka adapters copy the broker list they are given.
- The Kafka demo reads `gsr.properties` as `java.util.Properties` does. It reads the file as ISO-8859-1 and accepts `:`, `=` or whitespace as the separator. It decodes escapes and joins continued lines.

## Earlier changes

- Transport-agnostic use is documented. The library has no Kafka dependency.
- Reader-schema support for the Avro deserializer through `avroReaderSchema`. The deserializer applies Avro resolution rules. Unknown fields are dropped. New fields take their defaults. Types are promoted.
- The shared multilang fixtures are covered. The Avro and Protobuf fixtures are parsed locally. Real AWS scenarios check the Avro evolution modes and the interop cells.
- A narrated Java and Go interop demo binary is in `integration-tests/cmd/demo-interop`.
- `Config.Description` defaults to `DEFAULT-DESCRIPTION-<region>-<registryName>`, as in Java. An empty region leaves two dashes in a row.
- Cache expiry uses a strict comparison. An entry expires only after its expiry time has passed.
- The default cache size is 200 entries, as in Java.
- The JSON serializer reads a schema without `$schema` as Draft 4, as everit does in Java.
- A clock seam, a size-bounded least-recently-used cache and singleflight lookups were added to the core encoder.
- IAM denied and throttling scenarios run against the fake backend only. Real Glue cannot produce them in a deterministic test.
- Malformed and truncated payload scenarios run as unit tests and against the fake backend only. They never reach Glue.
