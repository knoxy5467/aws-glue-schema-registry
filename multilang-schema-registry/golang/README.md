# AWS Glue Schema Registry Go client

This module is a pure Go client for the AWS Glue Schema Registry. It reads and writes Avro, JSON Schema and Protobuf payloads in the Glue Schema Registry wire format. The frame, the schema text and the Protobuf message index match the Java library. Some Protobuf messages write fields in a different order than Java. The smaller differences list names them. Both orders decode to the same message.

Parity was checked against Java 3.0.1 (upstream master at ade4f07).

There is no cgo, no native library and no C toolchain requirement. `CGO_ENABLED=0` builds work.

## Installation

```bash
go get github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang
```

The module needs Go 1.25 or later. See "Minimum Go toolchain" for release builds.

## Quick start

Every serializer and deserializer takes a `common.Configuration`. The Glue settings go in a `map[string]string` under `common.GSRConfigPathKey`. Credentials come from the standard AWS SDK chain.

The region is required. If the `region` key is absent, the client asks the SDK provider chain, then EC2 instance metadata. A missing region is an error.

### Avro

```go
const userSchema = `{"type":"record","name":"User","fields":[
  {"name":"name","type":"string"},{"name":"age","type":"int"}]}`

type User struct {
	Name string `avro:"name"`
	Age  int32  `avro:"age"`
}

gsr := map[string]string{"region": "us-east-1", "registry.name": "my-registry"}

writeCfg := common.NewConfiguration(map[string]interface{}{
	common.DataFormatTypeKey: common.DataFormatAvro,
	common.GSRConfigPathKey:  gsr,
})
ser, err := serializer.NewSerializer(writeCfg)
if err != nil {
	log.Fatal(err)
}
defer ser.Close()
payload, err := ser.Serialize("users", avro.NewAvroRecord(userSchema,
	map[string]interface{}{"name": "Ada", "age": 36}))

readCfg := common.NewConfiguration(map[string]interface{}{
	common.DataFormatTypeKey:   common.DataFormatAvro,
	common.GSRConfigPathKey:    gsr,
	common.AvroRecordTypeKey:   common.AvroRecordTypeSpecific,
	common.AvroSpecificTypeKey: reflect.TypeOf(User{}),
})
de, err := deserializer.NewDeserializer(readCfg)
if err != nil {
	log.Fatal(err)
}
defer de.Close()
v, err := de.Deserialize("users", payload) // v is *User
```

Without `avroRecordType`, the deserializer returns a `map[string]interface{}` (GENERIC_RECORD).

### JSON Schema

```go
cfg := common.NewConfiguration(map[string]interface{}{
	common.DataFormatTypeKey: common.DataFormatJSON,
	common.GSRConfigPathKey:  gsr,
})
ser, _ := serializer.NewSerializer(cfg)
doc, _ := gsrjson.NewJsonDataWithSchema(
	`{"type":"object","properties":{"id":{"type":"integer"}}}`, `{"id":7}`)
payload, _ := ser.Serialize("events", doc)

de, _ := deserializer.NewDeserializer(cfg)
v, _ := de.Deserialize("events", payload) // v is the payload string
```

Call `de.GetSchema(payload)` to read the writer schema.

### Protobuf

```go
cfg := common.NewConfiguration(map[string]interface{}{
	common.DataFormatTypeKey:      common.DataFormatProtobuf,
	common.GSRConfigPathKey:       gsr,
	common.ProtobufMessageTypeKey: common.ProtobufMessageTypePOJO,
	common.ProtobufPOJOTypeKey:    &mypb.Greeting{},
})
ser, _ := serializer.NewSerializer(cfg)
payload, _ := ser.Serialize("greetings", &mypb.Greeting{Text: "hello"})

de, _ := deserializer.NewDeserializer(cfg)
v, _ := de.Deserialize("greetings", payload) // v is *mypb.Greeting
```

Without a template message, the deserializer builds a `*dynamicpb.Message` from the registered schema.

## Transport-agnostic use

The public API names its first argument `topic`, after Kafka convention. The client has no Kafka dependency. The `topic` is a string that the schema name strategy maps to a Glue schema name.

You can use the library with any byte transport. Examples are Kinesis, Simple Queue Service queues, S3 objects, HTTP bodies and gRPC. You can also use no transport at all. The `integration-tests` module has reference Kafka adapters under `integration-tests/pkg/clients/`. The library imports none of them.

## Configuration keys

Keys go in the `map[string]string` passed under `common.GSRConfigPathKey`, unless noted.

| Key | Default | Meaning |
| --- | --- | --- |
| `region` | provider chain, then EC2 metadata | AWS region. Required after resolution. |
| `endpoint` | none | Glue endpoint override. A malformed value is an error. |
| `proxyUrl` | none | HTTP proxy for Glue calls. Ignored when `core.WithHTTPClient` is set. |
| `registry.name` | `default-registry` | Glue registry name. |
| `compatibility` | `BACKWARD` | Compatibility mode for new schemas. Matching is case-insensitive. |
| `description` | generated | Description for new schemas. |
| `schemaAutoRegistrationEnabled` | `false` | Register unknown schemas on serialize. |
| `schemaName` | none | Fixed schema name. It wins over the name strategy. |
| `dataFormat` | none | `AVRO`, `JSON` or `PROTOBUF`, in any letter case. The typed `DataFormatTypeKey` wins when both are set. |
| `compression` | `NONE` | `NONE` or `ZLIB`. |
| `timeToLiveMillis` | 24 hours | Schema cache time to live. |
| `cacheSize` | 200 | Schema cache entry limit. `0` turns the cache off. |
| `jsonClassNameResolutionEnabled` | `false` | Decode a JSON payload into the Go type registered for the schema `className`. Only `true`, in any letter case, turns it on. |
| `jsonClassNameAllowlist` | none | Comma-separated `className` values that may be resolved. An entry is exact, or ends in `.*` for the classes directly in a package. Empty allows none. A bare `*` is an error. |
| `jsonSchemaDefaultDraft` | `4` | JSON Schema draft for a schema without `$schema`: `4`, `6`, `7`, `2019-09` or `2020-12`. Any other value, an empty one included, fails at construction. |
| `maxDecompressedBytes` | 64 MiB | Cap on the output of one inflate, for every format. Java has no such cap, so raise it for larger records. Go-only. A value must be a positive integer below the largest `int`, and an empty value is not accepted. Otherwise construction fails with `ErrInvalidMaxDecompressedBytes`. |
| `avroMaxByteSliceSize` | 1 MiB | Largest Avro bytes or string value that the deserializer decodes. Go-only. A value that is not a positive integer, an empty one included, is reported by `Configuration.Validate` as `ErrInvalidAvroLimit`. |
| `avroMaxSliceAllocSize` | 1<<20 | Most items that the Avro deserializer decodes in one array. Go-only. The value rules are those of `avroMaxByteSliceSize`. |
| `avroRecordType` | `GENERIC_RECORD` | `GENERIC_RECORD` or `SPECIFIC_RECORD`. |
| `protobufMessageType` | `DYNAMIC_MESSAGE` | `DYNAMIC_MESSAGE` or `POJO`. |
| `protobufMessageAllowlist` | none | Comma-separated Protobuf message full names that plain old Java object (POJO) mode may resolve without a template. The syntax is that of `jsonClassNameAllowlist`. Empty allows every name. A bare `*` is an error. |
| `tags.<name>` | none | Tag applied to registered schemas. |
| `metadata.<name>` | none | Metadata written on registered schema versions. |
| `userAgentApp` | `default` | Application name in the user agent. |

The user agent is `glue-schema-registry-go/<userAgentApp>`. It also carries the Java telemetry token. See "userAgentApp is an application name".

These typed keys sit beside the map in the top-level configuration: `DataFormatTypeKey`, `AvroSpecificTypeKey` (a `reflect.Type`), `AvroSpecificTypesKey` (a `map[string]reflect.Type`), `JsonClassTypesKey` (a `map[string]reflect.Type`), `ProtobufPOJOTypeKey` (a `proto.Message`), `ProtobufTypeResolverKey` (a `common.ProtobufTypeResolver`), `ProtobufMessageDescriptorKey`, `AvroReaderSchemaKey`, `CredentialsProviderKey` (an `aws.CredentialsProvider`), `SecondaryDeserializerKey` (a `common.SecondaryDeserializer`) and `IsKeyKey` (a bool).

Without `CredentialsProviderKey`, the Glue client uses the SDK default credential chain. With `assumeRoleArn` set, the provider is the base credential for the AssumeRole call. Java takes the provider as a constructor argument.

The serializer needs a data format. The deserializer does not. It reads the format from the registry schema of each message, as Java does. One deserializer can read Avro, JSON and Protobuf messages. A configured `DataFormatTypeKey` builds that deserializer at construction. It does not limit which messages are accepted.

## Registered schema text

The Java client does not register the string it is given. It parses the schema and registers the text its own printer writes. Go does the same for all three formats. A Go producer and a Java producer that serialize one schema register the same bytes.

- JSON Schema: the text is what Jackson prints for the parsed schema, `JsonNode.toString()`. It is compact and keeps the keys in input order. A repeated key keeps its first position and its last value. Text after the first JSON value is ignored, as in Java.
- Avro: the text is what Avro 1.11.4 `Schema.toString()` prints. Go writes the keys in the same order. It resolves names against the enclosing namespace, and prints defaults, aliases and props, as Avro does.
- Protobuf: the text is what Java writes with Wire for the message's file. It holds the root file alone, with imports left as names. Java drops custom options such as `(wire.since)` and keeps the import, and Go does the same. Java prints a group as a message field. The Go deserializer therefore reads a group as an unknown field under that text.
- Protobuf field names: Java fails on a name with an empty part between two underscores, such as `foo__bar`. Go prints such a name as it is.
- Every Java text is also an input, and Go returns it unchanged. Go reads every protobuf text that the Java client registers. That includes the forms Wire prints for bare extension option names, `php_generic_services` and unquoted bytes defaults.
- `GetSchemaDefinition` fails on a JSON Schema or Avro schema that is not JSON. It also fails on an Avro schema with text after the schema, as Java does. A JSON Schema with text after its first value is accepted, and the first value is what registers. Text that cannot be printed also fails. The limits are those of Jackson: nesting up to 1000 levels, integers up to 1000 digits and other numbers up to 1002 characters.

Doubles in schema text, such as an Avro default or a JSON Schema `minimum`, print as Java 19 and later print them. These are the shortest digits that read back as the same value. Java 17 and earlier print extra digits for a few values. For example, Java 17 prints `1e23` as `9.999999999999999E22`, and Go prints `1.0E23`. A schema that holds such a number registers other text than a Java client on Java 17 or earlier. The fixtures in the repository hold no such value.

Glue's documentation says that `GetSchemaByDefinition` canonicalizes the definition and then hashes it. It does not say how a definition is canonicalized for Avro, JSON Schema or Protobuf. It does not say whether `RegisterSchemaVersion` or `CreateSchema` compare the exact text or the canonical form. The clients therefore do not rely on Glue to treat two spellings of a schema as one. They register the same text instead.

Go still differs from Java where it leans on hamba/avro to validate an Avro schema. Java's parser accepts `/* */` and `//` comments, and Go fails on such a schema. Java also registers a few schemas that hamba/avro rejects, such as a string default `"NaN"` on a double field. Go cannot serialize with those.

## Intentional differences from the Java library

The Go client keeps the wire format of Java 3.0.1, with one exception in the order of protobuf fields, listed under Smaller differences. The items below are the places where behavior differs on purpose. Each one is a deliberate choice, not a gap.

### Schema version id forms

Go parses the schema version id with `uuid.Parse`. It accepts the canonical hyphenated form and also braces, a `urn:uuid:` prefix and 32 hex digits. Java uses `UUID.fromString`. The input comes from Glue responses, which are always canonical, and the header always holds the same 16 bytes.

### Decompression happens before schema lookup

The decoder inflates the payload first and then asks Glue for the schema. A corrupt payload fails without a Glue call. The inflate cap bounds the work spent on a bad payload.

### JSON deserializer returns the payload string

Go returns the JSON payload as a `string`. Java returns a `JsonDataWithSchema` that holds the schema and the payload, both re-serialized by Jackson. Use `Deserializer.GetSchema` for the writer schema. Changing the return type would break every JSON consumer and add nothing on the wire.

### JSON className picks a registered Go type

Since Java 2.0.0, Java resolves a schema `className` only when `jsonClassNameResolutionEnabled` is true and the name is in `jsonClassNameAllowlist`. It then calls `Class.forName` and reads the payload into that class. Otherwise it returns a `JsonDataWithSchema`.

Go has no class loader, so the caller registers the types. `JsonClassTypesKey` is a `map[string]reflect.Type` from a `className` to a Go type. The two Java keys are read from the `GsrConfig` map with Java's parsing. The list is split on commas and trimmed. An entry matches a name exactly, or as a package when it ends in `.*`. The package form does not reach nested packages. A bare `*` is an error that `Configuration.Validate` reports.

When resolution is on, the `className` is allowed and a type is registered, `Deserialize` returns a pointer to a new value of that type, filled by `encoding/json`. A field that the type lacks fails the decode, as in Java. A payload that does not fit the type is an error. A name that is allowed but has no registered type returns `ErrClassTypeNotRegistered`, where Java fails with `ClassNotFoundException`. In every other case, `Deserialize` returns the payload string, as before. The registered type is the class lookup, and the allowlist narrows it.

The write side is in "JSON serializer accepts a value that supplies its schema".

### JSON serializer accepts a value that supplies its schema

Java can serialize a plain object and generate its schema from the class with `JsonSchemaGenerator`. Go does not generate schemas. It would add a dependency, and the output would not match mbknor-jackson-jsonSchema.

A Go value can supply its schema instead. Implement `json.JsonSchemaProvider`, from `pkg/gsrserde-go/serializer/json`, with one method, `JsonSchema() string`. `Serialize` writes the value with `encoding/json` and checks the result against that schema before it registers anything. `GetSchemaDefinition` and `ValidateObject` accept it too. The schema text is parsed and registered in the form the Java client registers. See "Registered schema text".

```go
type Car struct {
	Make string `json:"make"`
}

func (Car) JsonSchema() string { return carSchema }
```

A value that is neither a `*JsonDataWithSchema` nor a `JsonSchemaProvider` still fails with `ErrInvalidJsonData`. Pair this with the className registration above to read the value back into the same type.

### JSON Schema draft and format semantics

Go validates with santhosh-tekuri/jsonschema v6. Java uses everit 1.14.5. The two libraries differ on `format` assertions and on number handling. No Go port of everit exists.

A schema that declares `$schema` keeps that draft in both. A schema without `$schema` loads as Draft 4 in everit, so Go uses Draft 4 too. For example, `{"minimum":0,"exclusiveMinimum":true}` loads in both. The numeric form `"exclusiveMinimum":0` is Draft 6 and later, and it fails to load in both without `$schema`. The `jsonSchemaDefaultDraft` key sets another default: `4`, `6`, `7`, `2019-09` or `2020-12`. Any other value fails at construction with `ErrInvalidJSONSchemaDraft`. Set it to `7` to read an unmarked schema as Draft-07, which was the default before.

Format assertions match, because v6 asserts `format` below draft 2019-09.

### JSON payload bytes are written as given

Go writes the caller's payload bytes unchanged. Java re-encodes the payload through Jackson. Jackson output can vary between releases. Java 2.0.1 moved from Jackson 2.12 to 2.22. Compacting in Go would not reproduce Jackson output either. Both sides decode to the same JSON value.

### Avro SPECIFIC_RECORD picks the type from a map

Java 3.0.0 takes the class from the full name of the writer schema and requires a `SpecificRecord`. Go has no class loader, so the caller supplies the classes. `AvroSpecificTypesKey` is a `map[string]reflect.Type` from an Avro full name, `namespace.name`, to a Go struct type. In SPECIFIC_RECORD mode the full name of each message's writer schema selects the type. One deserializer then reads several record types from one topic.

`AvroSpecificTypeKey` is the fallback for a name that has no entry. A name with no entry and no fallback returns `ErrAvroSpecificTypeNotRegistered`, which wraps `ErrMissingAvroSpecificType`. With neither key set, the error is `ErrMissingAvroSpecificType` alone. `Configuration.Validate` reports a type that is not a struct, or a pointer to one, for either key. Java likewise rejects a class that is not a `SpecificRecord`. Use `avroReaderSchema` for schema evolution.

### Avro reader schema is a Go-only key

Java has no `avroReaderSchema` key. In Go it names a reader schema, as raw Avro JSON, for writer-to-reader resolution. See "Go-only configuration keys".

### AvroRecord wrapper and primitive schemas

Go serializes `*avro.AvroRecord`, from the package `pkg/gsrserde-go/serializer/avro`. It pairs a schema string with a value. It plays the role of Java's `GenericContainer`. Top-level primitive schemas such as `"string"` are accepted. Java consumers decode them, so rejecting them would add no safety.

### Avro GENERIC_RECORD is the default

When `avroRecordType` is absent, Go returns generic records as `map[string]interface{}`. Java fails on the first decode when the key is missing. That failure is an accident, not a contract.

### Avro logical type and union shapes

Go returns the decoded form that hamba/avro produces. A union branch that holds a record decodes as a map keyed by the record full name. Primitive branches decode as plain values. Logical types decode to Go types such as `time.Time` and `*big.Rat`. A call to `avro.Register` on hamba's global configuration does not affect this library. The library decodes with its own private configuration, so a schema cannot pick a host type.

### Protobuf imports resolve against the Java dependency set

Imports resolve against the same set as Java. That set holds the well-known types, `google/type/*`, `additionalTypes/decimal.proto`, `metadata/metadata.proto` and `wire/extensions.proto`. The last file is the text of the Wire 7.0.1 jar, with its Square license header. A schema can use its options, such as `(wire.since)`. Any other import fails to parse with an error that names it. Java cannot resolve custom imports either.

A message whose file imports a file outside that set, such as a file of your own, still serializes, as in Java. Go then registers the text that Java registers, byte for byte. That text holds the root file alone, and the import stays as a name. The message index comes from the compiled descriptor and matches Java. The record bytes match for the plain-field messages the fixtures cover. Other shapes can differ in field order, as the list of smaller differences describes. Neither client can decode such records later. The Go and the Java deserializer both fail on the import, because the registry holds only the root file. To make the records readable, define the imported types in the same file or use an import from the supported set.

### Protobuf POJO mode picks the generated type from a resolver

In POJO mode with a template under `ProtobufPOJOTypeKey`, the deserializer returns that one type. A message name on the wire that differs from the template is an error. A schema that carries no message name, such as the one from `Deserializer.GetSchema`, must contain the template message. The same check applies to a configured message descriptor.

Without a template, Java 3.0.0 derives the class from the schema and requires a `com.google.protobuf.Message`. Go does the same through a type resolver. The name of the message on the wire is looked up with `FindMessageByName`, and the result is a new generated message that `proto.Unmarshal` fills. The default resolver is `protoregistry.GlobalTypes`, which holds every generated type that the program links in. `ProtobufTypeResolverKey` takes any `common.ProtobufTypeResolver`, such as a private `*protoregistry.Types`. One deserializer then reads several message types.

An unknown name returns `ErrProtobufTypeNotRegistered`, which wraps `ErrMissingProtobufPOJOType`. The key `protobufMessageAllowlist` in the `GsrConfig` map limits the names that may be resolved. It has the syntax of `jsonClassNameAllowlist`, and a bare `*` is an error. As in Java, an empty list allows every name, so a program that reads untrusted topics should set a list or a private resolver. A name outside the list returns `ErrProtobufTypeNotAllowed`, which wraps `ErrInvalidProtobufPayload`.

### Raw-bytes encode and decode handle the Protobuf message index

Java `GlueSchemaRegistrySerializer.encode` writes the bytes that you give it. For Protobuf, the caller adds the message index first. Java `getData` returns the bytes with the index still on.

Go does this work inside the client. `Serializer.Encode` and `GsrEncoder.Encode` add the index for a PROTOBUF schema. Set `Schema.AdditionalInfo` to the full message name, or the call fails. `GsrDecoder.Decode` removes the index. The frame and the index are the same as Java. Only callers of the raw-bytes API see the difference. Do not add or strip the index yourself, or it will appear twice.

`Serializer.Encode` checks JSON bytes against the schema before it registers anything, as Java does. Empty JSON bytes are rejected. It does not check Avro or Protobuf bytes.

### Unknown protobuf message names fail at encode time

If the schema names a message that the descriptor does not contain, Go fails when it encodes. This matches core Java. It is stricter than the multilang preprocessor, which accepts the name.

### Ignored Jackson keys and class names

Go accepts and ignores these Java keys: the Jackson feature keys and `protobufClassNameAllowlist`. Go never loads a class by name from configuration. The Java `httpClientBuilder` is set in code and is not a configuration key.

### Secondary deserializer is a Go value

Java sends a message to a secondary deserializer when its first byte is not the Glue Schema Registry (GSR) version byte, 3. Java names the class in the `secondaryDeserializer` key and loads it. Go takes a value under the typed key `common.SecondaryDeserializerKey`. The value implements `common.SecondaryDeserializer`, which has the method `Deserialize(topic string, data []byte) (interface{}, error)`. A `*deserializer.Deserializer` has it, so one can serve as the secondary. A class name under `secondaryDeserializer` in the `GsrConfig` map is ignored. A value of another type under the typed key is reported by `Configuration.Validate`.

`Deserializer.Deserialize` passes a non-empty message whose first byte is not 3 to the secondary deserializer, with the topic. Its result and its error come back, with the error wrapped. Such a message causes no Glue call. A message that starts with 3 takes the GSR path. Without a secondary deserializer, a message that is not GSR-framed returns `ErrIncompatibleData`, as before.

### schemaNameGenerationClass is not supported

Java loads a class by name to build schema names. Go has no class loading. Use the `schemaName` key for a fixed name, or pass a `SchemaNameStrategy` to `NewSerializerWithEncoderAndStrategy`.

The serializer calls `SchemaName(topic, data, isKey)` on the strategy. It is the one method of the interface, and it takes the inputs of the longest Java overload. `data` is the value passed to `Serialize`. Set `isKey` with the typed key `IsKeyKey`, a bool. It is false by default.

### Cache size and time to live are checked at load

A `cacheSize` of zero turns the schema cache off, as `maximumSize(0)` does in Caffeine and Guava. Every encode and every decode then calls Glue. The core `CacheOptions` field `Disabled` is the same switch for a cache built by hand.

A negative `cacheSize` fails with `ErrInvalidCacheSize`, and a `timeToLiveMillis` of zero or less fails with `ErrInvalidCacheTTL`. So do empty values and values that are not numbers. Java throws `IllegalArgumentException` for the same values when it builds the cache. Go fails earlier, when it loads the configuration.

### Schema evolution polling sleeps before each check

After registering a schema version that is not yet AVAILABLE, Go sleeps 3 seconds before each of up to 10 status checks. Java sleeps once and then polls. Go gives Glue more time per check.

### userAgentApp is an application name

`userAgentApp` is an application name, not a version. The user agent is `glue-schema-registry-go/<name>`. Java can change the name later with `overrideUserAgentApp`. Go cannot. It fixes the name when it builds the client, so set the key in the configuration.

Every Glue request also carries the token that Java adds. It looks like `autoreg/<0|1>:compress/<0|1>:secdeser/<0|1>:app/<name>/<version>`.

The flags are:

- `autoreg` is 1 when `schemaAutoRegistrationEnabled` is true.
- `compress` is 1 when `compression` is `ZLIB`.
- `secdeser` is 1 when a secondary deserializer is set.

The version is 3.0.1, the Java release that Go follows.

A character in the name that a header cannot carry becomes an underscore. The token has no switch.

The core decoder sets `secdeser` when the `secondaryDeserializer` key holds a value. The deserializer sets that key from the typed `SecondaryDeserializerKey` value.

### HTTP client and Glue client are options

Java 2.0.0 lets callers inject an `SdkHttpClient.Builder` in code, and it then ignores `proxyUrl`. Java also has constructors that take a `GlueClient`. Go has two options of type `core.ClientOption`, in the package `core`:

- `core.WithHTTPClient(c aws.HTTPClient)` sends the Glue requests through `c`. The `proxyUrl` key is then ignored, and not validated, as in Java. A `*http.Client` is an `aws.HTTPClient`.
- `core.WithGlueClient(c core.GlueClient)` makes the encoder or decoder call `c` and builds no Glue client. `Close` still gates the calls to `c`. The configuration still has to resolve a region.

`core.NewGsrEncoder`, `core.NewGsrDecoder`, `serializer.NewSerializer` and `deserializer.NewDeserializer` take them as trailing arguments. Existing calls compile unchanged. An option that sets the credentials provider wins over the configuration.

```go
transport := &http.Client{Transport: myRoundTripper}
s, err := serializer.NewSerializer(cfg, gsrcore.WithHTTPClient(transport))
```

### Smaller differences

Go is stricter than Java in these places, or differs where callers cannot see it:

- A truncated zlib stream fails with `io.ErrUnexpectedEOF` inside `ErrGSR`. The Java inflater loops on it.
- A call after `Close` returns `ErrClosed`. Java's `close` keeps no state.
- An `endpoint` or `proxyUrl` with a path and no host fails when the configuration loads. Java fails at the first request.
- After `CreateSchema` returns `AlreadyExistsException`, Go puts the version metadata once. Java puts it twice, and Glue ends in the same state.
- Go registers a new version after a lookup failure only when the error is an `EntityNotFoundException`. Java reads the error text alone. A denied or throttled lookup is never retried as a write.
- A protobuf map entry that breaks the map entry rules is rejected. It has no valid descriptor.
- In POJO mode and with JSON class names, the allowlist is checked before the schema text is parsed. Both clients reject a denied name.
- Every external `$ref` in a JSON schema is refused, and Go never fetches one.
- The JSON serializer rejects payload text after the first JSON value. Java ignores it.
- The JSON deserializer rejects empty data, data of only whitespace, and data with text after the first value.
- `ProtobufSerializer.Validate` rejects malformed wire bytes. Java's `validate` accepts any bytes.
- `ProtobufSerializer.Serialize` returns the message without the message index. The core encoder adds it, so the frame and the index match Java.
- The protobuf serializer marshals with `Deterministic: true`, so equal messages give equal bytes. Plain fields come out in field number order, as Java writes them. Java writes every field in number order and keeps map entries in insertion order. The same rules apply inside nested messages, for generated and dynamic messages alike. Go writes four shapes in another order:
  - A member of a non-synthetic `oneof` numbered below a plain field comes after the plain fields. A proto3 `optional` field is a plain field.
  - Two or more non-synthetic `oneof` groups declared in another order than their field numbers come in declaration order.
  - An extension numbered above a plain field comes before the plain fields.
  - A map with two or more entries set in another order than ascending key comes sorted by key.

  Both orders are valid encodings. Any protobuf parser reads them to the same message.
- The protobuf schema text cache holds 200 entries, where Java holds 100.

## Security notes

- Inflate cap. The decoder stops inflating at 64 MiB by default. A small compressed payload cannot expand without bound. `maxDecompressedBytes` sets another cap.
- Avro limits. By default a bytes or string value is limited to 1 MiB, and an array to 1<<20 elements. `avroMaxByteSliceSize` and `avroMaxSliceAllocSize` set other limits. A schema whose array items occupy no bytes, such as `array<null>`, is rejected. After decoding, the value is walked and any negative-length slice is an error.
- Residual map allocation risk. hamba/avro has no limit on map size. A map costs about 40x its encoded size in memory. A 10 MiB payload of unique keys measured about 376 MiB of heap. The outer 64 MiB inflate cap and the transport message size limit bound the input.
- Open advisories. hamba/avro v2.31.0 has three open advisories without an upstream fix: GO-2026-5046, GO-2026-5047 and GO-2026-5048. Re-run `scripts/govulncheck-gate.sh` when you update, and empty its allowlist when hamba ships a fix.
- External references. `$ref` resolution is disabled in JSON schemas. A schema that points at a file or URL is rejected with `ErrExternalSchemaRef`.
- Class resolution. Java hardened class resolution in 2.0.0, 3.0.0 and 3.0.1 for JSON className, Avro SPECIFIC_RECORD, Protobuf POJO and secondaryDeserializer. Go never loads a type by name. The JSON className selects a type only from the map that the caller registers, and only behind the opt-in and the allowlist. A Protobuf POJO type comes from the resolver, which is the global registry unless the caller sets one. The one other analogue is the hamba/avro type registry. The library uses a private configuration, so `avro.Register` calls elsewhere in the process have no effect.

## Go-only configuration keys

`avroReaderSchema` has no Java equivalent. Java defines the two assume-role names, but only its Kafka Connect Avro converter reads them. Go applies them to every client.

- `avroReaderSchema` is a raw Avro schema string. When set, the deserializer resolves writer-encoded bytes into this reader schema. It drops unknown fields, fills defaults and applies type promotion. Java has no such key. It is the Go route to writer-to-reader resolution, including for SPECIFIC_RECORD. Set it in the `GsrConfig` map or as the typed key `AvroReaderSchemaKey`. The typed key wins when both are set.
- `assumeRoleArn` makes the client call the Security Token Service AssumeRole operation for Glue access.
- `assumeRoleSessionName` names the assumed-role session. It defaults to `aws-glue-schema-registry-go`.
- `maxDecompressedBytes`, `avroMaxByteSliceSize` and `avroMaxSliceAllocSize` set the decode limits that the key table lists. Java 1.11.4 allows strings, bytes and arrays up to about 2 GiB, so the defaults are the safe side of that range.

## Minimum Go toolchain

The `go` directive in `go.mod` stays at 1.25.0, so library users need Go 1.25 or later.

Release builds need go1.27.5 or later. Earlier releases carry standard library advisories that the vulnerability gate rejects. Run `make release-check`. It checks the toolchain floor, runs the vulnerability gate and runs the unit tests.

## Integration tests

The `integration-tests` module has fake-mode and real AWS scenarios, plus Java interop scenarios. See `integration-tests/README.md`.

## Contributing

See `CONTRIBUTING.md`.

## License

See the main project LICENSE file.
