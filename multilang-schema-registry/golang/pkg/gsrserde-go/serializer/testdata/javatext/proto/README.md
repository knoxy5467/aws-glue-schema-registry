# Protobuf schema text the Java client registers

`TestProtobufSchemaText_MatchesJava` reads every directory here as one row. A new directory is a new row. For each top-level message of the file, the test checks four things:

- `GetSchemaDefinition` returns the Java text byte for byte.
- The Go deserializer parses that text and decodes the record that the Go serializer wrote.
- The decoded record holds the same values. The test sets every field except groups. Java prints a group as a message field, so the Go deserializer reads a group as an unknown field under that text.
- The descriptor that the deserializer built from the text prints the same text again.

## Files in each directory

- `descriptors.pb` is the protoc 3.25.5 output for the file, with `--include_imports`. The file itself is the last one in the set.
- `<Message>.txt` is what Java `ProtobufSerializer.getSchemaDefinition` returns for `DynamicMessage.getDefaultInstance` of each top-level message.
- `ERROR` is in place of the texts when Java throws. Go keeps printing such a file.

## Sources

Paths are relative to the repository root. The Java tree is aws-glue-schema-registry 3.0.1. Only the crafted sources are checked in, next to their descriptors.

| Directory | Source | protoc root |
|---|---|---|
| `javaserde_AllTypesSyntax2` | `serializer-deserializer/src/test/proto/AllTypesSyntax2.proto` | `serializer-deserializer/src/test/proto` |
| `javaserde_AllTypesSyntax3` | `serializer-deserializer/src/test/proto/AllTypesSyntax3.proto` | same |
| `javaserde_TestOrderingSyntax3Options` | `serializer-deserializer/src/test/proto/TestOrderingSyntax3Options.proto` | same |
| `javaserde_TestSyntax2OneOfs` | `serializer-deserializer/src/test/proto/TestSyntax2OneOfs.proto` | same |
| `javaserde_TestSyntax3CustomOptions` | `serializer-deserializer/src/test/proto/TestSyntax3CustomOptions.proto` | same |
| `javaserde_TestSyntax3Optional` | `serializer-deserializer/src/test/proto/TestSyntax3Optional.proto` | same |
| `javaserde_WellKnownTypesTestSyntax3` | `serializer-deserializer/src/test/proto/WellKnownTypesTestSyntax3.proto` | same |
| `kconnect_PrimitiveTypesSyntax3` | `protobuf-kafkaconnect-converter/src/test/proto/PrimitiveTypesSyntax3.proto` | `protobuf-kafkaconnect-converter/src/test/proto` |
| `sharedgtype_google_type_money` | `multilang-schema-registry/shared/test/protos/google/type/money.proto` | `multilang-schema-registry/shared/test/protos` |
| `sharedgtype_google_type_phone_number` | `multilang-schema-registry/shared/test/protos/google/type/phone_number.proto` | same |
| `crafted_BytesDefaults` | `BytesDefaults.proto` in the directory | the directory |
| `crafted_Coverage2` | `Coverage2.proto` in the directory | the directory |
| `crafted_Coverage3` | `Coverage3.proto` in the directory | the directory |
| `crafted_WireSince` | `WireSince.proto` in the directory | the directory |
| `plan_U_foo__bar` | `U_foo__bar.proto` in the directory | the directory |

The crafted files cover what the Java tree does not:

- `BytesDefaults.proto` has bytes defaults that Wire prints without quotes, on one line and on several.
- `Coverage2.proto` is proto2. It has a public import, extend blocks, a group, a default of every kind, packed, ctype, jstype, json_name and custom options. It also has extension and reserved ranges, an enum alias, a map, a oneof, and a service with options and all four streaming forms.
- `Coverage3.proto` is proto3. It has optional fields, maps, two oneofs, the well-known and `google/type` imports, metadata options and every file option of protoc 3.25.5.
- `WireSince.proto` sets the option `(wire.since)` from `wire/extensions.proto`. Java keeps the import and drops the option.
- `U_foo__bar.proto` has a field named `foo__bar`. Java throws on the empty part between the two underscores.

## Regenerating the expected files

The expected files come from `SchemaTextRunner.java` in the parent directory, run in its `proto` mode with Java 17. Put schema-registry-serde 3.0.1 and its dependencies on the class path and keep it in `SERDE_CLASSPATH`. `mvn dependency:build-classpath` on a pom that depends on `software.amazon.glue:schema-registry-serde:3.0.1` prints it. The runner makes no AWS call.

`manifest.tsv` in this directory has one tab-separated row per case: group, directory name, protoc root and file. The roots match the table above and are relative to the repository root. The runner reads `<directory>.pb` from a descriptor directory. It writes `<directory>/<Message>.txt` for each top-level message, or `<directory>/ERROR`.

Run every command from the repository root, the directory that holds `serializer-deserializer`. The paths below are relative to it. `WKT_DIR` holds the `google/protobuf/*.proto` files from protobuf-java 3.25.5. For example, unpack them from `protobuf-java-3.25.5.jar` into an empty directory with `unzip protobuf-java-3.25.5.jar 'google/protobuf/*.proto' -d "$WKT_DIR"`.

```sh
J=multilang-schema-registry/golang/pkg/gsrserde-go/serializer/testdata/javatext
DEPS=multilang-schema-registry/golang/pkg/gsrserde-go/internal/protoschema/deps
SHARED=multilang-schema-registry/shared/test/protos
OUT=$(mktemp -d)
mkdir -p "$OUT/pb" "$OUT/classes"
while IFS=$'\t' read -r group label root file; do
  protoc -I"$root" -I"$DEPS" -I"$SHARED" -I"$WKT_DIR" --include_imports \
    --descriptor_set_out="$OUT/pb/$label.pb" "$file"
done < "$J/proto/manifest.tsv"
javac -cp "$SERDE_CLASSPATH" -d "$OUT/classes" "$J/SchemaTextRunner.java"
java -cp "$OUT/classes:$SERDE_CLASSPATH" SchemaTextRunner proto \
  "$J/proto/manifest.tsv" "$OUT/pb" "$OUT/java"
```

Then copy the results next to the manifest. Each `$OUT/pb/<directory>.pb` becomes `<directory>/descriptors.pb`, and the files under `$OUT/java/<directory>` go into `<directory>`:

```sh
while IFS=$'\t' read -r group label root file; do
  cp "$OUT/pb/$label.pb" "$J/proto/$label/descriptors.pb"
  cp "$OUT/java/$label"/* "$J/proto/$label/"
done < "$J/proto/manifest.tsv"
```
