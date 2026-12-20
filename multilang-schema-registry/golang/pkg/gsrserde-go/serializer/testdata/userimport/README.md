# Fixtures for a file that imports a file of the caller's own

Each directory holds a message whose file imports `acme/custom.proto`. That file is not in the supported import set. The Java serializer still writes such records. It registers the root file alone and keeps the import by name. Go must register the same text and write the same record bytes. `TestSerialize_ProtobufMessageImportingAUserFileMatchesJava` checks both.

## Files

- `acme/custom.proto` and `uses/holder.proto` are the sources. Go compiles them in the test.
- `message.txtpb` holds the field values in protobuf text format. Each message sets one field, so the bytes do not depend on field order.
- `java-schema.txt` is what Java `ProtobufSerializer.getSchemaDefinition` returns.
- `java-record.bin` is the record that Java writes with `SerializationDataEncoder`. It uses no compression and the schema version id `01020304-0506-0708-090a-0b0c0d0e0f10`.

The fixtures and their messages:

- `minimal`: `uses.Holder`, the case the import comparison described.
- `rich`: `uses.rich.Other`. The file has file options, maps, oneofs, proto3 optional fields, reserved ranges, nested types, enums and a service.
- `proto2`: `uses.two.Holder.Nested`. The file has required fields, defaults, extension ranges, packed and metadata options and a service with options.

- `phpservices`: `uses.php.Holder`. The file sets `php_generic_services`, which the Go descriptor types do not model. The Go parsers reject that option, so the test reads `descriptors.pb`, the protoc output for the file, instead of compiling the source.

Neither client can decode these records. Both fail on the import of `acme/custom.proto`.

## Regenerating the Java files

The files were written by `JavaUserImport.java` with schema-registry-serde 3.0.1 and protoc 3.25.5. Run it from this directory with Java 17. Put the serde jar and its dependencies on the class path. Pass the directory with `metadata/metadata.proto` (`../../../internal/protoschema/deps`) and the protobuf well-known types to protoc.

```sh
OUT=$(mktemp -d)
javac -cp "$SERDE_CLASSPATH" -d "$OUT" JavaUserImport.java
for case in "minimal uses.Holder" "rich uses.rich.Other" "proto2 uses.two.Holder.Nested" "phpservices uses.php.Holder"; do
  set -- $case
  protoc -I"$1" -I../../../internal/protoschema/deps -I"$WKT_DIR" --include_imports \
    --descriptor_set_out="$OUT/$1.pb" "$1/uses/holder.proto"
  java -cp "$OUT:$SERDE_CLASSPATH" JavaUserImport "$OUT/$1.pb" \
    uses/holder.proto "$2" "$1/message.txtpb" "$1"
done
cp "$OUT/phpservices.pb" phpservices/descriptors.pb
```
