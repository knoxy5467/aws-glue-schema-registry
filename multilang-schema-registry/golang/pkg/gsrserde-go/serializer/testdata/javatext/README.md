# Schema text that the Java client registers

The Java client does not register the caller's schema string. It parses the schema and registers the text its own printer writes. A Go producer must register the same text, or the two clients create separate schema versions for one schema. `SchemaTextRunner.java` writes the Java text for a set of inputs, so that Go tests can compare against it byte for byte.

## Files

- `SchemaTextRunner.java` calls `getSchemaDefinition` of the Java JSON Schema, Avro or Protobuf serializer and writes the result. It makes no AWS call. A failure is written to `<case>.error` in place of `<case>.java.txt`.
- `json/<case>.json` is a JSON Schema, exactly as both clients get it. `json/<case>.java.txt` is what Java `JsonSerializer.getSchemaDefinition` returns for it. That is Jackson's `JsonNode.toString()` of the parsed schema. `TestGetSchemaDefinition_MatchesJavaText` and the other tests in `serializer/json/json_schema_text_test.go` read every case in the directory, so a new pair of files is a new test case.
- `avro/<case>.avsc` is an Avro schema, exactly as both clients get it. `avro/<case>.java.txt` is what Java `AvroSerializer.getSchemaDefinition` returns for it. That is Avro 1.11.4 `Schema.toString()` of the parsed schema. Where Java rejects the schema, `avro/<case>.error` holds the exception, and Go must fail too. The tests in `serializer/avro/java_schema_text_test.go` read every case in the directory.

The JSON cases:

- `j01` to `j04`: one schema written compact, without a final newline, pretty and with its keys in another order.
- `j05_escapes`: `\/`, `\u` escapes of non-ASCII characters and an escaped backslash.
- `j06_numbers`: `1e2`, `0.10`, `1.0`, the integer `-0` and an integer beyond 64 bits.
- `j07_dupkeys`: a key given twice.
- `j08` to `j10`: tabs, carriage return and line feed (CRLF) with surrounding spaces, and `{}`.
- `j11_text_after_value`: a second value after the schema. Jackson stops after the first.
- `p01_double_forms`: numbers in both layouts of `Double.toString`, a subnormal and `-0.0`.
- `p02_dup_key_position`: a duplicate key keeps the position of its first use.
- `p03_control_chars`: control characters, delete (DEL), U+2028 and `\/`.

The Avro cases:

- `a01` to `a18`: the cases of the first Avro comparison. They cover layout, key order, dotted names, primitive objects, docs, aliases and defaults. They also cover fixed and logical types, nested namespaces, props, recursion, top-level enum, fixed and array, and escapes.
- `p01_double_defaults`: double and float defaults in both layouts of `Double.toString`, and string escapes.
- `p02_props_and_aliases`: the order of props and aliases in each kind of schema.
- `p03_order_values`: `ascending` is left out, `ignore` and `descending` are kept.
- `r01` to `r04`: names. The null namespace in a named namespace, references relative to the current namespace, names that are type names, and aliases.
- `r05_order_case`: `order` in upper and mixed case.
- `r06` and `r15`: string defaults of float and double fields, which Avro reads as doubles.
- `r07_reserved_keys`: keys that Avro reserves are dropped, other keys are props.
- `r08` to `r11`: an object that names a defined type, `error`, duplicate keys and a `namespace` that is not a string.
- `r12` to `r14`: prop values, whitespace around the schema and a size of `-0`.
- `e01` to `e04`: schemas that Java rejects. The first has text after the schema, and the second a `type` that is an object. The others have a size that is not an int and a string default that is not a number.

The Java text of each case is also an input of its own. Java returns it unchanged, and so must Go.

## Regenerating the Java files

The files were written with schema-registry-serde 3.0.1 on Java 17. Put the serde jar and its dependencies on the class path, for example from `mvn dependency:build-classpath` on a pom that depends on `software.amazon.glue:schema-registry-serde:3.0.1`. Keep that class path in `SERDE_CLASSPATH`. Use Java 17, as the client does. On Java 17 `Double.toString` prints extra digits for a few values, such as `9.999999999999999E22` for `1e23`. Go prints doubles as Java 19 and later print them, so no case holds such a value.

Run every command below from the repository root, the directory that holds `serializer-deserializer`. All paths are relative to it.

```sh
J=multilang-schema-registry/golang/pkg/gsrserde-go/serializer/testdata/javatext
OUT=$(mktemp -d)
javac -cp "$SERDE_CLASSPATH" -d "$OUT" "$J/SchemaTextRunner.java"
```

JSON Schema. The runner writes `<case>.java.txt` next to each `<case>.json`:

```sh
java -cp "$OUT:$SERDE_CLASSPATH" SchemaTextRunner json "$J/json" "$J/json"
```

Avro. Put each schema in `<dir>/<case>.avsc`. The runner parses it with `Schema.Parser`, wraps it in a record, enum symbol, fixed or array, and writes `<dir>/<case>.java.txt`:

```sh
java -cp "$OUT:$SERDE_CLASSPATH" SchemaTextRunner avro "$J/avro" "$J/avro"
```

Protobuf. `proto/manifest.tsv` has one tab-separated row per case: a group name, a label, the include root and the path under that root. The label is the name of the directory under `proto/`. The include roots are relative to the repository root, so the manifest works from there. The steps that compile each file with protoc 3.25.5 and run the runner in its `proto` mode are in `proto/README.md`.
