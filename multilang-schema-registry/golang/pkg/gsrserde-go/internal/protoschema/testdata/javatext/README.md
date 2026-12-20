# Java texts the parser must read

Each file is what Java `ProtobufSerializer.getSchemaDefinition` returns for a top-level message of one file. Every top-level message of that file gets the same text. The parser rejected each text before it learned the forms Wire prints: bare extension option names, `option php_generic_services` and bytes defaults without quotes. `TestParse_JavaText` reads every file here as one row.

The files come from `multilang-schema-registry/golang/pkg/gsrserde-go/serializer/testdata/javatext/SchemaTextRunner.java`, with schema-registry-serde 3.0.1. See `multilang-schema-registry/golang/pkg/gsrserde-go/serializer/testdata/javatext/proto/README.md` for how to run it. Paths are relative to the repository root.

| File | Source |
|---|---|
| `crafted_BytesDefaults.txt` | `multilang-schema-registry/golang/pkg/gsrserde-go/serializer/testdata/javatext/proto/crafted_BytesDefaults/BytesDefaults.proto` |
| `crafted_Coverage2.txt` | `multilang-schema-registry/golang/pkg/gsrserde-go/serializer/testdata/javatext/proto/crafted_Coverage2/Coverage2.proto` |
| `crafted_Coverage3.txt` | `multilang-schema-registry/golang/pkg/gsrserde-go/serializer/testdata/javatext/proto/crafted_Coverage3/Coverage3.proto` |
| `javaserde_TestOrderingSyntax3Options.txt` | `serializer-deserializer/src/test/proto/TestOrderingSyntax3Options.proto` |
| `javaserde_TestSyntax2CustomOptions.txt` | `serializer-deserializer/src/test/proto/TestSyntax2CustomOptions.proto` |
| `javaserde_TestSyntax3CustomOptions.txt` | `serializer-deserializer/src/test/proto/TestSyntax3CustomOptions.proto` |
| `kconnect_AllTypesSyntax2.txt` | `protobuf-kafkaconnect-converter/src/test/proto/AllTypesSyntax2.proto` |
| `kconnect_AllTypesSyntax3.txt` | `protobuf-kafkaconnect-converter/src/test/proto/AllTypesSyntax3.proto` |
| `kconnect_DecimalTypeSyntax2.txt` | `protobuf-kafkaconnect-converter/src/test/proto/DecimalTypeSyntax2.proto` |
| `kconnect_DecimalTypeSyntax3.txt` | `protobuf-kafkaconnect-converter/src/test/proto/DecimalTypeSyntax3.proto` |
| `kconnect_PrimitiveTypesSyntax2.txt` | `protobuf-kafkaconnect-converter/src/test/proto/PrimitiveTypesSyntax2.proto` |
| `kconnect_PrimitiveTypesSyntax3.txt` | `protobuf-kafkaconnect-converter/src/test/proto/PrimitiveTypesSyntax3.proto` |

The Java text of `serializer/testdata/userimport/proto2` has a bytes default too. `TestGetIndex_JavaTextWithUserImport` reads it from there.
