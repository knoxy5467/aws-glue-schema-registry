# Golden fixtures for wire-format parity

These binary fixtures check that the Go client reads and writes the same Glue Schema Registry (GSR)
wire format as the Java library. They are consumed by
`golden_bytes_parity_test.go` through `AssertGoldenBytes` in
`golden_assert_test.go`, and they seed the fuzz targets in `fuzz_test.go`.
All of it runs under plain `go test`, with no AWS access and no integration
tag.

## Fixtures

All fixtures use the universally unique identifier (UUID) `01020304-0506-0708-090a-0b0c0d0e0f10`, so a diff
between fixtures never comes from the UUID.

- `wire-only__none__fixed-uuid__hello.bin`: the 18-byte header (version
  `0x03`, compression `0x00`, 16-byte big-endian UUID) followed by the
  payload text `Hello`. The test builds the frame in Go and compares it byte for
  byte.
- `wire-only__zlib-java__fixed-uuid__repeated-greeting.bin`: the same header
  with compression `0x05`, followed by a zlib stream written by
  `java.util.zip.Deflater` at its default level. The payload is the string
  `Hello, Glue Schema Registry! ` repeated eight times. The test only checks
  that Go decodes the frame back to that string.

## What is and is not compared

The header is identical between Java and Go and is compared byte for byte.
The compressed body is interoperable, not identical. The deflate stream is
not specified by zlib. Different Go or Java releases may emit different
bytes for the same input. The zlib test for Go-produced output therefore
checks the header and the two zlib header bytes (`0x78 0x9c`). It also checks
that inflating the body returns the input. It does not pin the deflate stream.

## Regenerating the Java fixture

Run this with the `jshell` tool from a Java 17 install, from this
directory. It rewrites the Java fixture in the current directory:

```java
import java.util.zip.Deflater;
import java.io.*;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.UUID;

byte[] input = "Hello, Glue Schema Registry! ".repeat(8).getBytes("UTF-8");
Deflater d = new Deflater();
d.setInput(input);
d.finish();
ByteArrayOutputStream body = new ByteArrayOutputStream();
byte[] buf = new byte[1024];
while (!d.finished()) { body.write(buf, 0, d.deflate(buf)); }
d.end();

UUID u = UUID.fromString("01020304-0506-0708-090a-0b0c0d0e0f10");
ByteBuffer header = ByteBuffer.allocate(18);
header.put((byte) 3).put((byte) 5)
      .putLong(u.getMostSignificantBits())
      .putLong(u.getLeastSignificantBits());
ByteArrayOutputStream out = new ByteArrayOutputStream();
out.write(header.array());
out.write(body.toByteArray());
Files.write(Paths.get("wire-only__zlib-java__fixed-uuid__repeated-greeting.bin"), out.toByteArray());
```

The Go-defined `none` fixture can be rewritten with
`go test -update-golden ./pkg/gsrserde-go/core`.

## Not included

Avro, JSON and Protobuf payload fixtures are not here. Without Java-produced
bytes they would only compare Go against Go.
