// Package avro decodes Avro binary payloads into Go values with hamba/avro.
//
// # Decoder limits
//
// The decoder reads untrusted bytes, and hamba/avro v2.31.0 has advisories
// without an upstream fix (GO-2026-5046, GO-2026-5047 and GO-2026-5048). The
// package bounds the reachable cases:
//
//   - A bytes or string value is limited to 1 MiB and an array to 1<<20 items.
//   - Block counts that overflow the running array size leave a slice of
//     negative length. The decoded value is walked after decoding, and any
//     negative length is an error.
//   - A schema with an array whose items occupy no bytes, such as
//     array<null>, is rejected when it is parsed. Such items would turn a few
//     bytes into seconds of work.
//
// Residual risk: hamba/avro has no limit on map size. A map costs about 40
// times its encoded size in memory, so a payload of N bytes can take about 40N
// bytes of heap. The payload size is bounded by the outer decompression cap
// and the Kafka message size limit, and nothing in this package lowers that
// bound further.
package avro
