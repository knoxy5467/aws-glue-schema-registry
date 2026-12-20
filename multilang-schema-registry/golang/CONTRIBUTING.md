# Contributing

This file covers local setup and the conventions for changes to the Go client of the AWS Glue Schema Registry.

## Toolchain

- The module directive in `go.mod` is `go 1.25.0`. Library users need Go 1.25 or later.
- Release builds need go1.27.5 or later, because older releases carry standard library advisories that the release gate rejects.
- Run `make check-toolchain` to see whether the local toolchain meets the release floor.
- The library is pure Go. There is no cgo bridge and no native library, so `CGO_ENABLED=0` builds work. Do not add `import "C"` under `pkg/gsrserde-go/`.
- Keep checksum verification on. Do not set `GOSUMDB=off`. If the public module proxy is unreachable from your network, set `GOPROXY=direct` and leave the checksum database alone.

## Layout

```
golang/
  go.mod                         library module
  pkg/gsrserde-go/               serializer, deserializer, core, common, avro helpers
  integration-tests/go.mod       separate module for fake and real AWS scenarios
  integration-tests/java-interop Java sidecar used by the interop scenarios
  scripts/                       toolchain check and vulnerability gate
```

Each `go.mod` is independent. Run Go commands from inside the module you want to exercise.

## Tests

| Tier        | Location                            | Build tag     | Needs                                   |
| ----------- | ----------------------------------- | ------------- | --------------------------------------- |
| Unit        | `_test.go` next to production code  | none          | nothing                                 |
| Integration | `integration-tests/tests/`          | `integration` | `AWS_INTEGRATION=1`, Docker for Kafka   |

- `go test ./...` in the library module runs only unit tests. They use fakes and local `httptest` servers and never call AWS.
- Integration scenarios run against an in-memory Glue fake by default (fake mode). Setting `GSR_GLUE=real` switches them to real AWS and bills the account in use. See `integration-tests/README.md` for which scenarios run in which mode.
- Every file under `integration-tests/tests/` starts with `//go:build integration`.
- Every behavior change ships with a unit test that fails before the change. Wire-format tests assert the exact byte layout.

Useful targets:

| Target                    | What it does                                                     |
| ------------------------- | ---------------------------------------------------------------- |
| `make build`              | builds the library                                               |
| `make test`               | unit tests; `COVERAGE=true` writes a coverage report             |
| `make test-integ`         | integration scenarios in fake mode                               |
| `make test-integ-real`    | integration scenarios against real AWS (bills the account)       |
| `make java-sidecar-build` | builds the Java sidecar jar and image for the interop scenarios  |
| `make release-check`      | toolchain floor, vulnerability gate, then unit tests             |

## Release gate

`make release-check` runs `scripts/check-go-toolchain.sh`, then `scripts/govulncheck-gate.sh` on the library, integration and demo modules, then the unit tests. The vulnerability gate has an allowlist for the open `hamba/avro` advisories listed in the README. Empty the allowlist when a fixed release is adopted.

## Java version alignment

The interop sidecar pins the Java library version in `integration-tests/java-interop/pom.xml` as `gsr.version`. Bump `gsr.version` together with the repo version in the parent `pom.xml`. Then rebuild the sidecar with `make java-sidecar-build` and re-run the interop scenarios.

## Pull requests

- One concern per change.
- Say what changed, why, and how you verified it. Paste the `go test` output for the surface you touched. If you could not run a step, say so.
- Run `gofmt` before committing. `go vet ./...` and `go vet -tags=integration ./...` (inside `integration-tests`) must be clean.
- Keep doc comments in Go form, starting with the identifier name. Comments describe behavior. Put rationale and history in the commit message.
- Keep sentences in comments and docs short.

## Commit messages

- First line is at most 72 characters and uses the imperative ("Add X", not "Added X").
- Wrap the body at about 72 characters. Say what changed and why.
