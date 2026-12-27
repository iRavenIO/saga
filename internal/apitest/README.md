# internal/apitest

For tests only. It holds the answers of real handlers against `openapi.yaml`.

| File | What it does |
|---|---|
| `apitest.go` | `Operation`, `Answer`, `Fields` |

## Use

```go
apitest.Answer(t, "GET", "/saga/v1/masks", status, body)
```

The tests of the routes call it.

## Depends on

`kin-openapi`. The integration tests of `internal/app` import it.

## Rules

An answer that the file does not describe fails the test.

## Test

```sh
go test -count=1 -tags=integration -run Masks_Routes ./internal/app
```

## Not finished

Request bodies are not compared with the handlers' types: no test calls `Fields` yet.
