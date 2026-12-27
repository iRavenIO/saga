# cmd/saga

The one program of Saga. Its first argument chooses the service.

| File | What it does |
|---|---|
| `main.go` | reads the argument, ends on SIGTERM or interrupt, sets the exit code |

## Use

```sh
go run ./cmd/saga version
go run ./cmd/saga            # prints: usage: saga ingest|query|evals|migrate|version
```

Exit codes: 2 for a wrong argument, `version.ExitRefused` when the installed release refuses this one, 1 for any other failure.

The settings of the environment are listed in the [root README](../../README.md).

## Depends on

`internal/app` and `odin/pkg/version`. Nothing imports it.

## Rules

Nothing is decided here. A service is added in `internal/app`, so that the tests can reach it.

## Test

The integration tests of `internal/app` build this program and run it.
