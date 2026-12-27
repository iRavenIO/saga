# cmd

The programs of Saga. There is one.

| Directory | What it is |
|---|---|
| [`saga`](saga/README.md) | the program; its first argument chooses the service |

## Use

```sh
go run ./cmd/saga version
```

## Depends on

`internal/app`. Nothing imports these packages.

## Rules

A service is an argument of `saga`, not a program of its own.

## Test

The integration tests of `internal/app` build the program and run it.
