# internal/app

Starts a service of Saga and joins the other parts to real stores.

| File | What it does |
|---|---|
| `app.go` | boot settings, connections, health routes, router, start and drain |
| `ingest.go` | builds the writer: trace store, masks, settings, object store (also used to serve media) |
| `evals.go` | builds the routes and the work of the evals service |
| `grafana.go` | gives the ClickHouse user for Grafana the password of the settings |
| `roles.go` | which role holds which permission |
| `*_test.go` | unit tests of roles and `openapi.yaml`; integration tests of the whole program |

## Use

`cmd/saga` calls `app.Run(ctx, "ingest")`, with one of `app.Services` or `app.Migrate`.

## Depends on

All other directories of `internal` except `apitest` (tests only), the root package, and `odin/pkg`.

## Rules

- `ODIN_NAME` is needed. It gives the databases of the trace store and the user for Grafana their names.
- Each service registers its own routes. `query` reads the trace store that the settings name and does not make its tables.
- When the service is told to stop, the open live streams end before the wait for the entry.
- When the `query` service is told to stop, it judges no more alert rules and gives the lease back at once.
- When the settings cannot be read, no content is kept.
- A changed setting of a store is followed without a restart.
- The integration tests run one after the other, since the names of the tables are fixed. Only the parts of `TestServices_StartReadyAndStopOnSIGTERM` run at once.

## Test

```sh
go test ./internal/app                                  # roles and openapi.yaml
go test -count=1 -tags=integration ./internal/app       # needs the development stack
# Writer tests use streams of their own; the two that run the program use TRACE.
SAGA_MEASURE=1 go test -count=1 -v -tags=integration -run OneMillion ./internal/app   # a million made-up traces, timed
SAGA_MEASURE=1000000,10000000 go test -count=1 -v -tags=integration -run CostOfAWindow ./internal/app   # an alert rule over so many calls
SAGA_MEASURE=1 go test -count=1 -v -tags=integration -run TestLive_SpanSpeed ./internal/app   # a span on its way to the stream
```

Without `SAGA_MEASURE`, these three tests pass without making or measuring anything, and say so in their log.

## Not finished

The `evals` service was not run against a real Huginn.
