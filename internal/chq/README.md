# internal/chq

Every ClickHouse statement of Saga.

| File | What it does |
|---|---|
| `spans.go` | inserts spans and media rows, makes the rows of `saga.trace`, bounds a trace |
| `read.go` | `Reader`: runs every reading statement with its parameters and limits, and hides what ClickHouse says in an error |
| `where.go` | the condition of a `domain.Filter` on `saga.trace` |
| `traces.go` | the list of traces and one trace with its spans and scores |
| `shared.go` | what a share link shows: the spans that were written before it was made (`Shared`), and whether they name a file (`Refers`) |
| `search.go` | the traces whose content holds the words of a search |
| `overview.go` | the series, totals and top of the overview, from `saga.span` |
| `alerts.go` | the value of an alert rule over a window (`Measure`), of calls from `saga.call_end`; the time of the store (`Now`) |
| `people.go` | sessions and users |
| `media.go` | what is stored under the hash of a media file, and until when |
| `evals.go` | what review queues, judges, prompts, datasets and experiments read and write |
| `scores.go` | writes scores and takes one away, and holds their comments to the end of the content of their trace (`EndComments`) |
| `owners.go` | whose a trace is (`Owners`), and who wrote a span (`Writers`) |
| `columns_test.go` | a row has a value for each column that is named |
| `read_test.go` | the error is not passed on; the statement ends with its caller |
| `names.go` | puts the databases of the installation into a statement (`Statement`), and names the user for Grafana (`GrafanaUser`) |
| `users.go` | sets the password of the user for Grafana |
| `users_test.go` | the statement never holds the password |

## Use

```go
spans := chq.Spans{Conn: conn} // conn is a *ch.Conn
err := spans.Traces(ctx, tenant, []string{"trace-1"})
```

`app` and the integration tests use it this way.

```go
reader := &chq.Reader{Conn: querier, Tenant: tenant, Limits: chq.ReadLimits, Clock: clock.System{}}
list, err := reader.Traces(ctx, domain.Filter{User: "usr_a"}, nil, 50)
```

## Depends on

`domain`, `odin/pkg/ch`, `errs`, `logx`, the ClickHouse driver. `ingest`, `query` and `app` import it.

## Rules

- A statement says `{saga}` for the database. `Reader.In` and `Spans.In` say which installation it is, and `names.go` puts the name in.
- Values are bound or sent in native columns, never put into a statement's text. A reading statement sends them as ClickHouse query parameters (`{p1:String}`).
- Every reading statement names the tenant of the `Reader`, except that of `saga.media`, which has no such column.
- The columns of content and the comment of a score are selected only for a caller who may read content.
- No reading statement gives a row whose `row_until` has passed, or content whose `content_until` has passed, by the `Reader`'s clock. For an alert rule the end of its window stands in for that clock.
- The content of one trace is at most `MostContent` (32 MiB), read in a second statement.
- Every reading statement ends after 20 seconds, 200 million rows read or 1 GiB of memory (`ReadLimits`). That of an alert rule has less (`AlertLimits`), and names a function from a fixed list. The password statement holds only hexadecimal text made here.
- Every insert names its columns, so that it goes on working when a later version adds one. The lists `spanInto`, `mediaInto` and `scoreInto` stand beside the code that makes the values, in the order of the tables.
- The comment of a score is not shown after its `comment_until`. Its text can still be there, and every reader must check. `EndComments` moves that end earlier or later as spans arrive, and never past `comment_most`.
- A row of `saga.score` with `removed = 1` is no score. Every statement that reads scores skips it.
- A span sent again with the same `at` replaces the earlier row.

## Test

```sh
go test ./internal/chq
go test -count=1 -tags=integration ./internal/app
```

## Not finished

No statement for the export of traces.
