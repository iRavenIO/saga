# internal

All Go code of Saga except the program and the settings. Go lets no other module import it.

| Directory | What it is for |
|---|---|
| [`app`](app/README.md) | starts the services and joins the parts |
| [`domain`](domain/README.md) | types and rules with no store and no HTTP |
| [`content`](content/README.md) | cuts and masks text |
| [`ingest`](ingest/README.md) | takes spans, scores and media from programs; writes spans from the queue |
| [`ledger`](ledger/README.md) | tells Vör, the ledger, of each judge and each prompt that changes |
| [`query`](query/README.md) | the routes of the query service |
| [`chq`](chq/README.md) | every ClickHouse statement |
| [`store`](store/README.md) | every rqlite statement |
| [`evals`](evals/README.md) | score configs, review queues, prompts, datasets, judges and experiments |
| `retain` | removes deleted users and files whose time is over |
| `opened` | records who read the content of somebody else's trace |
| [`apitest`](apitest/README.md) | holds real answers against `openapi.yaml` |

## Use and test

```sh
go test ./internal/...
```

## Depends on

`github.com/iRavenIO/odin/pkg`. `cmd/saga` imports `app`.

## Rules

- `domain` and `content` do no I/O.
- ClickHouse statements are only in `chq`, rqlite statements only in `store`.
- No text of a call, of a try or of a mask's pattern goes into a log, an error, an event or a metric.
