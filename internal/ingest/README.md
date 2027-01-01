# internal/ingest

The routes programs send to, and the one writer of spans. The writer takes them from the stream `TRACE` (subject `odin.cmd.saga.trace`, consumer `saga-ingest`).

| File | What it does |
|---|---|
| `consume.go` | one batch: validate, level, Huginn's files, owners, programs' files, masks, insert, trace rows, ends of comments, live facts |
| `owners.go` | whose a trace and a span is, and the claims in the cache |
| `files.go` | looks for the files of the spans, with a time for each caller |
| `room.go` | the bytes and spans programs may send in a minute, and the stop while the writer is behind |
| `routes.go` | the routes, who may call them, and `readList`, which reads a list within its limits |
| `spans.go` | `POST /saga/v1/spans`, and `batch`: the rules, the bounds and the sending that both routes for spans share |
| `otlp.go` | `POST /saga/v1/otlp/v1/traces`: the types, the encodings and the answer of the OpenTelemetry protocol |
| `otlp/` | reads that protocol (`decode.go`; `wire.go` for protobuf, `text.go` for JSON) and makes Saga's spans of it (`mapping.go`) |
| `scores.go` | `POST /saga/v1/scores`: whose trace, the configs, the comment, one insert; `DELETE /saga/v1/scores/{id}`; `Give`, by which reviewers and judges score |
| `media.go` | `POST /saga/v1/media`: a signed address for one upload |
| `alerts.go` | the alerts `saga.ingest.behind` and `saga.ingest.dropped` |

## Use

`app` builds a `Writer` with a `Store`, a `Publisher`, `Capture`, `Masks`, `Media` and `Days`, and gives `Writer.Write` to the queue. See `internal/app/ingest.go`.

## Depends on

`domain`, `chq` and `store` (for the row types), `content`, `odin/pkg`. `app` imports it.

## Rules

- Content is stored only at the level `content`.
- Whose a span or a score is comes from the caller. What a run sends with its own credential is its user's, with the service that holds the run as `client`; a run sends spans and no scores or files. A trace has one owner for good: the user of the first span that arrived, or its key when it has no user. Another user's span is dropped when a program sent it. A call of Huginn is never dropped for its trace: it gets one of its own (`own_...`), with `trace:not_yours` or `trace:full` in `cut`.
- A rule for spans of programs goes into `batch`, so that neither route is a way around it. Both count against the same bounds.
- An OpenTelemetry attribute that is on no list in `otlp/mapping.go` is not kept. A new name goes among the facts only when it can never hold content: no mask runs over `meta`, and every reader sees it.
- A fact that does not fit its column is left out and counted (`left_out` in `meta`). It never costs the span.
- The tokens and credits of a trace are those of Huginn's calls. What a program reports stays on its own span.
- What is counted in `room.go` and not sent is given back, whatever ended the request.
- The OpenTelemetry and protobuf modules are for tests only. `TestModules_OfTestsOnly` checks it.
- A span stays with its first writer. Ids that begin with `cal_` are for Huginn.
- The writer needs the cache: without it nobody knows who was first, so the batch waits.
- A claim in the cache is made only for a span that will be written. The files of Huginn's spans are looked for before it.
- A span that breaks these rules is dropped by the writer and counted; the route does not tell.
- Programs may send so much that half of the stream stays free for Huginn. All keys together may take 240 of the 320 MiB a minute, so 80 are left for users. The numbers are in `room.go`.
- The queue is asked one question at a time how long its oldest message has waited. All requests share the answer.
- Every score of a user is answered with 202, which does not mean stored. One on a trace that is not theirs, or not stored yet, is dropped and counted (`saga_ingest_scores_dropped_total`). A score sent before its trace is stored is lost and must be sent again. The work is the same in every case; keep it so. A key without a user and a reviewer get 201.
- A comment never outlives the content of its trace. The writer looks after each batch and the route after each comment, since either can come second. The end moves earlier or later as spans arrive.
- A batch is acknowledged only when every step is done. Each step does no harm when done again.
- If the masks cannot be read or made, or they change while a batch is masked, nothing of the batch is written and it waits.
- A record whose mask panics is written at the level `facts`, counted (`saga_ingest_unmasked_total`) and logged without text. The rest of the batch goes on.
- The one minute limit covers the calls to the stores and the queue. The masking has no limit; `odin/pkg/detect` bounds its work.
- `Stopping` is the service's `ctx.Done()`, because the context of `Write` does not end. It is looked at between two records, and the batch is given back unwritten.
- The masks are read for every batch with content, so a change holds from the next batch.
- A record that breaks a rule, or a record of Huginn that names a file that is not there, is dropped and counted.
- A program's span loses a reference whose file is not there or is not of its type (`media:missing`, `media:type` in `cut`).
- If the object store does not answer, or a caller's files take more than 10 seconds, that caller's spans are written without references, with `media:store` in `cut`. Nobody else's are touched.
- A side that is a stream no mask can read is stored empty, with `unreadable:input` or `unreadable:output` in `cut`.
- A span 5 to 10 minutes ahead is left with `Delivery.Later` and written when it is due; the rest of its batch goes on. It never raises `saga.ingest.behind`.
- A span further ahead comes from a clock that is wrong. It is written at once with a time made from the arrival of its message (`home`), the same at each delivery, and counted (`saga_ingest_ahead_total`). `cut` keeps the time that was given (`clock:<time>`). More than 24 hours ahead, it is refused.
- When the queue does not say when a message arrived, the cache keeps the time of its first delivery (`saga_ingest_undated_total`).
- `TRACE` is a work queue. An acknowledged message is gone, so a gap in the stream is no loss: `Waiting` gives `First` only when a message was removed unread.
- One caller, that is a user and a key, has at most 10,000 spans in a trace. Calls beyond that get a trace of their own.

## Test

```sh
go test ./internal/ingest/...                                      # a store in memory
go test -count=1 -tags=integration -run 'Ingest|Mask|Media|Programs|OTLP' ./internal/app
```

## Not finished

The OpenTelemetry route attaches no files, and a page of another origin cannot send it gzip. Users' own keys and other applications are refused (403) until Heimdall gives them the scope `saga.ingest`. One record's masking cannot be interrupted. When the queue fails in the middle of a batch, the answer is 503 and a part of the batch is stored; sending it again repairs that.

Each key has its own room. All keys that one maker made have together at most 120 MiB a minute, half of the room of all keys, so one maker cannot take everything and one busy application does not shut out the others.
