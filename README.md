# Saga

Saga keeps the traces of model calls for Odin: what was asked, what answered, how long it took and what it cost.

Odin is a platform for one tenant that gives an application sign-in, a model gateway, traces, and each user's own encrypted data. Saga is for the people who run such an installation and build on it. What Odin does and how to install it is on [odin.iraven.io](https://odin.iraven.io).

## Status

In use as a part of Odin. Some parts are not finished:

| Works | Not built |
|---|---|
| Writing spans from the queue, with content cut and masked; the routes a program sends spans, scores and media to, also with a standard OpenTelemetry library | These routes for users' own keys and other applications, to which Heimdall does not give the scope `saga.ingest` yet (403) |
| Reading: traces, one trace, sessions, users, saved views, the overview, the live stream, the counts of the ready views | Export |
| Alert rules on errors, times, cost, calls and scores, judged every minute; Odin tells who should know | Their page in the panel |
| Search for words of any script in the content that is kept, for members who may read it; each search is recorded and bounded | Parts of a run without spaces (Chinese, Japanese, Thai); words that are split over the pieces of a streamed answer, or stand behind an escape in JSON |
| Links that show one trace to anybody who has the link, for a time, and a list of who shared what | The page that shows a shared trace: the link answers JSON |
| The routes of the masks, and serving stored media | Their pages in the panel |
| Score configs and scores, each score with the application that gave it; review queues | Their pages in the panel |
| Prompts with versions and labels, datasets, judges and experiments, called through Huginn with the key `saga.evals.key` | Their pages in the panel. They were not tried against a running Huginn, only against a stand-in |
| Tables in rqlite and ClickHouse, a ClickHouse user for Grafana | Dashboards, retention |

## What it needs

- Go 1.27.
- rqlite, ClickHouse, NATS with JetStream, a Valkey or Redis cache, a key service (Vault or OpenBao), an S3 object store.
- The shared module `github.com/iRavenIO/odin`. `go` fetches it.

## Build

```sh
make build            # go build ./... and bin/saga
go run ./cmd/saga version
```

The `Dockerfile` makes the container, without a shell and for a read-only file system. Its first lines show the command.

## Run

```sh
saga migrate          # makes the tables, then ends
saga ingest           # takes spans, scores and media from programs, and writes traces
saga query            # answers the routes
saga evals            # evaluations: their routes and their work
```

Each command reads these from the environment. All are needed.

`ODIN_NAME` (the name of the installation, 1 to 16 lower-case letters and digits; `dev` on a development stack), `ODIN_BASE_URL`, `ODIN_TENANT_ID`, `ODIN_SAGA_DB_URL`, `ODIN_CACHE_URL`, `ODIN_QUEUE_URL`, `ODIN_KEYSERVICE_URL`, and either `ODIN_KEYSERVICE_ROLE` or `ODIN_KEYSERVICE_TOKEN_FILE`.

Optional: `ODIN_HTTP_ADDR` (`:8080`), `ODIN_INTERNAL_ADDR` (`:8081`: `/healthz`, `/readyz`, `/metrics`), `ODIN_TRUSTED_PROXIES` (1), `ODIN_LOG_LEVEL=debug`.

Other settings come from Odin's settings, declared in `settings.go`. No content is kept until `saga.capture` is `content`. An entry of `saga.capture.names` has the form `<name>=<level>`.

A service also needs the published installation entry, which Odin writes. Running the services by hand has not been tried; the integration tests start them.

`ingest` and `query` are not ready (`/readyz`) while the trace store answers and lacks tables; `ingest` makes them and `query` waits. A store that is not set up or does not answer changes nothing, so on a new installation without one both are ready.

## Dashboards

The chart adds Grafana when `saga.grafana.enabled` is set, and mounts these files:

| File | What it is | Variables the chart sets |
|---|---|---|
| `dashboards/*.json` | the dashboards, mounted at `/var/lib/grafana/dashboards` | none; each finds the names of the databases itself |
| `grafana/provisioning/` | the one data source and the folder of the dashboards | `ODIN_CLICKHOUSE_HOST`, `_PORT` (native), `_SECURE`, `_USER` (the read-only user), `_PASSWORD` |
| `grafana/grafana.ini` | signing in through Heimdall as `cli_grafana` | `ODIN_BASE_URL`, `ODIN_GRAFANA_CLIENT_SECRET`, `ODIN_GRAFANA_SECRET_KEY` (random, its own to the installation) |

Grafana does not include the data source's plugin: install `grafana-clickhouse-datasource`, for which the files
were written in its version 4. Without it every panel fails.

No test starts Grafana. The tests run every query of every dashboard as the read-only user.

## Send from an OpenTelemetry library

Set `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` to `<address of Odin>/saga/v1/otlp/v1/traces`, `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` to `http/protobuf`, and give a key with the scope `saga.ingest` in the header `Authorization: Bearer <key>`. Only traces are taken, over HTTP and not gRPC. Which attributes are kept is in [`internal/ingest/otlp/mapping.go`](internal/ingest/otlp/mapping.go).

## Scripts of other origins

`POST /saga/v1/spans`, `/saga/v1/otlp/v1/traces`, `/saga/v1/scores` and `/saga/v1/media` are open to scripts of the listed origins. No other route is. A key does not belong in a browser.

A user's score is answered with 202, which does not mean stored. One that is sent before its trace is stored is lost: send it again.

## What goes into the ledger

[Vör](https://github.com/iRavenIO/vor) keeps sealed records of who did what. Where it is installed, the service `evals` tells it, before and after the act, of each `judge.changed`. Where it is not, Saga keeps nothing in its place.

| What | The record says |
|---|---|
| a judge was made, changed or removed | the judge, `made`, `changed` or `removed`, and its version |
| a prompt got a new version | the prompt, `version`, and the number |
| a label of a prompt points elsewhere, or is gone | the prompt, `label_set` or `label_removed`, and the version |

- No record holds a name, an instruction or a text.
- **What cannot be recorded first is not done**: `503 act_not_recorded`. While Vör is away the records wait on the disk, up to `saga.ledger.waiting` (100,000).
- A first record without a second means that nobody knows how the act ended.

Each copy of `evals` is a sender of its own and needs:

1. a folder of its own that outlives it and that the user of the container can write: `ODIN_VOR_DIR`, or `/var/lib/odin/vor`;
2. a key with the scope `vor.send` in a file: `ODIN_VOR_TOKEN_FILE`, or `/var/run/odin/vor.token`;
3. `ODIN_VOR_URL`, when Vör is not reached at `ODIN_BASE_URL`;
4. somebody who approves the sender `saga` in Vör.

## Not finished

Each key has its own room. All keys that one maker made have together at most 120 MiB a minute, half of the room of all keys, so one maker cannot take everything and one busy application does not shut out the others. All keys together leave 80 of 320 MiB a minute to users.

An upgrade from release 0.3.1: stop all its copies of `ingest` before the migrations of this version run (`migrations/README.md`).

## Test

```sh
make check                                         # format, vet, staticcheck
go test ./...                                      # no outside systems
go test -race -count=1 -tags=integration ./...     # needs the development stack
```

The integration tests need the development stack of [odin](https://github.com/iRavenIO/odin): clone it beside this repository and run `odin/dev/up.sh`. They share that stack. Tests of the writer make a work-queue stream and subjects of their own. The two tests that run the program itself use the shared stream `TRACE`, in either of its forms. A test skips with `NOT RUN` when Saga's tables are there already. Do not end a test run by force: its cleanup does not run then.

## Map

| Path | What it holds |
|---|---|
| [`cmd/saga`](cmd/saga/README.md) | the one program |
| [`internal`](internal/README.md) | all the Go code |
| [`migrations`](migrations/README.md) | tables |
| `settings.go` | the settings Saga declares, and the embedded migrations |
| `openapi.yaml` | every route; a test keeps it equal to the code |
| `Makefile` | `build`, `check`, `test`, `itest`, `openapi` |

## Licence

Apache License 2.0. See [LICENSE](LICENSE).
