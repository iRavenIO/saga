# migrations/clickhouse

The tables of the trace store. `{saga}`, `{huginn}` and `{odin}` stand for the databases of the installation: `north_saga` for one with the name `north`, `saga` for `dev`.

| File | What it does |
|---|---|
| `0001_init.sql` | `span`, the view `span_facts`, `trace`, `score`, `media`, `dataset_item`, `experiment_row` |
| `0002_users.sql` | the read-only user `odin_grafana`, with no access to content |
| `0003_path.sql` | the columns of the path of a call, on `span`, `span_facts` and `trace` |
| `0004_owner.sql` | `span.owner`, whose a trace is, and `score.comment_until`, when a comment ends |
| `0005_comment.sql` | `score.comment_most`, the latest end a comment may get, and when its text is removed |
| `0006_search.sql` | `span.ix_text`, one index over the words of both sides of a span, in place of `ix_in` and `ix_out` |
| `0007_call_end.sql` | `call_end`, the calls of the last days in the order of their ends, for the alert rules, and the view that fills it |
| `0008_score_app.sql` | `score.app`, the application that gave a score for its user |
| `0009_evals.sql` | `dataset_item.added`, the version an item came with; an index over `written_at` on `span` and `trace`, for judges and review queues |
| `0010_media.sql` | an index over `media` on `span`, for the traces that show a file |
| `0011_dashboards.sql` | `span_facts` shows each span once; the bounds of the user for Grafana |
| `0012_item_group.sql` | `dataset_item.item_group`, by which a dataset is cut into parts; the evals service fills it in for the items from before |
| `0013_item_person.sql` | `dataset_item.person`, a hash of the person that somebody gave with an item |

Statements in a file are parted by `-- +next`.

## Use

`saga migrate` applies them when a trace store is set. Otherwise the ingest service applies them later.

`0006` leaves work to the store, which drops and makes indexes after the merges that run and reads all content once. Search works meanwhile, only slower. To see what is left:

```sql
SELECT command, create_time, parts_to_do, latest_fail_reason FROM system.mutations WHERE database = 'saga' AND NOT is_done
```

`0007` copies the calls of the last 2 days and is done when it returns.

If `saga migrate` fails because the store was busy, run it again. Every statement is safe to send twice.

## Depends on

`odin/pkg/migrate` applies them. `internal/chq` writes the tables.

## Rules

- `input`, `output` and `media` are removed at `content_until`, the whole row at `row_until`. The comment of a score is removed at `comment_until`, and not before a day after `at`. A replaced row keeps its text until the store merges it away or its own end comes. The rest of a score has no end yet.
- `call_end` holds no content, person or session, and a row goes at most three days after the call ended. The store fills it, not the writer.
- `span_facts` names its columns, so a new column stays hidden until it is added.
- The user for Grafana reads no content.
- The expression of `ix_text` is that of `internal/chq/words.go`. If one changes, the other does, with a migration that makes the index again.

- No file names a database without the braces (`database_test.go`). For `dev` a file that was released reads as before, to the byte.

## Test

```sh
go test -count=1 -tags=integration -run 'Grafana|Migrate' ./internal/app
```
