# migrations

The tables of Saga. The `.sql` files are built into the program by `settings.go`.

| File | What it does |
|---|---|
| `0001_init.sql` | the tables in rqlite: masks, views, alert rules, scores, review, datasets, experiments, judges, prompts, exports |
| `0002_score_config_used.sql` | `saga_score_config.scored`: a score names the config, so its type stays |
| `0003_alert_state.sql` | what an alert rule's judgements came to, and why it cannot be judged; `saga_lease`; `saga_alert_news`, what is still to be told |
| `0004_share.sql` | `saga_share`: the links that show one trace, with the hash of each token and who made and ended it |
| `0005_evals.sql` | `saga_prompt_version.made_with`, by which a version that is sent twice is made once; how far each judge has come |
| `0007_request_key.sql` | `saga_request_key`: the Idempotency-Keys, with the text of `odin/pkg/once`; `saga_dataset_write`: the version that a write of items took |
| `0008_experiment_skipped.sql` | `saga_experiment.skipped`: the items that an experiment with a system text left out |
| `0009_parts.sql` | the held-out part of a dataset, the parts that experiments saw, and what an experiment takes |
| `0010_dataset_secret.sql` | the key of the hash that stands for a person in a dataset |
| `0011_experiment_checks.sql` | what an experiment finds out about each answer by plain code |
| [`clickhouse/`](clickhouse/README.md) | the tables of the trace store |

## Use

```sh
saga migrate
```

The integration tests run this command.

## Depends on

`odin/pkg/migrate` applies the files. `store` reads and writes the tables.

## Rules

- Every table is `STRICT` and has `tenant_id`, `created_at`, `updated_at`. `saga_request_key` has none of the three: its text is that of odin. A table changed with `PATCH` has `version`.
- A released file is not edited, not even its comments: the names of documents in some of them (`41-saga-build.md`) point to papers that are not published. A change is a new, higher-numbered file.
- A new column always has a default, and a row with that default reads right. A writer always names its columns. So copies of an older version go on writing after a migration.

## Test

```sh
go test -count=1 -tags=integration -run Migrate ./internal/app
```

## Not finished

No code uses the table of exports today.

Release 0.3.1 does not name its columns in the trace store. Stop all its copies of `ingest` before the migrations of this version run. Spans wait in the queue meanwhile, for 24 hours at most.
