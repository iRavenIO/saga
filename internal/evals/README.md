# internal/evals

The evals service: score configs, review queues, prompts, datasets, judges and experiments. It answers their routes and does their work.

| File | What it does |
|---|---|
| `routes.go` | each route with its permission, and what the handlers share |
| `score_configs.go` | score configs |
| `review.go` | review queues, who may review, the items, and filling the queues |
| `prompts.go` | prompts, versions, labels, comparing; writes the labels into the cache for `query` |
| `datasets.go` | datasets, their items, items from traces, export |
| `groups.go` | the group of an item, and filling it in for the items that have none |
| `judges.go` | judges; `try`: one question to a judge and the check of its answer |
| `judge_run.go` | one round of a judge over what was written since the last |
| `experiments.go` | experiments: make, stop, continue, rows, compare |
| `compare.go` | what a comparison counts: the cases, the scores, what is left out |
| `chance/` | the exact test on the cases, and its result in words |
| `enough.go`, `enough.json` | how much a dataset of a size can show; `tools/enough` makes the file |
| `run.go` | the run of an experiment |
| `system.go` | the call of an experiment with a system text, and which items it leaves out |
| `huginn.go` | calls to models through the public door of Huginn |
| `work.go` | what runs each minute, the locks in the cache, the alert `saga.evals.budget` |

## Use

`app` builds `Handlers`, calls `Register` with a router and `Run` with a context. See `internal/app/evals.go`.

## Depends on

`chq`, `store`, `domain`, `ingest` (for `Give`), `odin/pkg`. `app` imports it.

## Rules

- A person reviews only with both `saga.scores.write` and `saga.content.read`. No key and no other application does (`reviewer`).
- An item of a queue is one person's for 15 minutes. Only that person closes it.
- A route that gives content is never repeated from the store of answers, and says `no-store`.
- A call of Saga carries the tag `saga`, and no judge scores a call with it.
- A route that makes something without a unique name ties the `Idempotency-Key` to it in the same write (`once.Made`), and a repeat after a request that broke off answers with that thing (`once.Found`). Items of a dataset are in the other store: their version and ids are fixed first, and a repeat writes the same ones. Items from traces have the id of their span; a repeat adds only what is missing up to the limit.
- Work may be done twice, for example when a lock is lost, and comes to the same: a score, a row and an item have the same place each time.
- The texts that a judge reads are data. Each stands in a frame with a mark that is new for each call and is not in the texts, and what the judge is to do stands in the system message alone. The parts are named `INPUT`, `OUTPUT` and, for a dataset item with an expected answer, `EXPECTED`. An instruction can use these names.
- The answer of a judge is one JSON object with `value` and `reason`, alone or in one fence of JSON. Other members are ignored. A text before or after the object makes it no score, since it can be the words of the one who is judged. An answer that is cut or empty is none either. `try` then says so and what can be done, and after a round or an experiment the judge shows the same as `problem`, for a day or until it is changed.
- A judge moves on only past spans that it handled. When the ceiling is reached it waits until the time that Huginn named.
- An experiment that is stopped keeps its good rows. `continue` calls only the others.
- Every call of an experiment or a judge says `odin-cache: no-store`: two tries of an item are two answers.
- `saga.experiments.run` and `saga.evals.content` are for keys of programs. The first makes, stops and continues experiments, makes datasets and adds items. The second reads items and rows, and gets no id of a trace.
- An item says whose it is as `person`, a hash with a secret of its dataset, so that it cannot be joined with another dataset. Of a person who is sent with an item only the hash is kept.
- An item says `outside` when its call carries the tag named in `saga.evals.outside_tag`. It says nothing while the setting is empty or the trace is not stored any more.
- The system text of an experiment is given only in the answer about that experiment, and only to a caller with `saga.content.read`. Everywhere else stands its SHA-256.
- An experiment that uses what release 0.6 does not know is stored so that such a copy cannot run it: it fails there with `part_missing` and makes no call (`storedTarget`).
- Items of one session, one trace, one given group or one first question have one group, a hash. A dataset is cut into parts by group (`domain.PartOf`), never by item. An item without a group is never run: it could be in any part.
- What experiments saw of a dataset is written into `saga_dataset.seen` by a trigger, so that it also holds for an older copy and after an experiment is removed.
- A comparison with a result takes only finished experiments: whoever looks while cases come in finds a better version among equal ones. Its unit is the group. Only scores of the experiments' own judges and checks count.
- A check (`checks` of an experiment) says by plain code whether the answer holds the expected text. Its scores have the source `check` and the kind of the check as their author. An item without an expected text gets none, so a comparison leaves its group out.
- `no_answer` is what a model came to. `continue` does not ask again; a comparison counts it as the worst score.
- The row of an item is written before its call, with the error `unfinished`. A copy that takes a run over leaves such an item alone; only `continue` calls it again. A store that takes no row is tried five times, then the experiment is `failed` with the reason `row_not_written`.
- While Huginn is not part of the installation, the routes of judges and experiments answer 404 and their work rests. What is stored stays, and goes on when Huginn is on.
- Content leaves in bulk only with `saga.export`, and each export of a dataset publishes `odin.saga.export.made` first. Items from traces need what reading a trace with its content needs.
- Nothing of a call, an answer or a key stands in a log or an error.

## Test

```sh
go test ./internal/evals
go test -count=1 -tags=integration -run 'TestConfig_|TestQueue_|TestPrompt_|TestDataset_|TestJudge_|TestExperiment_' ./internal/app
```

The second needs the development stack.

## Not finished

It was not run against a real Huginn.
