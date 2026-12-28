# internal/store

Every rqlite statement of Saga.

| File | What it does |
|---|---|
| `mask.go` | list, create, change, delete and compile the masks |
| `view.go` | list, read, create and delete saved views |
| `named.go` | what the lists of evaluations share: a name is there once, a list has a bound, a change needs the version |
| `score_config.go` | list, read, create, change and delete score configs; finds them for a score and holds one while it is written (`Hold`) |
| `review.go` | review queues and their items: fill, claim, close |
| `prompt.go` | prompts, their versions and labels |
| `dataset.go` | datasets and their versions; the items are in the trace store, and a write of them (`ItemWrite`) has the version and the ids that a repeat uses again |
| `judge.go` | judges, and how far each has come |
| `experiment.go` | experiments, their state and progress |
| `alert_rule.go` | the alert rules, what is still to be told of them, and the lease of the worker that judges them |
| `once.go` | writes a thing and the Idempotency-Key of its request in one transaction |
| `share.go` | the links to a trace: make, open by the hash of the token, end, list |

## Use

```go
masks := &store.Masks{DB: db, Tenant: tenant, Clock: clock.System{}}
m, err := masks.Create(ctx, store.Mask{Detector: "email", Config: "{}", Enabled: true})
```

The integration tests use it this way.

A person has at most 100 views (`MostViews`), counted by the statement that inserts one.

## Depends on

`content`, `odin/pkg/rq`. `query` and `app` import it.

## Rules

- Every statement names `tenant_id` and binds its values.
- A view is read only by its maker, or by anyone when it is shared, and removed only by its maker.
- Positions run from 1 without gaps. One transaction renumbers them.
- A change at an old version writes nothing.
- A judgement of an alert rule is written only by the holder of the lease (`fence`) while the lease lasts, and only while the rule has the version and the last judged window that were read. None of its times goes back. The caller brings the time, which is that of the trace store. What is to be told of it is written in the same transaction.
- An item of a review queue is claimed by one statement, so two reviewers never get the same one, and is closed only by who holds it.
- A version of a prompt is never written again. The statement that adds one gives it the next number.
- A share link opens only by one statement that names the tenant, the hash, that nobody ended it and that its time is not over. Nothing of it is kept in memory. `List` gives the hash to its caller, who must not show it.
- The table is read at every use. Only the compiled detectors are kept, while the rows stay the same.

## Test

```sh
go test ./internal/store
go test -count=1 -tags=integration -run 'Masks|Views|Rule|Share' ./internal/app
```

The first one tests only that a link opens under its own hash.

## Not finished

Exports have a table and no code.
