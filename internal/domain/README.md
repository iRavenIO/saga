# internal/domain

The record of a span and the rules about it. No store, no HTTP.

| File | What it does |
|---|---|
| `span.go` | the types `Span` and `Facts`, `Decode`, `Validate` and the bounds of a record |
| `filter.go` | `Filter`, `ParseFilter` (from a query string) and `Check`; a refusal names a field from a fixed list; `Match` applies it to one span |
| `alert.go` | an alert rule: what it may say (`Check`), and when its alert opens and ends (`Judge`) |
| `level.go` | `Level`: what may be kept of a span (`content`, `facts`, `off`); `LevelNames` reads `saga.capture.names` |
| `score.go` | `ScoreRule`: whether a value fits a score config, and how it is stored |
| `prompt.go` | the forms of a prompt, its variables (`PromptBody`), and filling them (`FillPrompt`) |
| `share.go` | the token of a share link and its hash; `HideIDs` puts `[id]` in the place of each id of a person, a key and the like in a text |
| `codes.go` | the error codes that more than one package answers |
| `media.go` | `LooksLike` compares the first bytes of a file with its type; `Reference` reads `odin-media://<sha256>/<type>`; `CutNotes` limits what the column `cut` can hold |

## Use

```go
domain.Level("content", map[string]string{"chat": "facts"}, "chat", "") // "facts"
domain.Level("facts", nil, "chat", "content")                          // "facts": a header never raises
```

Both lines are checked by `TestLevel_Table`.

`Filter.Match` answers as a list does for a trace of that one span (`TestMatch_AgreesWithWhere` in `app`). It cannot answer a score, a word of the content or the sums of a trace.

## Depends on

The standard library, `odin/pkg/detect` and `odin/pkg/errs`. `ingest`, `chq`, `query` and `app` import it.

## Rules

- A tag or a meta value with an email address in it is dropped, at every level.
- In doubt there is no content: an unknown or empty level never gives more than `facts`.
- `Facts` holds no content. It is the only part published live.
- A refusal names a field and a rule, never a value.

## Test

```sh
go test ./internal/domain
```

## Not finished

Fields such as `name`, `tags`, `meta` and `session` are stored as sent, except a tag or meta pair with an email address: masks do not run over them.
