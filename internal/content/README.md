# internal/content

Cuts and masks one side of a call before it is stored.

| File | What it does |
|---|---|
| `cut.go` | `Masks.Apply(text, limit, unfinished, streamed)`: masks, then cuts |
| `stream.go` | joins the pieces of a streamed answer for the masks and writes the result back |
| `copies.go` | nulls the second copies of a text (`logprobs`, `words`, `tokens`) and joins the segments of a transcription |
| `mask.go` | `Compile` makes detectors from masks |

## Use

```go
masks, err := content.Compile([]content.Mask{{Detector: "email"}})
out, cut, readable := masks.Apply("to ada.lovelace@example.test now", 100, false, false)
// out == "to [email] now", cut == false, readable == true
```

`TestMask_Order` checks this result.

## Depends on

`odin/pkg/detect`, which has the detectors. `ingest`, `query` and `store` import this package.

## Rules

- Masks run in order of position.
- In a stream of events, the pieces of one text are masked joined. A stream that cannot be read is not returned while a mask is on.
- While a mask is on, `logprobs`, `top_logprobs`, a `words` list of word objects and a `tokens` list of numbers become `null`. The `input` of a `tool_use` block is content and stays.
- The formats read are those of chat completions, messages and responses.
- The masks see the limit and 4 KB more (`Margin`). The cut comes after them. A cut first would leave half a card number, which no detector finds.
- Of a text that ended early, nothing from its last 4 KB is kept.
- No half placeholder and no half character is left.
- An error holds nothing of a mask's settings.

## Test

```sh
go test ./internal/content
```

## Not finished

A find longer than 4 KB that lies over the limit, possible with `regex` and `words`, can be missed.
