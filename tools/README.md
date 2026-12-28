# tools

Programs that make files of this repository. They are not part of the product.

| Program | What it makes |
|---|---|
| `enough` | `internal/evals/enough.json`: how often a comparison ends as better, by the number of cases and tries |

## enough

```sh
go run ./tools/enough > internal/evals/enough.json
```

It plays 20,000 comparisons for each number of the table, with a fixed seed. Cases differ in difficulty: the log odds of a good answer have a standard deviation of 1. A test makes the table again and wants the same file.
