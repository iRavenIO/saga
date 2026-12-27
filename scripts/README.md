# scripts

Checks that are run at a release.

| File | What it does |
|---|---|
| `check-release.sh` | Refuses a tag whose number does not say what the release does to stored forms |
| `check_release_test.go` | Tests the script on repositories it makes |

## Use

```sh
scripts/check-release.sh 0.2.1
```

If the tag does not exist yet, the present commit is checked. The status is 0 when it passes, 1 when it refuses and 2 for a tag that does not have the form `1.2.3`. A leading `v` is refused. Odin's services hold the same script.

## Depends on

`bash`, `git`, the folder `migrations/` and the file `forms.txt`.

## Rules

- A migration that was in a release never changes and is never removed. A new one is added.
- A patch release adds no migration and changes no line of `forms.txt`. Such a change needs a higher minor number.
- `migrations/released.txt` holds the checksum of every released migration. Before a tag, `scripts/check-release.sh --record` adds the new ones; it refuses when an old one has changed. Commit the file.

## Test

```sh
go test ./scripts
```
