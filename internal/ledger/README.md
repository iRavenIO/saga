# internal/ledger

Tells Vör of what Saga did. The acts are in the [README of the repository](../../README.md#what-goes-into-the-ledger). `ledgertest` has a ledger for tests, and the record that an event becomes.

Used by `internal/evals` (`judges.go`, `prompts.go`). `TestLedger_JudgesAndPrompts` of `internal/app` tests it with the stack.
