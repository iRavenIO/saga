package store

import (
	"context"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/once"
	"github.com/iRavenIO/odin/pkg/rq"
)

// KeyPrefix begins the name of the table of Idempotency-Keys.
const KeyPrefix = "saga_"

// makes runs the statements that make a thing, and ties the Idempotency-Key of the request to its id in the same
// transaction. rq can send them twice, so they must be safe to repeat.
func makes(ctx context.Context, db *rq.DB, id string, stmts ...rq.Stmt) error {
	return makesRow(ctx, db, "", id, stmts...)
}

// makesRow is makes for a thing that may find no place or no free name: then the key says that nothing was made. table is a name
// of this package.
func makesRow(ctx context.Context, db *rq.DB, table, id string, stmts ...rq.Stmt) error {
	if made := once.Made(ctx, id); len(made) > 0 {
		stmts = append(stmts, made...)
		if table != "" {
			stmts = append(stmts, rq.Stmt{SQL: "UPDATE " + KeyPrefix + "request_key SET made = '' WHERE made = ? AND NOT EXISTS (SELECT 1 FROM " + table +
				" WHERE id = ?)", Args: []any{id, id}})
		}
	}
	_, err := db.Exec(ctx, stmts...)
	if once.TakenOver(err) {
		return httpx.InProgress()
	}
	return err
}

// forget takes the kept answers that tell of a thing, before the thing goes: when that fails nothing is gone yet, and the deletion
// can be asked for again. The keys stay, so that a repeat makes nothing.
func forget(ctx context.Context, db *rq.DB, c clock.Clock, id string) error {
	keys, err := once.Open(db, KeyPrefix, c)
	if err != nil {
		return err
	}
	return keys.ForgetMade(ctx, id)
}
