package store

import (
	"context"

	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/once"
	"github.com/iRavenIO/odin/pkg/rq"
)

// KeyPrefix begins the name of the table of Idempotency-Keys.
const KeyPrefix = "saga_"

// makes runs the statements that make a thing, and ties the Idempotency-Key of the request to its id in the same
// transaction. rq can send them twice, so they must be safe to repeat.
func makes(ctx context.Context, db *rq.DB, id string, stmts ...rq.Stmt) error {
	_, err := db.Exec(ctx, append(stmts, once.Made(ctx, id)...)...)
	if once.TakenOver(err) {
		return httpx.InProgress()
	}
	return err
}
