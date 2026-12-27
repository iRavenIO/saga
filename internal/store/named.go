package store

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/rq"
)

var (
	// ErrNone says that there is no such thing.
	ErrNone = errors.New("store: no such row")
	// ErrFull says that the installation has the most of them already.
	ErrFull = errors.New("store: too many rows")
	// ErrTaken says that another one has the name.
	ErrTaken = errors.New("store: the name is taken")
)

// InUse says what still names a thing that was to be removed or changed.
type InUse struct{ By, ID string }

func (e *InUse) Error() string { return "store: in use by a " + e.By }

// conflict is the answer to a change of something that is at another version.
func conflict(version int64) error {
	return errs.New("version_conflict", map[string]any{"version": version})
}

// asText is a value as its JSON text. Only plain records and lists come here, which always have one.
func asText(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// exists asks the leader whether a statement finds a row, and gives the first text of it.
func exists(ctx context.Context, db *rq.DB, sql string, args ...any) (string, bool, error) {
	rows, err := db.Query(ctx, rq.Weak, rq.Stmt{SQL: sql, Args: args})
	if err != nil || !rows.Next() {
		return "", false, err
	}
	var id string
	return id, true, rows.Scan(&id)
}

// notMade says why an insert that asks for a free name and a free place made nothing. table is a name of this package.
func notMade(ctx context.Context, db *rq.DB, tenant, table, name string) error {
	_, taken, err := exists(ctx, db, "SELECT id FROM "+table+" WHERE tenant_id = ? AND name = ?", tenant, name)
	switch {
	case err != nil:
		return err
	case taken:
		return ErrTaken
	}
	return ErrFull
}

// changed tells what an update WHERE version = ? came to. A statement that was sent twice says of the second time that it
// changed nothing, so the row is read again: when it is what was wanted, this request wrote it.
func changed[T any](res []rq.Result, err error, want T, again func() (T, int64, error)) (T, error) {
	var none T
	if rq.IsConstraint(err) {
		return none, ErrTaken
	}
	if err != nil {
		return none, err
	}
	now, version, err := again()
	if err != nil {
		return none, err
	}
	if res[len(res)-1].RowsAffected != 1 && !reflect.DeepEqual(now, want) {
		return none, conflict(version)
	}
	return now, nil
}
