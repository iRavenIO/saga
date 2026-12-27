package store

import (
	"context"
	"time"

	"github.com/iRavenIO/odin/pkg/rq"
)

// Gone reads and writes saga_file_gone.
type Gone struct {
	DB     *rq.DB
	Tenant string
}

const goneInto = "INSERT INTO saga_file_gone (sha, marked_at, tenant_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)" +
	" ON CONFLICT (tenant_id, sha) DO "

func (s *Gone) write(ctx context.Context, then string, shas []string, at time.Time) error {
	stmts := make([]rq.Stmt, len(shas))
	for i, sha := range shas {
		ms := at.UnixMilli()
		stmts[i] = rq.Stmt{SQL: goneInto + then, Args: []any{sha, ms, s.Tenant, ms, ms}}
	}
	if len(stmts) == 0 {
		return nil
	}
	_, err := s.DB.Exec(ctx, stmts...)
	return err
}

// Mark notes that from at nothing names these files. A mark that is there starts anew.
func (s *Gone) Mark(ctx context.Context, shas []string, at time.Time) error {
	return s.write(ctx, "UPDATE SET marked_at = excluded.marked_at, updated_at = excluded.updated_at", shas, at)
}

// Add is Mark, and a mark that is there stays as it is.
func (s *Gone) Add(ctx context.Context, shas []string, at time.Time) error {
	return s.write(ctx, "NOTHING", shas, at)
}

// Since gives the time of the mark of each of these files that has one.
func (s *Gone) Since(ctx context.Context, shas []string) (map[string]time.Time, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT sha, marked_at FROM saga_file_gone WHERE tenant_id = ?" +
		" AND sha IN (SELECT value FROM json_each(?))", Args: []any{s.Tenant, words(shas)}})
	if err != nil {
		return nil, err
	}
	out := map[string]time.Time{}
	for rows.Next() {
		var sha string
		var marked int64
		if err := rows.Scan(&sha, &marked); err != nil {
			return nil, err
		}
		out[sha] = at(marked)
	}
	return out, nil
}

// Old gives, in order and after one, the files that were marked at before or earlier.
func (s *Gone) Old(ctx context.Context, before time.Time, after string, limit int) ([]string, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT sha FROM saga_file_gone WHERE tenant_id = ? AND marked_at <= ? AND sha > ?" +
		" ORDER BY sha LIMIT ?", Args: []any{s.Tenant, before.UnixMilli(), after, limit}})
	if err != nil {
		return nil, err
	}
	var out []string
	for rows.Next() {
		var sha string
		if err := rows.Scan(&sha); err != nil {
			return nil, err
		}
		out = append(out, sha)
	}
	return out, nil
}

// Forget takes the marks away.
func (s *Gone) Forget(ctx context.Context, shas []string) error {
	if len(shas) == 0 {
		return nil
	}
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM saga_file_gone WHERE tenant_id = ? AND sha IN (SELECT value FROM json_each(?))",
		Args: []any{s.Tenant, words(shas)}})
	return err
}
