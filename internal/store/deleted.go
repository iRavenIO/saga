package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/once"
	"github.com/iRavenIO/odin/pkg/rq"
)

// ErrNotAUser says that a text is no user's id. Nothing is removed for it.
var ErrNotAUser = errors.New("store: not a user's id")

// IsUser tells whether a text is the id of a user. Every removal asks before it touches anything.
func IsUser(id string) bool { return ids.Valid(id, "usr") }

// DeletedUser is a row of saga_deleted_user.
type DeletedUser struct {
	ID                 string
	DeletedAt, Cleaned time.Time
	Tries              int
	Reached            int
	// Sent are the marks of the mutations of the round under way, and WrittenTo the time up to which it empties.
	Sent          []string
	WrittenTo     int64
	Items, Hashes []string
}

// Deletions reads and writes the users who wait to be removed.
type Deletions struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

func (s *Deletions) exec(ctx context.Context, sql string, args ...any) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: sql, Args: args})
	return err
}

// Add notes a user. One who waits already stays as they are.
func (s *Deletions) Add(ctx context.Context, user string) error {
	if !IsUser(user) {
		return ErrNotAUser
	}
	now := s.Clock.Now().UnixMilli()
	return s.exec(ctx, "INSERT INTO saga_deleted_user (user_id, deleted_at, tenant_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?)"+
		" ON CONFLICT (tenant_id, user_id) DO NOTHING", user, now, s.Tenant, now, now)
}

// Due gives those whose next try has come.
func (s *Deletions) Due(ctx context.Context, limit int) ([]DeletedUser, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT user_id, deleted_at, cleaned_at, tries, reached, sent, written_to, items, hashes FROM saga_deleted_user" +
		" WHERE tenant_id = ? AND next_at <= ? ORDER BY next_at, user_id LIMIT ?", Args: []any{s.Tenant, s.Clock.Now().UnixMilli(), limit}})
	if err != nil {
		return nil, err
	}
	var out []DeletedUser
	for rows.Next() {
		var u DeletedUser
		var deleted, cleaned, tries, reached, to int64
		var sent, items, hashes string
		if err := rows.Scan(&u.ID, &deleted, &cleaned, &tries, &reached, &sent, &to, &items, &hashes); err != nil {
			return nil, err
		}
		if err := errors.Join(json.Unmarshal([]byte(sent), &u.Sent), json.Unmarshal([]byte(items), &u.Items),
			json.Unmarshal([]byte(hashes), &u.Hashes)); err != nil {
			return nil, errors.New("store: a deleted user cannot be read")
		}
		u.DeletedAt, u.Cleaned, u.Tries = at(deleted), at(cleaned), int(tries)
		u.Reached, u.WrittenTo = int(reached), to
		out = append(out, u)
	}
	return out, nil
}

// Keep writes down what a try must not forget.
func (s *Deletions) Keep(ctx context.Context, u DeletedUser) error {
	return s.exec(ctx, "UPDATE saga_deleted_user SET sent = ?, written_to = ?, items = ?, hashes = ?, updated_at = ? WHERE tenant_id = ? AND user_id = ?",
		words(u.Sent), u.WrittenTo, words(u.Items), words(u.Hashes), s.Clock.Now().UnixMilli(), s.Tenant, u.ID)
}

// Progress notes that a try got further than any before, so that the next failure does not wait as long as after many.
func (s *Deletions) Progress(ctx context.Context, user string, reached int) error {
	return s.exec(ctx, "UPDATE saga_deleted_user SET tries = 0, reached = ?, updated_at = ? WHERE tenant_id = ? AND user_id = ?",
		reached, s.Clock.Now().UnixMilli(), s.Tenant, user)
}

// AddTraces writes down traces of the user, and which of them are the user's own.
func (s *Deletions) AddTraces(ctx context.Context, user string, traces, owned []string) error {
	now := s.Clock.Now().UnixMilli()
	return s.exec(ctx, "INSERT INTO saga_deleted_trace (user_id, trace, owned, tenant_id, created_at, updated_at)"+
		" SELECT ?, value, value IN (SELECT value FROM json_each(?)), ?, ?, ? FROM json_each(?) WHERE true"+
		" ON CONFLICT (tenant_id, user_id, trace) DO UPDATE SET owned = max(owned, excluded.owned), updated_at = excluded.updated_at",
		user, words(owned), s.Tenant, now, now, words(traces))
}

// TracesKept gives the traces that were written down for the user, and those of them that were the user's own.
func (s *Deletions) TracesKept(ctx context.Context, user string) (all, owned []string, err error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT trace, owned FROM saga_deleted_trace WHERE tenant_id = ? AND user_id = ?" +
		" ORDER BY trace", Args: []any{s.Tenant, user}})
	if err != nil {
		return nil, nil, err
	}
	for rows.Next() {
		var trace string
		var own int64
		if err := rows.Scan(&trace, &own); err != nil {
			return nil, nil, err
		}
		all = append(all, trace)
		if own != 0 {
			owned = append(owned, trace)
		}
	}
	return all, owned, nil
}

// Later notes that a try failed, and when the next is.
func (s *Deletions) Later(ctx context.Context, user string, next time.Time) error {
	return s.exec(ctx, "UPDATE saga_deleted_user SET tries = tries + 1, next_at = ?, updated_at = ? WHERE tenant_id = ? AND user_id = ?",
		next.UnixMilli(), s.Clock.Now().UnixMilli(), s.Tenant, user)
}

// Again notes that all is removed, and that it is looked at once more at next.
func (s *Deletions) Again(ctx context.Context, user string, next time.Time) error {
	now := s.Clock.Now().UnixMilli()
	return s.exec(ctx, "UPDATE saga_deleted_user SET cleaned_at = ?, tries = 0, reached = 0, next_at = ?, updated_at = ? WHERE tenant_id = ? AND user_id = ?",
		now, next.UnixMilli(), now, s.Tenant, user)
}

// Done forgets the user.
func (s *Deletions) Done(ctx context.Context, user string) error {
	of := func(table string) rq.Stmt {
		return rq.Stmt{SQL: "DELETE FROM " + table + " WHERE tenant_id = ? AND user_id = ?", Args: []any{s.Tenant, user}}
	}
	_, err := s.DB.Exec(ctx, of("saga_deleted_trace"), of("saga_deleted_user"))
	return err
}

// Waiting is how many are late, and since when the oldest of them waits: those who were never removed, and those
// whose second look, which is due again after deleted_at, has not happened.
func (s *Deletions) Waiting(ctx context.Context, again time.Duration) (int, time.Time, error) {
	var n, since int64
	err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT count(*), coalesce(min(CASE cleaned_at WHEN 0 THEN deleted_at ELSE deleted_at + ? END), 0)" +
		" FROM saga_deleted_user WHERE tenant_id = ? AND (cleaned_at = 0 OR deleted_at + ? < ?)",
		Args: []any{again.Milliseconds(), s.Tenant, again.Milliseconds(), s.Clock.Now().UnixMilli()}}, &n, &since)
	return int(n), at(since), err
}

// gone stands in a filter for a user who was deleted. No span has it, so the filter passes nothing more than before.
const gone = "deleted"

// RemovePerson takes a user out of every table of rqlite that names one, in one
// transaction after the kept answers. It is safe to repeat. It gives the share links of the user that it ended.
func (s *Deletions) RemovePerson(ctx context.Context, user string) ([]Share, error) {
	if !IsUser(user) {
		return nil, ErrNotAUser
	}
	// The kept answers of the user's requests can name them. They go first: when that fails, no share has ended yet, and
	// the next try still finds those whose end is to be told.
	keys, err := once.Open(s.DB, KeyPrefix, s.Clock)
	if err != nil {
		return nil, err
	}
	if err := keys.Forget(ctx, user); err != nil {
		return nil, err
	}
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, trace FROM saga_share WHERE tenant_id = ? AND maker_id = ? AND ended_at = 0",
		Args: []any{s.Tenant, user}})
	if err != nil {
		return nil, err
	}
	var ended []Share
	for rows.Next() {
		var v Share
		if err := rows.Scan(&v.ID, &v.Trace); err != nil {
			return nil, err
		}
		ended = append(ended, v)
	}
	now := s.Clock.Now().UnixMilli()
	one := func(sql string, args ...any) rq.Stmt { return rq.Stmt{SQL: sql, Args: append(args, s.Tenant, user)} }
	stmts := []rq.Stmt{
		one("UPDATE saga_share SET ender_kind = CASE ended_at WHEN 0 THEN 'system' ELSE ender_kind END,"+
			" ended_at = CASE ended_at WHEN 0 THEN ? ELSE ended_at END, maker_id = '', updated_at = ?"+
			" WHERE tenant_id = ? AND maker_id = ?", now, now),
		one("UPDATE saga_share SET ender_id = '', updated_at = ? WHERE tenant_id = ? AND ender_id = ?", now),
		one("DELETE FROM saga_view WHERE shared = 0 AND tenant_id = ? AND owner = ?"),
		one("UPDATE saga_view SET owner = '', updated_at = ? WHERE tenant_id = ? AND owner = ?", now),
		one("UPDATE saga_review_item SET assignee = NULL, claimed_at = NULL, updated_at = ? WHERE tenant_id = ? AND assignee = ?", now),
		one("UPDATE saga_review_item SET done_by = NULL, updated_at = ? WHERE tenant_id = ? AND done_by = ?", now),
		one("UPDATE saga_experiment SET made_by = '', updated_at = ? WHERE tenant_id = ? AND made_by = ?", now),
		one("UPDATE saga_prompt_version SET made_by = '', updated_at = ? WHERE tenant_id = ? AND made_by = ?", now),
		one("UPDATE saga_export SET made_by = '', updated_at = ? WHERE tenant_id = ? AND made_by = ?", now),
		one("UPDATE saga_alert_news SET actor_id = '', updated_at = ? WHERE tenant_id = ? AND actor_id = ?", now),
	}
	// Filters and other JSON that can name a user.
	for _, c := range [][2]string{{"saga_view", "filter"}, {"saga_alert_rule", "filter"}, {"saga_review_queue", "filter"},
		{"saga_judge", "filter"}, {"saga_export", "filter"}, {"saga_experiment", "target"}, {"saga_experiment", "settings"},
		{"saga_alert_news", "data"}} {
		stmts = append(stmts, rq.Stmt{SQL: "UPDATE " + c[0] + " SET " + c[1] + " = replace(" + c[1] + ", ?, ?), updated_at = ?" +
			" WHERE tenant_id = ? AND instr(" + c[1] + ", ?) > 0", Args: []any{user, gone, now, s.Tenant, user}})
	}
	if _, err := s.DB.Exec(ctx, stmts...); err != nil {
		return nil, err
	}
	return ended, nil
}

// Datasets gives the ids of the datasets, whose counts a removal writes again.
func (s *Deletions) Datasets(ctx context.Context) ([]string, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id FROM saga_dataset WHERE tenant_id = ?", Args: []any{s.Tenant}})
	if err != nil {
		return nil, err
	}
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, nil
}

// SetItems writes how many items a dataset has now.
func (s *Deletions) SetItems(ctx context.Context, dataset string, items uint64) error {
	return s.exec(ctx, "UPDATE saga_dataset SET items = ? WHERE tenant_id = ? AND id = ?", int64(items), s.Tenant, dataset)
}
