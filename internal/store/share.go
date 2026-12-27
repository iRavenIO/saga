package store

import (
	"context"
	"crypto/subtle"
	"errors"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
)

const (
	// MostShares is the most links that work which one caller has.
	MostShares = 100
	// shareRecord is how long the row of a link stays after its time, as a record of who shared what.
	shareRecord = 30 * 24 * time.Hour
)

var (
	// ErrTooManyShares says that the caller has MostShares links that work already.
	ErrTooManyShares = errors.New("store: too many share links")
	// ErrNoShare says that no link works under this hash. It does not say whether there ever was one.
	ErrNoShare = errors.New("store: no such share link")
)

// Share is a row of saga_share: a link that shows one trace to anybody who has it.
type Share struct {
	ID, Trace string
	// Hash is the SHA-256 of the token. The token itself is kept nowhere.
	Hash string
	// Content says whether the link shows what was said: its maker could read it.
	Content bool
	// SeenTo is the newest time of writing of the spans when the link was made. What was written later is not shown.
	SeenTo                        time.Time
	Maker, Ender                  queue.Actor
	CreatedAt, ExpiresAt, EndedAt time.Time
}

// Shares reads and writes saga_share. Nothing of it is kept in memory, so a link that is ended is dead on every copy
// with its next request.
type Shares struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

func (s *Shares) read(ctx context.Context, level rq.Level, where string, args ...any) ([]Share, error) {
	rows, err := s.DB.Query(ctx, level, rq.Stmt{SQL: "SELECT id, trace, token_hash, content, seen_to, maker_kind, maker_id, ender_kind," +
		" ender_id, created_at, expires_at, ended_at FROM saga_share WHERE tenant_id = ?" + where, Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	out := []Share{}
	for rows.Next() {
		var v Share
		var content, seen, created, expires, ended int64
		if err := rows.Scan(&v.ID, &v.Trace, &v.Hash, &content, &seen, &v.Maker.Kind, &v.Maker.ID, &v.Ender.Kind, &v.Ender.ID,
			&created, &expires, &ended); err != nil {
			return nil, err
		}
		v.Content, v.SeenTo, v.CreatedAt, v.ExpiresAt, v.EndedAt = content != 0, at(seen), at(created), at(expires), at(ended)
		out = append(out, v)
	}
	return out, nil
}

// Create writes a new link that works for life, and gives it with its id. The records of links that ended long ago go.
func (s *Shares) Create(ctx context.Context, v Share, life time.Duration) (Share, error) {
	now := at(s.Clock.Now().UnixMilli())
	v.ID = ids.New("shr")
	// The count is part of the insert, so that two requests at once cannot both take the last place.
	_, err := s.DB.Exec(ctx,
		rq.Stmt{SQL: "DELETE FROM saga_share WHERE tenant_id = ? AND expires_at < ?", Args: []any{s.Tenant, moment(now.Add(-shareRecord))}},
		rq.Stmt{SQL: "INSERT INTO saga_share (id, trace, token_hash, content, seen_to, maker_kind, maker_id, expires_at, tenant_id," +
			" created_at, updated_at) SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE (SELECT count(*) FROM saga_share WHERE tenant_id = ?" +
			" AND maker_id = ? AND ended_at = 0 AND expires_at > ?) < ? ON CONFLICT (id) DO NOTHING",
			Args: []any{v.ID, v.Trace, v.Hash, v.Content, moment(v.SeenTo), v.Maker.Kind, v.Maker.ID, moment(now.Add(life)), s.Tenant,
				moment(now), moment(now), s.Tenant, v.Maker.ID, moment(now), MostShares}})
	if err != nil {
		return Share{}, err
	}
	// Read back: a statement that was sent twice says of the second time that it changed nothing.
	made, err := s.read(ctx, rq.Weak, " AND id = ?", v.ID)
	if err != nil {
		return Share{}, err
	}
	if len(made) == 0 {
		return Share{}, ErrTooManyShares
	}
	return made[0], nil
}

// Remove takes away a link that was given to nobody.
func (s *Shares) Remove(ctx context.Context, id string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM saga_share WHERE tenant_id = ? AND id = ?", Args: []any{s.Tenant, id}})
	return err
}

// Open gives the link that works under a hash, or ErrNoShare. A link that is unknown, was ended or is over is the same
// one statement and the same answer.
func (s *Shares) Open(ctx context.Context, hash string) (Share, error) {
	found, err := s.read(ctx, rq.Weak, " AND token_hash = ? AND ended_at = 0 AND expires_at > ?", hash, s.Clock.Now().UnixMilli())
	if err != nil {
		return Share{}, err
	}
	// The store has compared already, by rules of its own for texts. This decides.
	if len(found) != 1 || subtle.ConstantTimeCompare([]byte(found[0].Hash), []byte(hash)) != 1 {
		return Share{}, ErrNoShare
	}
	return found[0], nil
}

// End ends every link to a trace that nobody ended, and gives those that it ended. One that is about to be over is ended
// too: the clock of this copy does not say which still work.
func (s *Shares) End(ctx context.Context, trace string, by queue.Actor) ([]Share, error) {
	now, with := s.Clock.Now().UnixMilli(), ids.New("rqs")
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_share SET ended_at = ?, ender_kind = ?, ender_id = ?, ended_with = ?, updated_at = ?" +
		" WHERE tenant_id = ? AND trace = ? AND ended_at = 0",
		Args: []any{now, by.Kind, by.ID, with, now, s.Tenant, trace}})
	if err != nil {
		return nil, err
	}
	// Read back, as in Create.
	return s.read(ctx, rq.Weak, " AND trace = ? AND ended_with = ? ORDER BY id", trace, with)
}

// List gives the links, the newest first, those that ended included: of one trace, or of all with "". afterAt and afterID
// are the place to go on from; afterID "" starts at the newest.
func (s *Shares) List(ctx context.Context, trace string, afterAt int64, afterID string, limit int) ([]Share, error) {
	where, args := "", []any{}
	if trace != "" {
		where, args = " AND trace = ?", append(args, trace)
	}
	if afterID != "" {
		where, args = where+" AND (created_at, id) < (?, ?)", append(args, afterAt, afterID)
	}
	return s.read(ctx, rq.None, where+" ORDER BY created_at DESC, id DESC LIMIT ?", append(args, limit)...)
}
