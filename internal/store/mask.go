// Package store holds every statement of Saga on rqlite.
package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/saga/internal/content"
)

// MostMasks is the most masks an installation has.
const MostMasks = 50

// tries is how often a write starts over when somebody else wrote meanwhile.
const tries = 3

var (
	// ErrNotFound says that there is no such mask.
	ErrNotFound = errors.New("store: no such mask")
	// ErrTooMany says that there are MostMasks masks already.
	ErrTooMany = errors.New("store: too many masks")
	// ErrPosition says that a position is outside the list.
	ErrPosition = errors.New("store: no such position")
)

// Mask is a row of saga_mask. Position counts from 1.
type Mask struct {
	ID       string
	Position int
	Detector string
	Config   string
	Enabled  bool
	Version  int64
}

// Masks reads and writes saga_mask. It is used by pointer.
type Masks struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock

	mu    sync.Mutex
	stamp string
	made  content.Masks
}

// List gives every mask in order of position.
func (s *Masks) List(ctx context.Context) ([]Mask, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{
		SQL:  "SELECT id, position, detector, config, enabled, version FROM saga_mask WHERE tenant_id = ? ORDER BY position",
		Args: []any{s.Tenant}})
	if err != nil {
		return nil, err
	}
	out := []Mask{}
	for rows.Next() {
		var m Mask
		var enabled int64
		var position int64
		if err := rows.Scan(&m.ID, &position, &m.Detector, &m.Config, &enabled, &m.Version); err != nil {
			return nil, err
		}
		m.Position, m.Enabled = int(position), enabled != 0
		out = append(out, m)
	}
	return out, nil
}

// Compiled reads the enabled masks and makes their detectors. It reads the table every time, so that a change
// holds from the next call on; only the detectors are kept while the rows stay the same. stamp changes with them.
func (s *Masks) Compiled(ctx context.Context) (masks content.Masks, stamp string, err error) {
	list, err := s.List(ctx)
	if err != nil {
		return nil, "", err
	}
	var b strings.Builder
	var on []content.Mask
	for _, m := range list {
		if !m.Enabled {
			continue
		}
		fmt.Fprintf(&b, "%s:%d:%d;", m.ID, m.Version, m.Position)
		on = append(on, content.Mask{Detector: m.Detector, Config: []byte(m.Config)})
	}
	stamp = b.String()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.made != nil && s.stamp == stamp {
		return s.made, stamp, nil
	}
	if masks, err = content.Compile(on); err != nil {
		return nil, "", err
	}
	s.made, s.stamp = masks, stamp
	return masks, stamp, nil
}

// Create adds a mask at its position, or at the end when the position is 0.
func (s *Masks) Create(ctx context.Context, m Mask) (Mask, error) {
	m.ID, m.Version = ids.New("msk"), 1
	err := s.write(ctx, func(list []Mask) ([]Mask, []rq.Stmt, error) {
		if len(list) >= MostMasks {
			return nil, nil, ErrTooMany
		}
		at := m.Position
		if at == 0 {
			at = len(list) + 1
		}
		if at < 1 || at > len(list)+1 {
			return nil, nil, ErrPosition
		}
		m.Position = at
		now := s.Clock.Now().UnixMilli()
		insert := rq.Stmt{SQL: "INSERT INTO saga_mask (id, position, detector, config, enabled, tenant_id, created_at, updated_at, version)" +
			" VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)", Args: []any{m.ID, at, m.Detector, m.Config, m.Enabled, s.Tenant, now, now}}
		return slices.Insert(list, at-1, m), []rq.Stmt{insert}, nil
	})
	return m, err
}

// Change alters one mask that is at the given version. edit may set a new position.
func (s *Masks) Change(ctx context.Context, id string, version int64, edit func(*Mask) error) (Mask, error) {
	var out Mask
	err := s.write(ctx, func(list []Mask) ([]Mask, []rq.Stmt, error) {
		i := slices.IndexFunc(list, func(m Mask) bool { return m.ID == id })
		if i < 0 {
			return nil, nil, ErrNotFound
		}
		m := list[i]
		if m.Version != version {
			return nil, nil, errs.New("version_conflict", map[string]any{"version": m.Version})
		}
		m.Position = i + 1
		if err := edit(&m); err != nil {
			return nil, nil, err
		}
		if m.Position < 1 || m.Position > len(list) {
			return nil, nil, ErrPosition
		}
		// A row whose version moved meanwhile gets NULL there, which the table refuses, and nothing is written.
		update := rq.Stmt{SQL: "UPDATE saga_mask SET detector = ?, config = ?, enabled = ?, position = ?, updated_at = ?," +
			" version = CASE WHEN version = ? THEN version + 1 END WHERE tenant_id = ? AND id = ?",
			Args: []any{m.Detector, m.Config, m.Enabled, m.Position, s.Clock.Now().UnixMilli(), version, s.Tenant, id}}
		m.Version = version + 1
		out = m
		return slices.Insert(slices.Delete(list, i, i+1), m.Position-1, m), []rq.Stmt{update}, nil
	})
	return out, err
}

// Delete removes one mask.
func (s *Masks) Delete(ctx context.Context, id string) error {
	return s.write(ctx, func(list []Mask) ([]Mask, []rq.Stmt, error) {
		i := slices.IndexFunc(list, func(m Mask) bool { return m.ID == id })
		if i < 0 {
			return nil, nil, ErrNotFound
		}
		drop := rq.Stmt{SQL: "DELETE FROM saga_mask WHERE tenant_id = ? AND id = ?", Args: []any{s.Tenant, id}}
		return slices.Delete(list, i, i+1), []rq.Stmt{drop}, nil
	})
}

// write makes one change and numbers the list from 1 again, in one transaction. A mask that op writes itself
// is the one with its own statement; every other one only gets its position.
func (s *Masks) write(ctx context.Context, op func([]Mask) ([]Mask, []rq.Stmt, error)) error {
	for range tries {
		list, err := s.List(ctx)
		if err != nil {
			return err
		}
		before := slices.Clone(list)
		after, own, err := op(list)
		if err != nil {
			return err
		}
		// Positions are unique, so all are first moved out of the way.
		var stmts []rq.Stmt
		for _, m := range before {
			stmts = append(stmts, rq.Stmt{SQL: "UPDATE saga_mask SET position = -position - 1 WHERE tenant_id = ? AND id = ?",
				Args: []any{s.Tenant, m.ID}})
		}
		stmts = append(stmts, own...)
		for i, m := range after {
			stmts = append(stmts, rq.Stmt{SQL: "UPDATE saga_mask SET position = ? WHERE tenant_id = ? AND id = ?",
				Args: []any{i + 1, s.Tenant, m.ID}})
		}
		// The time bounds a request that has none of its own.
		c, cancel := context.WithTimeout(ctx, 30*time.Second)
		_, err = s.DB.Exec(c, stmts...)
		cancel()
		if !rq.IsConstraint(err) {
			return err
		}
	}
	return errs.New("version_conflict")
}
