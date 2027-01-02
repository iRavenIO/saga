package store

import (
	"context"
	"errors"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

// MostViews is the most views one person has.
const MostViews = 100

// ErrTooManyViews says that the person has MostViews views already.
var ErrTooManyViews = errors.New("store: too many views")

// ErrNoView says that there is no such view for this caller.
var ErrNoView = errors.New("store: no such view")

// View is a row of saga_view: a saved filter with a name and its maker.
type View struct {
	ID, Name, Owner, Page, Filter string
	Shared                        bool
	CreatedAt                     int64
}

// Views reads and writes saga_view. Every read is for one person: their own views and the shared ones.
type Views struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

const viewColumns = "SELECT id, name, owner, shared, page, filter, created_at FROM saga_view" +
	" WHERE tenant_id = ? AND (owner = ? OR shared = 1)"

func (s *Views) read(ctx context.Context, level rq.Level, sql string, args ...any) ([]View, error) {
	rows, err := s.DB.Query(ctx, level, rq.Stmt{SQL: sql, Args: args})
	if err != nil {
		return nil, err
	}
	out := []View{}
	for rows.Next() {
		var v View
		var shared int64
		if err := rows.Scan(&v.ID, &v.Name, &v.Owner, &shared, &v.Page, &v.Filter, &v.CreatedAt); err != nil {
			return nil, err
		}
		v.Shared = shared != 0
		out = append(out, v)
	}
	return out, nil
}

// List gives the views this person may see, the newest first. afterAt and afterID are the place to go on from;
// afterID "" starts at the newest.
func (s *Views) List(ctx context.Context, person string, afterAt int64, afterID string, limit int) ([]View, error) {
	sql, args := viewColumns, []any{s.Tenant, person}
	if afterID != "" {
		sql += " AND (created_at, id) < (?, ?)"
		args = append(args, afterAt, afterID)
	}
	return s.read(ctx, rq.None, sql+" ORDER BY created_at DESC, id DESC LIMIT ?", append(args, limit)...)
}

// Get gives a view this person may see, or ErrNoView, also for one of another person that is not shared.
func (s *Views) Get(ctx context.Context, person, id string) (View, error) {
	list, err := s.read(ctx, rq.Weak, viewColumns+" AND id = ?", s.Tenant, person, id)
	if err != nil {
		return View{}, err
	}
	if len(list) == 0 {
		return View{}, ErrNoView
	}
	return list[0], nil
}

// Create writes a new view and gives it with its id.
func (s *Views) Create(ctx context.Context, v View) (View, error) {
	v.ID, v.CreatedAt = ids.New("viw"), s.Clock.Now().UnixMilli()
	// The count is part of the insert, so that two requests at once cannot both take the last place.
	err := makesRow(ctx, s.DB, "saga_view", v.ID, rq.Stmt{SQL: "INSERT INTO saga_view (id, name, owner, shared, page, filter, tenant_id," +
		" created_at, updated_at) SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?" +
		" WHERE (SELECT count(*) FROM saga_view WHERE tenant_id = ? AND owner = ?) < ? ON CONFLICT (id) DO NOTHING",
		Args: []any{v.ID, v.Name, v.Owner, v.Shared, v.Page, v.Filter, s.Tenant, v.CreatedAt, v.CreatedAt,
			s.Tenant, v.Owner, MostViews}})
	if err != nil {
		return View{}, err
	}
	// Read back: a statement that was sent twice says of the second time that it changed nothing.
	made, err := s.Get(ctx, v.Owner, v.ID)
	if errors.Is(err, ErrNoView) {
		err = ErrTooManyViews
	}
	return made, err
}

// Delete removes a view of this person. Another's view is not removed, whatever the caller knows of it.
func (s *Views) Delete(ctx context.Context, person, id string) error {
	if err := forget(ctx, s.DB, s.Clock, id); err != nil {
		return err
	}
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM saga_view WHERE tenant_id = ? AND owner = ? AND id = ?",
		Args: []any{s.Tenant, person, id}})
	return err
}
