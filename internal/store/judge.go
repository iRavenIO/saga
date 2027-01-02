package store

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/saga/internal/domain"
)

// MostJudges is the most judges an installation has.
const MostJudges = 50

// Judge is a row of saga_judge without its place, which At gives.
type Judge struct {
	ID, Name, ModelName, Instruction, Config string
	Filter                                   domain.Filter
	Sample                                   int
	Enabled                                  bool
	PausedUntil                              *int64
	Version                                  int64
}

// JudgePlace is up to which span a judge has looked.
type JudgePlace struct {
	At          time.Time
	Trace, Span string
}

// Judges reads and writes saga_judge.
type Judges struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

func (s *Judges) read(ctx context.Context, where string, args ...any) ([]Judge, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, name, model_name, instruction, config, filter, sample_percent, enabled, paused_until, version" +
		" FROM saga_judge WHERE tenant_id = ?" + where + " ORDER BY name", Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	out := []Judge{}
	for rows.Next() {
		var j Judge
		var filter string
		var sample, enabled int64
		if err := rows.Scan(&j.ID, &j.Name, &j.ModelName, &j.Instruction, &j.Config, &filter, &sample, &enabled, &j.PausedUntil, &j.Version); err != nil {
			return nil, err
		}
		if json.Unmarshal([]byte(filter), &j.Filter) != nil {
			return nil, errors.New("store: the filter of a judge cannot be read")
		}
		j.Sample, j.Enabled = int(sample), enabled != 0
		out = append(out, j)
	}
	return out, nil
}

// List gives every judge by its name.
func (s *Judges) List(ctx context.Context) ([]Judge, error) { return s.read(ctx, "") }

// Get gives one judge, or ErrNone.
func (s *Judges) Get(ctx context.Context, id string) (Judge, error) {
	list, err := s.read(ctx, " AND id = ?", id)
	if err != nil {
		return Judge{}, err
	}
	if len(list) == 0 {
		return Judge{}, ErrNone
	}
	return list[0], nil
}

func (s *Judges) config(ctx context.Context, id string) error {
	_, there, err := exists(ctx, s.DB, "SELECT id FROM saga_score_config WHERE tenant_id = ? AND id = ?", s.Tenant, id)
	if err == nil && !there {
		return ErrNoConfig
	}
	return err
}

// Create writes a new judge. It looks at what is written from now on.
func (s *Judges) Create(ctx context.Context, j Judge) (Judge, error) {
	j.ID = cmp.Or(j.ID, ids.New("jdg")) // a caller that has to name it before chooses it
	now := s.Clock.Now().UnixMilli()
	if err := makesRow(ctx, s.DB, "saga_judge", j.ID, rq.Stmt{SQL: "INSERT INTO saga_judge (id, name, model_name, instruction, config, filter, sample_percent, enabled, position, tenant_id, created_at, updated_at)" +
		" SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE " + configsThere + " AND (SELECT count(*) FROM saga_judge WHERE tenant_id = ?) < ? ON CONFLICT DO NOTHING",
		Args: []any{j.ID, j.Name, j.ModelName, j.Instruction, j.Config, asText(j.Filter), j.Sample, j.Enabled, now, s.Tenant, now, now,
			s.Tenant, words([]string{j.Config}), 1, s.Tenant, MostJudges}}); err != nil {
		return Judge{}, err
	}
	made, err := s.Get(ctx, j.ID)
	if errors.Is(err, ErrNone) {
		if err := s.config(ctx, j.Config); err != nil {
			return Judge{}, err
		}
		err = notMade(ctx, s.DB, s.Tenant, "saga_judge", j.Name)
	}
	return made, err
}

// Change alters a judge that is at the given version. One that is switched on begins with what is written from then on.
func (s *Judges) Change(ctx context.Context, id string, version int64, edit func(*Judge) error) (Judge, error) {
	j, err := s.Get(ctx, id)
	if err != nil {
		return j, err
	}
	if j.Version != version {
		return Judge{}, conflict(j.Version)
	}
	if err := edit(&j); err != nil {
		return Judge{}, err
	}
	if err := s.config(ctx, j.Config); err != nil {
		return Judge{}, err
	}
	j.Version = version + 1
	now := s.Clock.Now().UnixMilli()
	res, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_judge SET name = ?, model_name = ?, instruction = ?, config = ?, filter = ?, sample_percent = ?," +
		" position = CASE WHEN enabled = 0 AND ? = 1 THEN ? ELSE position END, enabled = ?, updated_at = ?, version = version + 1" +
		" WHERE tenant_id = ? AND id = ? AND version = ? AND " + configsThere,
		Args: []any{j.Name, j.ModelName, j.Instruction, j.Config, asText(j.Filter), j.Sample, j.Enabled, now, j.Enabled, now, s.Tenant, id, version,
			s.Tenant, words([]string{j.Config}), 1}})
	return changed(res, err, j, func() (Judge, int64, error) {
		now, err := s.Get(ctx, id)
		return now, now.Version, err
	})
}

// Delete removes a judge. Its scores stay.
func (s *Judges) Delete(ctx context.Context, id string) error {
	if _, err := s.Get(ctx, id); err != nil {
		return err
	}
	if err := forget(ctx, s.DB, s.Clock, id); err != nil {
		return err
	}
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM saga_judge WHERE tenant_id = ? AND id = ?", Args: []any{s.Tenant, id}})
	return err
}

// Place gives up to where a judge has looked.
func (s *Judges) Place(ctx context.Context, id string) (p JudgePlace, err error) {
	var at int64
	err = s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT position, position_trace, position_span FROM saga_judge WHERE tenant_id = ? AND id = ?",
		Args: []any{s.Tenant, id}}, &at, &p.Trace, &p.Span)
	p.At = time.UnixMilli(at).UTC()
	return p, err
}

// Move writes how far a judge has looked, and until when it waits; nil is that it does not. It never goes back, and
// changes nothing when the judge was changed since it was read: one that was switched off and on has a new place.
func (s *Judges) Move(ctx context.Context, j Judge, to JudgePlace, paused *int64) error {
	at := to.At.UnixMilli()
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_judge SET position = ?, position_trace = ?, position_span = ?, paused_until = ?" +
		" WHERE tenant_id = ? AND id = ? AND version = ? AND (position, position_trace, position_span) <= (?, ?, ?)",
		Args: []any{at, to.Trace, to.Span, paused, s.Tenant, j.ID, j.Version, at, to.Trace, to.Span}})
	return err
}
