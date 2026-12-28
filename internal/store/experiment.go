package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

// The states of an experiment.
const (
	Queued   = "queued"
	Running  = "running"
	Stopped  = "stopped"
	Finished = "finished"
	Failed   = "failed"
)

// Target is what an experiment calls: a name, or a model of a provider, and with a prompt one version of it.
type Target struct {
	Name     string        `json:"name,omitempty"`
	Model    string        `json:"model,omitempty"`
	Provider string        `json:"provider,omitempty"`
	Prompt   *TargetPrompt `json:"prompt,omitempty"`
}

// TargetPrompt is a version of a prompt.
type TargetPrompt struct {
	Name    string `json:"name"`
	Version int64  `json:"version"`
}

// CallSettings go into each call of an experiment.
type CallSettings struct {
	Temperature *float64 `json:"temperature,omitempty"`
	MaxTokens   *int64   `json:"max_tokens,omitempty"`
}

// Experiment is a row of saga_experiment. Failed counts rows with an error, and Done all rows.
type Experiment struct {
	ID, Name, Dataset   string
	DatasetVersion      int64
	Target              Target
	Settings            CallSettings
	Judges              []string
	State               string
	Total, Done, Failed int64
	MadeBy              string
	CreatedAt           int64
	// Reason is why it failed, and empty in every other state.
	Reason string
}

// Experiments reads and writes saga_experiment.
type Experiments struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

func (s *Experiments) read(ctx context.Context, tail string, args ...any) ([]Experiment, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, name, dataset, dataset_version, target, settings, judges, state, total, done, failed, made_by, created_at, reason" +
		" FROM saga_experiment WHERE tenant_id = ?" + tail, Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	out := []Experiment{}
	for rows.Next() {
		var e Experiment
		var target, settings, judges string
		if err := rows.Scan(&e.ID, &e.Name, &e.Dataset, &e.DatasetVersion, &target, &settings, &judges, &e.State, &e.Total, &e.Done, &e.Failed,
			&e.MadeBy, &e.CreatedAt, &e.Reason); err != nil {
			return nil, err
		}
		if errors.Join(json.Unmarshal([]byte(target), &e.Target), json.Unmarshal([]byte(settings), &e.Settings), json.Unmarshal([]byte(judges), &e.Judges)) != nil {
			return nil, errors.New("store: an experiment cannot be read")
		}
		out = append(out, e)
	}
	return out, nil
}

// List gives the experiments, the newest first, after one of them.
func (s *Experiments) List(ctx context.Context, afterAt int64, afterID string, limit int) ([]Experiment, error) {
	if afterID == "" {
		return s.read(ctx, " ORDER BY created_at DESC, id DESC LIMIT ?", limit)
	}
	return s.read(ctx, " AND (created_at, id) < (?, ?) ORDER BY created_at DESC, id DESC LIMIT ?", afterAt, afterID, limit)
}

// ToRun gives the experiments that are to run or that run, the oldest first.
func (s *Experiments) ToRun(ctx context.Context) ([]Experiment, error) {
	return s.read(ctx, " AND state IN ('queued', 'running') ORDER BY created_at, id LIMIT 100")
}

// Get gives one experiment, or ErrNone.
func (s *Experiments) Get(ctx context.Context, id string) (Experiment, error) {
	list, err := s.read(ctx, " AND id = ?", id)
	if err != nil {
		return Experiment{}, err
	}
	if len(list) == 0 {
		return Experiment{}, ErrNone
	}
	return list[0], nil
}

// Create writes a new experiment on the present version of a dataset, or gives ErrNone when there is no such dataset.
func (s *Experiments) Create(ctx context.Context, e Experiment) (Experiment, error) {
	id, now := ids.New("exp"), s.Clock.Now().UnixMilli()
	if err := makes(ctx, s.DB, id, rq.Stmt{SQL: "INSERT INTO saga_experiment (id, name, dataset, dataset_version, target, settings, judges, state, total, made_by, tenant_id, created_at, updated_at)" +
		" SELECT ?, ?, id, item_version, ?, ?, ?, 'queued', items, ?, ?, ?, ? FROM saga_dataset WHERE tenant_id = ? AND id = ? ON CONFLICT DO NOTHING",
		Args: []any{id, e.Name, asText(e.Target), asText(e.Settings), words(e.Judges), e.MadeBy, s.Tenant, now, now, s.Tenant, e.Dataset}}); err != nil {
		return Experiment{}, err
	}
	return s.Get(ctx, id)
}

// Turn moves an experiment to a state from one of others, and tells whether it is there now.
func (s *Experiments) Turn(ctx context.Context, id, to string, from ...string) (bool, error) {
	args := []any{to, s.Clock.Now().UnixMilli(), s.Tenant, id, words(from)}
	res, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_experiment SET state = ?, reason = '', updated_at = ? WHERE tenant_id = ? AND id = ?" +
		" AND state IN (SELECT value FROM json_each(?))", Args: args})
	if err != nil {
		return false, err
	}
	if res[0].RowsAffected == 1 {
		return true, nil
	}
	e, err := s.Get(ctx, id)
	return err == nil && e.State == to, err
}

// Fail ends an experiment that runs, and says why. One that somebody stopped meanwhile stays stopped.
func (s *Experiments) Fail(ctx context.Context, id, reason string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_experiment SET state = 'failed', reason = ?, updated_at = ? WHERE tenant_id = ? AND id = ? AND state = 'running'",
		Args: []any{reason, s.Clock.Now().UnixMilli(), s.Tenant, id}})
	return err
}

// Count writes how far an experiment is.
func (s *Experiments) Count(ctx context.Context, id string, total, done, failed int64) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_experiment SET total = ?, done = ?, failed = ?, updated_at = ? WHERE tenant_id = ? AND id = ?",
		Args: []any{total, done, failed, s.Clock.Now().UnixMilli(), s.Tenant, id}})
	return err
}

// Delete removes an experiment. Its rows are in the trace store.
func (s *Experiments) Delete(ctx context.Context, id string) error {
	if _, err := s.Get(ctx, id); err != nil {
		return err
	}
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM saga_experiment WHERE tenant_id = ? AND id = ?", Args: []any{s.Tenant, id}})
	return err
}
