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

// Target is what an experiment calls: a name, or a model of a provider, and with a prompt one version of it. System is the
// system text of every call, with its SHA-256 beside it in hex. KeepTools and AllItems have a sense only with a System.
type Target struct {
	Name     string        `json:"name,omitempty"`
	Model    string        `json:"model,omitempty"`
	Provider string        `json:"provider,omitempty"`
	Prompt   *TargetPrompt `json:"prompt,omitempty"`

	System       string `json:"system,omitempty"`
	SystemSHA256 string `json:"system_sha256,omitempty"`
	KeepTools    bool   `json:"keep_tools,omitempty"`
	AllItems     bool   `json:"all_items,omitempty"`
}

// storedTarget is a target as its row has it. A release up to 0.6 does not know a system text and would run the
// experiment without it, for example beside a newer copy during an update. So the target stands in Whole, which such a
// copy does not read, and beside it a prompt that nobody can have: that copy makes no call and ends the experiment with
// the reason part_missing.
type storedTarget struct {
	Target
	Whole *Target `json:"whole,omitempty"`
}

func targetToStore(t Target) string {
	if t.System == "" {
		return asText(t)
	}
	return asText(storedTarget{Target: Target{Prompt: &TargetPrompt{}}, Whole: &t})
}

func readTarget(text string, into *Target) error {
	var t storedTarget
	err := json.Unmarshal([]byte(text), &t)
	if *into = t.Target; t.Whole != nil {
		*into = *t.Whole
	}
	return err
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

// Experiment is a row of saga_experiment. Failed counts rows with an error, and Done all rows. Skipped counts the items
// that were left out, and Total does not count them once they are found.
type Experiment struct {
	ID, Name, Dataset   string
	DatasetVersion      int64
	Target              Target
	Settings            CallSettings
	Judges              []string
	State               string
	Total, Done, Failed int64
	Skipped             int64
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
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, name, dataset, dataset_version, target, settings, judges, state, total, done, failed, skipped, made_by, created_at, reason" +
		" FROM saga_experiment WHERE tenant_id = ?" + tail, Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	out := []Experiment{}
	for rows.Next() {
		var e Experiment
		var target, settings, judges string
		if err := rows.Scan(&e.ID, &e.Name, &e.Dataset, &e.DatasetVersion, &target, &settings, &judges, &e.State, &e.Total, &e.Done, &e.Failed, &e.Skipped,
			&e.MadeBy, &e.CreatedAt, &e.Reason); err != nil {
			return nil, err
		}
		if errors.Join(readTarget(target, &e.Target), json.Unmarshal([]byte(settings), &e.Settings), json.Unmarshal([]byte(judges), &e.Judges)) != nil {
			return nil, errors.New("store: an experiment cannot be read")
		}
		out = append(out, e)
	}
	return out, nil
}

// List gives the experiments, the newest first, after one of them, and with a name only those of exactly this name.
func (s *Experiments) List(ctx context.Context, name string, afterAt int64, afterID string, limit int) ([]Experiment, error) {
	where, args := "", []any{}
	if name != "" {
		where, args = " AND name = ?", append(args, name)
	}
	if afterID != "" {
		where, args = where+" AND (created_at, id) < (?, ?)", append(args, afterAt, afterID)
	}
	return s.read(ctx, where+" ORDER BY created_at DESC, id DESC LIMIT ?", append(args, limit)...)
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
		Args: []any{id, e.Name, targetToStore(e.Target), asText(e.Settings), words(e.Judges), e.MadeBy, s.Tenant, now, now, s.Tenant, e.Dataset}}); err != nil {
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
func (s *Experiments) Count(ctx context.Context, id string, total, done, failed, skipped int64) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_experiment SET total = ?, done = ?, failed = ?, skipped = ?, updated_at = ? WHERE tenant_id = ? AND id = ?",
		Args: []any{total, done, failed, skipped, s.Clock.Now().UnixMilli(), s.Tenant, id}})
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
