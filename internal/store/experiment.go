package store

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/saga/internal/domain"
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

// storedTarget is a target as its row has it. A release up to 0.6 knows no system text and no parts and would run the
// experiment without them, for example beside a newer copy during an update. So the target stands in Whole, which such a
// copy does not read, and beside it a prompt that nobody can have: that copy makes no call and ends the experiment with
// the reason part_missing.
type storedTarget struct {
	Target
	Whole *Target `json:"whole,omitempty"`
}

func targetToStore(t Target, more bool) string {
	if t.System == "" && !more {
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

// HoldsExpected is the kind of a check that says whether the answer holds the expected text.
const HoldsExpected = "holds_expected"

// Check is a score that plain code gives each answer of an experiment.
type Check struct {
	Config string `json:"config"`
	Kind   string `json:"kind"`
}

// Experiment is a row of saga_experiment. Failed counts rows with an error, and Done all rows. Skipped counts the items
// that were left out, and Total does not count them once they are found.
type Experiment struct {
	ID, Name, Dataset   string
	DatasetVersion      int64
	Target              Target
	Settings            CallSettings
	Judges              []string
	Checks              []Check
	State               string
	Total, Done, Failed int64
	Skipped             int64
	// Parts are those that were asked for. Leaves is the held-out part of the dataset when none were, and LeftOut how many
	// items it has. HeldOut says that the experiment takes exactly the held-out part.
	Parts, Leaves *domain.Parts
	LeftOut       int64
	HeldOut       bool
	MadeBy        string
	CreatedAt     int64
	// Reason is why it failed, and empty in every other state.
	Reason string
}

// Experiments reads and writes saga_experiment.
type Experiments struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

// withoutText is a target without its system text, which can be long and which a list does not show.
const withoutText = "json_remove(target, '$.whole.system')"

func (s *Experiments) read(ctx context.Context, target, tail string, args ...any) ([]Experiment, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, name, dataset, dataset_version, " + target + ", settings, judges, state, total, done, failed, skipped, made_by, created_at, reason, parts, leaves, left_out, held_out, checks" +
		" FROM saga_experiment WHERE tenant_id = ?" + tail, Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	out := []Experiment{}
	for rows.Next() {
		var e Experiment
		var called, settings, judges, parts, leaves, checks string
		if err := rows.Scan(&e.ID, &e.Name, &e.Dataset, &e.DatasetVersion, &called, &settings, &judges, &e.State, &e.Total, &e.Done, &e.Failed, &e.Skipped,
			&e.MadeBy, &e.CreatedAt, &e.Reason, &parts, &leaves, &e.LeftOut, &e.HeldOut, &checks); err != nil {
			return nil, err
		}
		var wrongParts, wrongLeaves error
		e.Parts, wrongParts = domain.ReadParts(parts)
		e.Leaves, wrongLeaves = domain.ReadParts(leaves)
		if errors.Join(readTarget(called, &e.Target), json.Unmarshal([]byte(settings), &e.Settings), json.Unmarshal([]byte(judges), &e.Judges), json.Unmarshal([]byte(checks), &e.Checks), wrongParts, wrongLeaves) != nil {
			return nil, errors.New("store: an experiment cannot be read")
		}
		out = append(out, e)
	}
	return out, nil
}

// List gives the experiments without their system texts, the newest first, after one of them, and with a name only those of exactly this name.
func (s *Experiments) List(ctx context.Context, name string, afterAt int64, afterID string, limit int) ([]Experiment, error) {
	where, args := "", []any{}
	if name != "" {
		where, args = " AND name = ?", append(args, name)
	}
	if afterID != "" {
		where, args = where+" AND (created_at, id) < (?, ?)", append(args, afterAt, afterID)
	}
	return s.read(ctx, withoutText, where+" ORDER BY created_at DESC, id DESC LIMIT ?", append(args, limit)...)
}

// ToRun gives the experiments that are to run or that run, the oldest first, without their system texts.
func (s *Experiments) ToRun(ctx context.Context) ([]Experiment, error) {
	return s.read(ctx, withoutText, " AND state IN ('queued', 'running') ORDER BY created_at, id LIMIT 100")
}

// Get gives one experiment, or ErrNone.
func (s *Experiments) Get(ctx context.Context, id string) (Experiment, error) {
	list, err := s.read(ctx, "target", " AND id = ?", id)
	if err != nil {
		return Experiment{}, err
	}
	if len(list) == 0 {
		return Experiment{}, ErrNone
	}
	return list[0], nil
}

// Create writes a new experiment on the present version of a dataset. It gives ErrNone when there is no such
// dataset, or when it is not at the version and has not the held-out part that the caller knew.
func (s *Experiments) Create(ctx context.Context, e Experiment, held *domain.Parts) (Experiment, error) {
	parts, leaves := partsText(e.Parts), partsText(e.Leaves)
	id, now := ids.New("exp"), s.Clock.Now().UnixMilli()
	if err := makesRow(ctx, s.DB, "saga_experiment", id, rq.Stmt{SQL: "INSERT INTO saga_experiment (id, name, dataset, dataset_version, target, settings, judges, state, total, parts, leaves, left_out, held_out, checks, made_by, tenant_id, created_at, updated_at)" +
		" SELECT ?, ?, id, item_version, ?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?, ?, ?, ?, ? FROM saga_dataset WHERE tenant_id = ? AND id = ? AND item_version = ? AND held_out = ? ON CONFLICT DO NOTHING",
		Args: []any{id, e.Name, targetToStore(e.Target, parts != "" || leaves != "" || len(e.Checks) > 0), asText(e.Settings), words(e.Judges), e.Total, parts, leaves, e.LeftOut, e.HeldOut, asText(slices.Concat([]Check{}, e.Checks)),
			e.MadeBy, s.Tenant, now, now, s.Tenant, e.Dataset, e.DatasetVersion, partsText(held)}}); err != nil {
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
	if err := forget(ctx, s.DB, s.Clock, id); err != nil {
		return err
	}
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM saga_experiment WHERE tenant_id = ? AND id = ?", Args: []any{s.Tenant, id}})
	return err
}
