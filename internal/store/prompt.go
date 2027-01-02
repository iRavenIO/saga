package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/saga/internal/domain"
)

const (
	// MostPrompts is the most prompts an installation has.
	MostPrompts = 500
	// Latest is the label of the newest version. It is moved with each new version and never by hand.
	Latest = "latest"
)

// Prompt is a row of saga_prompt with its labels. Versions is the number of the newest version, or 0.
type Prompt struct {
	ID, Name, Kind      string
	Labels              map[string]int64
	Versions, CreatedAt int64
}

// PromptVersion is a row of saga_prompt_version, which nobody changes once it is made. Body is JSON: a text or a list.
type PromptVersion struct {
	Version      int64
	Body, Config string
	Variables    []string
	Note, MadeBy string
	MadeAt       int64
}

// Prompts reads and writes the prompts, their versions and their labels.
type Prompts struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

func (s *Prompts) read(ctx context.Context, where string, args ...any) ([]Prompt, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT p.id, p.name, p.kind, p.created_at," +
		" coalesce((SELECT max(version) FROM saga_prompt_version WHERE prompt = p.id), 0)," +
		" (SELECT json_group_object(label, version) FROM saga_prompt_label WHERE prompt = p.id)" +
		" FROM saga_prompt AS p WHERE p.tenant_id = ?" + where + " ORDER BY p.name", Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	out := []Prompt{}
	for rows.Next() {
		p := Prompt{Labels: map[string]int64{}}
		var labels string
		if err := rows.Scan(&p.ID, &p.Name, &p.Kind, &p.CreatedAt, &p.Versions, &labels); err != nil {
			return nil, err
		}
		if json.Unmarshal([]byte(labels), &p.Labels) != nil {
			return nil, errors.New("store: the labels of a prompt cannot be read")
		}
		out = append(out, p)
	}
	return out, nil
}

// List gives every prompt by its name.
func (s *Prompts) List(ctx context.Context) ([]Prompt, error) { return s.read(ctx, "") }

// Get gives the prompt of this name, or ErrNone.
func (s *Prompts) Get(ctx context.Context, name string) (Prompt, error) {
	return s.first(ctx, " AND p.name = ?", name)
}

// ByID gives one prompt by its id, or ErrNone.
func (s *Prompts) ByID(ctx context.Context, id string) (Prompt, error) {
	return s.first(ctx, " AND p.id = ?", id)
}

func (s *Prompts) first(ctx context.Context, where, is string) (Prompt, error) {
	list, err := s.read(ctx, where, is)
	if err != nil {
		return Prompt{}, err
	}
	if len(list) == 0 {
		return Prompt{}, ErrNone
	}
	return list[0], nil
}

// Create writes a new prompt, which has no version yet.
func (s *Prompts) Create(ctx context.Context, name, kind string) (Prompt, error) {
	id, now := ids.New("prm"), s.Clock.Now().UnixMilli()
	if err := makesRow(ctx, s.DB, "saga_prompt", id, rq.Stmt{SQL: "INSERT INTO saga_prompt (id, name, kind, tenant_id, created_at, updated_at) SELECT ?, ?, ?, ?, ?, ?" +
		" WHERE (SELECT count(*) FROM saga_prompt WHERE tenant_id = ?) < ? ON CONFLICT DO NOTHING",
		Args: []any{id, name, kind, s.Tenant, now, now, s.Tenant, MostPrompts}}); err != nil {
		return Prompt{}, err
	}
	p, err := s.Get(ctx, name)
	switch {
	case errors.Is(err, ErrNone):
		return Prompt{}, ErrFull
	case err == nil && p.ID != id:
		return Prompt{}, ErrTaken
	}
	return p, err
}

const versionColumns = "SELECT version, body, variables, config, note, made_by, made_at FROM saga_prompt_version"

func scanVersions(rows *rq.Rows) ([]PromptVersion, error) {
	out := []PromptVersion{}
	for rows.Next() {
		var v PromptVersion
		var variables string
		if err := rows.Scan(&v.Version, &v.Body, &variables, &v.Config, &v.Note, &v.MadeBy, &v.MadeAt); err != nil {
			return nil, err
		}
		if json.Unmarshal([]byte(variables), &v.Variables) != nil {
			return nil, errors.New("store: a version of a prompt cannot be read")
		}
		out = append(out, v)
	}
	return out, nil
}

// Versions gives the versions of a prompt, the newest first.
func (s *Prompts) Versions(ctx context.Context, prompt string, limit int) ([]PromptVersion, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: versionColumns + " WHERE tenant_id = ? AND prompt = ? ORDER BY version DESC LIMIT ?",
		Args: []any{s.Tenant, prompt, limit}})
	if err != nil {
		return nil, err
	}
	return scanVersions(rows)
}

// Version gives one version of a prompt, or ErrNone.
func (s *Prompts) Version(ctx context.Context, prompt string, version int64) (PromptVersion, error) {
	return s.one(ctx, rq.Weak, versionColumns+" WHERE tenant_id = ? AND prompt = ? AND version = ?", s.Tenant, prompt, version)
}

func (s *Prompts) one(ctx context.Context, level rq.Level, sql string, args ...any) (PromptVersion, error) {
	rows, err := s.DB.Query(ctx, level, rq.Stmt{SQL: sql, Args: args})
	if err != nil {
		return PromptVersion{}, err
	}
	list, err := scanVersions(rows)
	if err == nil && len(list) == 0 {
		return PromptVersion{}, ErrNone
	}
	if err != nil {
		return PromptVersion{}, err
	}
	return list[0], nil
}

// AddVersion writes a version of a prompt with the next number, and moves the label latest to it. The number is taken in
// the statement that writes, and a request that is sent twice makes one version.
func (s *Prompts) AddVersion(ctx context.Context, prompt string, v PromptVersion) (PromptVersion, error) {
	now, with := s.Clock.Now().UnixMilli(), ids.New("rqs")
	err := makes(ctx, s.DB, with, rq.Stmt{SQL: "INSERT INTO saga_prompt_version (prompt, version, body, variables, config, note, made_by, made_at, made_with, tenant_id, created_at, updated_at)" +
		" SELECT ?, (SELECT coalesce(max(version), 0) + 1 FROM saga_prompt_version WHERE prompt = ?), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?" +
		" WHERE NOT EXISTS (SELECT 1 FROM saga_prompt_version WHERE prompt = ? AND made_with = ?)",
		Args: []any{prompt, prompt, v.Body, words(v.Variables), v.Config, v.Note, v.MadeBy, now, with, s.Tenant, now, now, prompt, with}},
		rq.Stmt{SQL: "INSERT INTO saga_prompt_label (prompt, label, version, tenant_id, created_at, updated_at)" +
			" SELECT ?, ?, version, ?, ?, ? FROM saga_prompt_version WHERE prompt = ? ORDER BY version DESC LIMIT 1" +
			" ON CONFLICT (prompt, label) DO UPDATE SET version = excluded.version, updated_at = excluded.updated_at",
			Args: []any{prompt, Latest, s.Tenant, now, now, prompt}})
	if err != nil {
		return PromptVersion{}, err
	}
	return s.VersionMadeWith(ctx, prompt, with)
}

// VersionMadeWith gives the version that a request made, by the id that its Idempotency-Key names.
func (s *Prompts) VersionMadeWith(ctx context.Context, prompt, with string) (PromptVersion, error) {
	return s.one(ctx, rq.Weak, versionColumns+" WHERE tenant_id = ? AND prompt = ? AND made_with = ?", s.Tenant, prompt, with)
}

// SetLabel points a label at a version, or gives ErrNone when the prompt has no such version.
func (s *Prompts) SetLabel(ctx context.Context, prompt, label string, version int64) error {
	if _, err := s.Version(ctx, prompt, version); err != nil {
		return err
	}
	now := s.Clock.Now().UnixMilli()
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO saga_prompt_label (prompt, label, version, tenant_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)" +
		" ON CONFLICT (prompt, label) DO UPDATE SET version = excluded.version, updated_at = excluded.updated_at",
		Args: []any{prompt, label, version, s.Tenant, now, now}})
	return err
}

// DropLabel removes a label.
func (s *Prompts) DropLabel(ctx context.Context, prompt, label string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM saga_prompt_label WHERE tenant_id = ? AND prompt = ? AND label = ?", Args: []any{s.Tenant, prompt, label}})
	return err
}

// Labelled gives the version that a label of a prompt points at, for a program. It asks the nearest copy of the store.
func (s *Prompts) Labelled(ctx context.Context, name, label string) (kind string, v PromptVersion, err error) {
	return s.served(ctx, name, "version = (SELECT version FROM saga_prompt_label WHERE prompt = p.id AND label = ?)", label)
}

// Numbered gives a version of a prompt by its number, for a program.
func (s *Prompts) Numbered(ctx context.Context, name string, version int64) (kind string, v PromptVersion, err error) {
	return s.served(ctx, name, "version = ?", version)
}

func (s *Prompts) served(ctx context.Context, name, which string, arg any) (kind string, v PromptVersion, err error) {
	rows, err := s.DB.Query(ctx, rq.None, rq.Stmt{SQL: "SELECT p.kind, p.id, v.version FROM saga_prompt AS p JOIN saga_prompt_version AS v ON v.prompt = p.id" +
		" WHERE p.tenant_id = ? AND p.name = ? AND v." + which, Args: []any{s.Tenant, name, arg}})
	if err != nil {
		return "", v, err
	}
	if !rows.Next() {
		return "", v, ErrNone
	}
	var id string
	var version int64
	if err := rows.Scan(&kind, &id, &version); err != nil {
		return "", v, err
	}
	v, err = s.one(ctx, rq.None, versionColumns+" WHERE tenant_id = ? AND prompt = ? AND version = ?", s.Tenant, id, version)
	return kind, v, err
}

// Served is a version as a program gets it.
func (v PromptVersion) Served(name, kind, label string) domain.ServedPrompt {
	return domain.ServedPrompt{Name: name, Kind: kind, Version: v.Version, Label: label, Body: json.RawMessage(v.Body),
		Variables: append([]string{}, v.Variables...), Config: json.RawMessage(v.Config)}
}
