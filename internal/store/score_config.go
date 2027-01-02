package store

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

// ScoreConfig is a row of saga_score_config. Scored says that a score names it: from then on its type stays.
type ScoreConfig struct {
	ID, Name, Type string
	Min, Max       *float64
	Categories     []string
	Version        int64
	Scored         bool
	Description    string
}

// MostScoreConfigs is the most score configs an installation has.
const MostScoreConfigs = 200

// ScoreConfigs reads and writes saga_score_config. Clock is needed for writing only.
type ScoreConfigs struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

// Find gives the configs with one of these ids or names. The answer decides a write, so the leader gives it.
func (s *ScoreConfigs) Find(ctx context.Context, configs, names []string) ([]ScoreConfig, error) {
	if len(configs)+len(names) == 0 {
		return nil, nil
	}
	args := []any{s.Tenant}
	places := func(list []string) string {
		for _, v := range list {
			args = append(args, v)
		}
		return strings.TrimSuffix(strings.Repeat("?,", len(list)), ",")
	}
	return s.read(ctx, " AND (id IN ("+places(configs)+") OR name IN ("+places(names)+"))", args...)
}

func (s *ScoreConfigs) read(ctx context.Context, where string, args ...any) ([]ScoreConfig, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{
		SQL: "SELECT id, name, type, coalesce(min, 0), min IS NOT NULL, coalesce(max, 0), max IS NOT NULL, categories, version, scored, description" +
			" FROM saga_score_config WHERE tenant_id = ?" + where + " ORDER BY name",
		Args: args})
	if err != nil {
		return nil, err
	}
	out := []ScoreConfig{}
	for rows.Next() {
		var c ScoreConfig
		var least, most float64
		var hasLeast, hasMost, scored int64
		var categories string
		if err := rows.Scan(&c.ID, &c.Name, &c.Type, &least, &hasLeast, &most, &hasMost, &categories, &c.Version, &scored, &c.Description); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(categories), &c.Categories); err != nil {
			return nil, err
		}
		if hasLeast != 0 {
			c.Min = &least
		}
		if hasMost != 0 {
			c.Max = &most
		}
		c.Scored = scored != 0
		out = append(out, c)
	}
	return out, nil
}

// Hold says that a score is about to name this config, and is false when the config is no longer the one that was
// read. The condition and the mark are one statement: a change comes before it, and the score is judged again, or
// after it, and then finds the config in use.
func (s *ScoreConfigs) Hold(ctx context.Context, c ScoreConfig) (bool, error) {
	res, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_score_config SET scored = 1 WHERE tenant_id = ? AND id = ? AND version = ?",
		Args: []any{s.Tenant, c.ID, c.Version}})
	return err == nil && res[0].RowsAffected == 1, err
}

// List gives every config by its name.
func (s *ScoreConfigs) List(ctx context.Context) ([]ScoreConfig, error) {
	return s.read(ctx, "", s.Tenant)
}

// Get gives one config, or ErrNone.
func (s *ScoreConfigs) Get(ctx context.Context, id string) (ScoreConfig, error) {
	list, err := s.read(ctx, " AND id = ?", s.Tenant, id)
	if err != nil {
		return ScoreConfig{}, err
	}
	if len(list) == 0 {
		return ScoreConfig{}, ErrNone
	}
	return list[0], nil
}

func bound(v *float64) any {
	if v == nil {
		return nil
	}
	return *v
}

func words(list []string) string { return asText(append([]string{}, list...)) }

// Create writes a new config and gives it with its id.
func (s *ScoreConfigs) Create(ctx context.Context, c ScoreConfig) (ScoreConfig, error) {
	c.ID = ids.New("scc")
	now := s.Clock.Now().UnixMilli()
	// The count and the name are part of the insert, so that two requests at once cannot both have them.
	err := makesRow(ctx, s.DB, "saga_score_config", c.ID, rq.Stmt{SQL: "INSERT INTO saga_score_config (id, name, type, min, max, categories, description, tenant_id, created_at, updated_at)" +
		" SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE (SELECT count(*) FROM saga_score_config WHERE tenant_id = ?) < ? ON CONFLICT DO NOTHING",
		Args: []any{c.ID, c.Name, c.Type, bound(c.Min), bound(c.Max), words(c.Categories), c.Description, s.Tenant, now, now, s.Tenant, MostScoreConfigs}})
	if err != nil {
		return ScoreConfig{}, err
	}
	made, err := s.Get(ctx, c.ID)
	if errors.Is(err, ErrNone) {
		err = notMade(ctx, s.DB, s.Tenant, "saga_score_config", c.Name)
	}
	return made, err
}

// Change alters a config that is at the given version. The type of one that a score names stays: the condition is in the
// statement, since a score can come while this request runs.
func (s *ScoreConfigs) Change(ctx context.Context, id string, version int64, edit func(*ScoreConfig) error) (ScoreConfig, error) {
	c, err := s.Get(ctx, id)
	if err != nil {
		return c, err
	}
	if c.Version != version {
		return ScoreConfig{}, conflict(c.Version)
	}
	was := c.Type
	if err := edit(&c); err != nil {
		return ScoreConfig{}, err
	}
	if c.Scored && c.Type != was {
		return ScoreConfig{}, &InUse{By: "score"}
	}
	c.Version = version + 1
	res, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_score_config SET name = ?, type = ?, min = ?, max = ?, categories = ?, description = ?," +
		" updated_at = ?, version = version + 1 WHERE tenant_id = ? AND id = ? AND version = ? AND (scored = 0 OR type = ?)",
		Args: []any{c.Name, c.Type, bound(c.Min), bound(c.Max), words(c.Categories), c.Description, s.Clock.Now().UnixMilli(), s.Tenant, id, version, c.Type}})
	return changed(res, err, c, func() (ScoreConfig, int64, error) {
		now, err := s.Get(ctx, id)
		if err == nil && now.Version == version && now.Scored && now.Type != c.Type {
			return now, now.Version, &InUse{By: "score"}
		}
		c.Scored = now.Scored
		return now, now.Version, err
	})
}

// Delete removes a config that no review queue and no judge names. Its scores keep their name and value.
func (s *ScoreConfigs) Delete(ctx context.Context, id string) error {
	if _, err := s.Get(ctx, id); err != nil {
		return err
	}
	if err := forget(ctx, s.DB, s.Clock, id); err != nil {
		return err
	}
	const byQueue = "SELECT q.id FROM saga_review_queue AS q, json_each(q.configs) AS c WHERE q.tenant_id = ? AND c.value = ?"
	const byJudge = "SELECT id FROM saga_judge WHERE tenant_id = ? AND config = ?"
	if _, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM saga_score_config WHERE tenant_id = ? AND id = ? AND NOT EXISTS (" + byQueue +
		") AND NOT EXISTS (" + byJudge + ")", Args: []any{s.Tenant, id, s.Tenant, id, s.Tenant, id}}); err != nil {
		return err
	}
	if _, err := s.Get(ctx, id); !errors.Is(err, ErrNone) {
		if err != nil {
			return err
		}
		for _, by := range [][2]string{{"review_queue", byQueue}, {"judge", byJudge}} {
			if user, used, err := exists(ctx, s.DB, by[1], s.Tenant, id); err != nil || used {
				return cmp.Or[error](err, &InUse{By: by[0], ID: user})
			}
		}
		return &InUse{By: "review_queue"}
	}
	return nil
}
