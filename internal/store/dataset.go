package store

import (
	"context"
	"errors"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

// MostDatasets is the most datasets an installation has.
const MostDatasets = 200

// Dataset is a row of saga_dataset. ItemVersion is the version of its items, which are in the trace store, and Items how
// many there are.
type Dataset struct {
	ID, Name, Description string
	ItemVersion, Items    int64
	Version               int64
}

// Datasets reads and writes saga_dataset.
type Datasets struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

func (s *Datasets) read(ctx context.Context, where string, args ...any) ([]Dataset, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, name, description, item_version, items, version FROM saga_dataset WHERE tenant_id = ?" +
		where + " ORDER BY name", Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	out := []Dataset{}
	for rows.Next() {
		var d Dataset
		if err := rows.Scan(&d.ID, &d.Name, &d.Description, &d.ItemVersion, &d.Items, &d.Version); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, nil
}

// List gives every dataset by its name.
func (s *Datasets) List(ctx context.Context) ([]Dataset, error) { return s.read(ctx, "") }

// Get gives one dataset, or ErrNone.
func (s *Datasets) Get(ctx context.Context, id string) (Dataset, error) {
	list, err := s.read(ctx, " AND id = ?", id)
	if err != nil {
		return Dataset{}, err
	}
	if len(list) == 0 {
		return Dataset{}, ErrNone
	}
	return list[0], nil
}

// Create writes a new, empty dataset.
func (s *Datasets) Create(ctx context.Context, name, description string) (Dataset, error) {
	id, now := ids.New("dts"), s.Clock.Now().UnixMilli()
	if _, err := s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO saga_dataset (id, name, description, tenant_id, created_at, updated_at) SELECT ?, ?, ?, ?, ?, ?" +
		" WHERE (SELECT count(*) FROM saga_dataset WHERE tenant_id = ?) < ? ON CONFLICT DO NOTHING",
		Args: []any{id, name, description, s.Tenant, now, now, s.Tenant, MostDatasets}}); err != nil {
		return Dataset{}, err
	}
	made, err := s.Get(ctx, id)
	if errors.Is(err, ErrNone) {
		err = notMade(ctx, s.DB, s.Tenant, "saga_dataset", name)
	}
	return made, err
}

// Change alters the name and the description of a dataset that is at the given version.
func (s *Datasets) Change(ctx context.Context, id string, version int64, edit func(*Dataset) error) (Dataset, error) {
	d, err := s.Get(ctx, id)
	if err != nil {
		return d, err
	}
	if d.Version != version {
		return Dataset{}, conflict(d.Version)
	}
	if err := edit(&d); err != nil {
		return Dataset{}, err
	}
	d.Version = version + 1
	res, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_dataset SET name = ?, description = ?, updated_at = ?, version = version + 1" +
		" WHERE tenant_id = ? AND id = ? AND version = ?", Args: []any{d.Name, d.Description, s.Clock.Now().UnixMilli(), s.Tenant, id, version}})
	return changed(res, err, d, func() (Dataset, int64, error) {
		now, err := s.Get(ctx, id)
		return now, now.Version, err
	})
}

// Delete removes a dataset that no experiment names. Its items are in the trace store.
func (s *Datasets) Delete(ctx context.Context, id string) error {
	if _, err := s.Get(ctx, id); err != nil {
		return err
	}
	const by = "SELECT id FROM saga_experiment WHERE tenant_id = ? AND dataset = ?"
	if _, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM saga_dataset WHERE tenant_id = ? AND id = ? AND NOT EXISTS (" + by + ")",
		Args: []any{s.Tenant, id, s.Tenant, id}}); err != nil {
		return err
	}
	if _, err := s.Get(ctx, id); !errors.Is(err, ErrNone) {
		if err != nil {
			return err
		}
		user, _, err := exists(ctx, s.DB, by, s.Tenant, id)
		if err != nil {
			return err
		}
		return &InUse{By: "experiment", ID: user}
	}
	return nil
}

// NextVersion takes the next version of the items for one write. No two writes have the same. One that fails afterwards
// leaves a version in which nothing changed.
func (s *Datasets) NextVersion(ctx context.Context, id string) (int64, error) {
	for range tries {
		d, err := s.Get(ctx, id)
		if err != nil {
			return 0, err
		}
		res, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_dataset SET item_version = item_version + 1, updated_at = ? WHERE tenant_id = ? AND id = ? AND item_version = ?",
			Args: []any{s.Clock.Now().UnixMilli(), s.Tenant, id, d.ItemVersion}})
		if err != nil {
			return 0, err
		}
		if res[0].RowsAffected == 1 {
			return d.ItemVersion + 1, nil
		}
	}
	return 0, conflict(0)
}

// Counted writes how many items a version has, unless a later version has come.
func (s *Datasets) Counted(ctx context.Context, id string, version, items int64) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_dataset SET items = ? WHERE tenant_id = ? AND id = ? AND item_version = ?", Args: []any{items, s.Tenant, id, version}})
	return err
}
