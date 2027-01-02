package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/once"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/saga/internal/domain"
)

// MostDatasets is the most datasets an installation has.
const MostDatasets = 200

// Dataset is a row of saga_dataset. ItemVersion is the version of its items, which are in the trace store, and Items how
// many there are.
type Dataset struct {
	ID, Name, Description string
	ItemVersion, Items    int64
	Version               int64
	// HeldOut is the part that is kept aside, and nil when none is named.
	HeldOut *domain.Parts
	// seen is what the experiments took until now, as it is stored. A trigger writes it with each new experiment.
	seen string
}

// Seen tells whether an experiment took a group that can be in these parts.
func (d Dataset) Seen(parts domain.Parts) (bool, error) {
	var all []domain.Parts
	if err := json.Unmarshal([]byte(d.seen), &all); err != nil {
		return false, err
	}
	for _, p := range all {
		if _, apart := p.Against(parts); !apart {
			return true, nil
		}
	}
	return false, nil
}

func partsText(p *domain.Parts) string {
	if p == nil {
		return ""
	}
	return p.Text()
}

// Datasets reads and writes saga_dataset.
type Datasets struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

func (s *Datasets) read(ctx context.Context, where string, args ...any) ([]Dataset, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, name, description, item_version, items, version, held_out, seen FROM saga_dataset WHERE tenant_id = ?" +
		where + " ORDER BY name", Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	out := []Dataset{}
	for rows.Next() {
		var d Dataset
		var held string
		if err := rows.Scan(&d.ID, &d.Name, &d.Description, &d.ItemVersion, &d.Items, &d.Version, &held, &d.seen); err != nil {
			return nil, err
		}
		if d.HeldOut, err = domain.ReadParts(held); err != nil {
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

// Secret gives the key of the hashes that stand for persons in a dataset, and makes it when there is none.
func (s *Datasets) Secret(ctx context.Context, id string) ([]byte, error) {
	for _, made := range []bool{false, true} {
		if made {
			if _, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_dataset SET secret = ? WHERE tenant_id = ? AND id = ? AND secret = ''",
				Args: []any{rand.Text() + rand.Text(), s.Tenant, id}}); err != nil {
				return nil, err
			}
		}
		if key, there, err := exists(ctx, s.DB, "SELECT secret FROM saga_dataset WHERE tenant_id = ? AND id = ?", s.Tenant, id); err != nil {
			return nil, err
		} else if !there {
			return nil, ErrNone
		} else if key != "" {
			return []byte(key), nil
		}
	}
	return nil, ErrNone
}

// Create writes a new, empty dataset.
func (s *Datasets) Create(ctx context.Context, name, description string, held *domain.Parts) (Dataset, error) {
	id, now := ids.New("dts"), s.Clock.Now().UnixMilli()
	if err := makesRow(ctx, s.DB, "saga_dataset", id, rq.Stmt{SQL: "INSERT INTO saga_dataset (id, name, description, held_out, tenant_id, created_at, updated_at) SELECT ?, ?, ?, ?, ?, ?, ?" +
		" WHERE (SELECT count(*) FROM saga_dataset WHERE tenant_id = ?) < ? ON CONFLICT DO NOTHING",
		Args: []any{id, name, description, partsText(held), s.Tenant, now, now, s.Tenant, MostDatasets}}); err != nil {
		return Dataset{}, err
	}
	made, err := s.Get(ctx, id)
	if errors.Is(err, ErrNone) {
		err = notMade(ctx, s.DB, s.Tenant, "saga_dataset", name)
	}
	return made, err
}

// Change alters the name and the description of a dataset that is at the given version, and names its held-out part. That
// goes only while no experiment saw anything new meanwhile.
func (s *Datasets) Change(ctx context.Context, id string, version int64, edit func(*Dataset) error) (Dataset, error) {
	d, err := s.Get(ctx, id)
	if err != nil {
		return d, err
	}
	if d.Version != version {
		return Dataset{}, conflict(d.Version)
	}
	before := partsText(d.HeldOut)
	if err := edit(&d); err != nil {
		return Dataset{}, err
	}
	held := partsText(d.HeldOut)
	d.Version = version + 1
	res, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_dataset SET name = ?, description = ?, held_out = ?, updated_at = ?, version = version + 1" +
		" WHERE tenant_id = ? AND id = ? AND version = ? AND (? OR seen = ?)",
		Args: []any{d.Name, d.Description, held, s.Clock.Now().UnixMilli(), s.Tenant, id, version, held == before, d.seen}})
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
	if err := forget(ctx, s.DB, s.Clock, id); err != nil {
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

// writeKept is how long the row of a write stays at least. It is longer than a key lives.
const writeKept = 48 * time.Hour

// ItemWrite is one write of items to a dataset. Its version is that of no other write.
type ItemWrite struct {
	ID      string
	Version int64
	At      time.Time
	// Again says that an earlier run of the same request took the version, and may have written some of the items.
	Again bool
}

var itemEnding = base32.NewEncoding("0123456789abcdefghjkmnpqrstvwxyz").WithPadding(base32.NoPadding)

// Item gives the id of the item at a place of the write. It is the same for each run of the request.
func (w ItemWrite) Item(place int) string {
	sum := sha256.Sum256([]byte(w.ID + "/" + strconv.Itoa(place)))
	_, id, _ := strings.Cut(w.ID, "_")
	// The time of the write, and 80 bits in place of the random ones.
	return "dsi_" + id[:10] + itemEnding.EncodeToString(sum[:10])
}

// NextVersion takes the next version of the items for one write. A request that is repeated with its Idempotency-Key
// after it broke off gets the write that it had. One that fails for good leaves a version in which something is missing.
func (s *Datasets) NextVersion(ctx context.Context, dataset string) (ItemWrite, error) {
	if id, ok := once.Found(ctx); ok {
		return s.write(ctx, dataset, id, true)
	}
	id, now := ids.New("dsw"), s.Clock.Now().UnixMilli()
	err := makes(ctx, s.DB, id,
		rq.Stmt{SQL: "UPDATE saga_dataset SET item_version = item_version + 1, updated_at = ? WHERE tenant_id = ? AND id = ?" +
			" AND NOT EXISTS (SELECT 1 FROM saga_dataset_write WHERE id = ?)", Args: []any{now, s.Tenant, dataset, id}},
		rq.Stmt{SQL: "INSERT INTO saga_dataset_write (id, dataset, version, tenant_id, created_at, updated_at)" +
			" SELECT ?, id, item_version, tenant_id, ?, ? FROM saga_dataset WHERE tenant_id = ? AND id = ? ON CONFLICT (id) DO NOTHING",
			Args: []any{id, now, now, s.Tenant, dataset}},
		rq.Stmt{SQL: "DELETE FROM saga_dataset_write WHERE tenant_id = ? AND created_at < ?" +
			" AND NOT EXISTS (SELECT 1 FROM saga_request_key WHERE made = saga_dataset_write.id)",
			Args: []any{s.Tenant, now - writeKept.Milliseconds()}})
	if err != nil {
		return ItemWrite{}, err
	}
	return s.write(ctx, dataset, id, false)
}

func (s *Datasets) write(ctx context.Context, dataset, id string, again bool) (ItemWrite, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT version, created_at FROM saga_dataset_write WHERE tenant_id = ? AND dataset = ? AND id = ?",
		Args: []any{s.Tenant, dataset, id}})
	if err != nil {
		return ItemWrite{}, err
	}
	if !rows.Next() {
		return ItemWrite{}, ErrNone
	}
	w, made := ItemWrite{ID: id, Again: again}, int64(0)
	err = rows.Scan(&w.Version, &made)
	w.At = time.UnixMilli(made).UTC()
	return w, err
}

// Counted writes how many items a version has, unless a later version has come.
func (s *Datasets) Counted(ctx context.Context, id string, version, items int64) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_dataset SET items = ? WHERE tenant_id = ? AND id = ? AND item_version = ?", Args: []any{items, s.Tenant, id, version}})
	return err
}
