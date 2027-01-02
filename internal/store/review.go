package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/saga/internal/domain"
)

const (
	// MostQueues is the most review queues an installation has.
	MostQueues = 100
	// MostOpen is with how many open items a queue is not filled any more.
	MostOpen = 10_000
	// ClaimLife is how long an item is one reviewer's.
	ClaimLife = 15 * time.Minute
)

// The states of an item of a review queue.
const (
	Open    = "open"
	Done    = "done"
	Skipped = "skipped"
)

var (
	// ErrNoConfig says that a config that is named is not there.
	ErrNoConfig = errors.New("store: no such score config")
	// ErrNotYours says that an item is closed, or no longer this reviewer's.
	ErrNotYours = errors.New("store: the item is not this reviewer's")
)

// ReviewQueue is a row of saga_review_queue. Position is up to when traces were looked at.
type ReviewQueue struct {
	ID, Name string
	Configs  []string
	Filter   domain.Filter
	Sample   int
	Enabled  bool
	Version  int64
}

// Items counts the items of a queue by their state.
type Items struct {
	Open    int64 `json:"open"`
	Done    int64 `json:"done"`
	Skipped int64 `json:"skipped"`
}

// ReviewItem is a row of saga_review_item: a trace, or one span of it, that somebody is to score.
type ReviewItem struct {
	ID, Queue, Trace, Span, State string
	Assignee, DoneBy              *string
	ClaimedAt, DoneAt             *int64
}

// Reviews reads and writes the review queues and their items.
type Reviews struct {
	DB     *rq.DB
	Tenant string
	Clock  clock.Clock
}

func (s *Reviews) read(ctx context.Context, where string, args ...any) ([]ReviewQueue, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, name, configs, filter, sample_percent, enabled, version FROM saga_review_queue" +
		" WHERE tenant_id = ?" + where + " ORDER BY name", Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	out := []ReviewQueue{}
	for rows.Next() {
		var q ReviewQueue
		var configs, filter string
		var sample, enabled int64
		if err := rows.Scan(&q.ID, &q.Name, &configs, &filter, &sample, &enabled, &q.Version); err != nil {
			return nil, err
		}
		if err := errors.Join(json.Unmarshal([]byte(configs), &q.Configs), json.Unmarshal([]byte(filter), &q.Filter)); err != nil {
			return nil, errors.New("store: a review queue cannot be read")
		}
		q.Sample, q.Enabled = int(sample), enabled != 0
		out = append(out, q)
	}
	return out, nil
}

// List gives every queue by its name.
func (s *Reviews) List(ctx context.Context) ([]ReviewQueue, error) { return s.read(ctx, "") }

// Get gives one queue, or ErrNone.
func (s *Reviews) Get(ctx context.Context, id string) (ReviewQueue, error) {
	list, err := s.read(ctx, " AND id = ?", id)
	if err != nil {
		return ReviewQueue{}, err
	}
	if len(list) == 0 {
		return ReviewQueue{}, ErrNone
	}
	return list[0], nil
}

// Counts gives the numbers of items of each queue. id "" is all queues.
func (s *Reviews) Counts(ctx context.Context, id string) (map[string]Items, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT queue, sum(state = 'open'), sum(state = 'done'), sum(state = 'skipped')" +
		" FROM saga_review_item WHERE tenant_id = ? AND (? = '' OR queue = ?) GROUP BY queue", Args: []any{s.Tenant, id, id}})
	if err != nil {
		return nil, err
	}
	out := map[string]Items{}
	for rows.Next() {
		var queue string
		var n Items
		if err := rows.Scan(&queue, &n.Open, &n.Done, &n.Skipped); err != nil {
			return nil, err
		}
		out[queue] = n
	}
	return out, nil
}

// configsThere is the condition that every id of a list of different ids is a config, as part of a write.
const configsThere = "(SELECT count(*) FROM saga_score_config WHERE tenant_id = ? AND id IN (SELECT value FROM json_each(?))) = ?"

func (s *Reviews) configs(ctx context.Context, list []string) error {
	var n int64
	err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT " + configsThere, Args: []any{s.Tenant, words(list), len(list)}}, &n)
	if err == nil && n == 0 {
		return ErrNoConfig
	}
	return err
}

// Create writes a new queue and gives it with its id. It is filled with what is written from now on.
func (s *Reviews) Create(ctx context.Context, q ReviewQueue) (ReviewQueue, error) {
	q.ID = ids.New("rvq")
	now := s.Clock.Now().UnixMilli()
	err := makesRow(ctx, s.DB, "saga_review_queue", q.ID, rq.Stmt{SQL: "INSERT INTO saga_review_queue (id, name, configs, filter, sample_percent, enabled, position, tenant_id, created_at, updated_at)" +
		" SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE " + configsThere + " AND (SELECT count(*) FROM saga_review_queue WHERE tenant_id = ?) < ? ON CONFLICT DO NOTHING",
		Args: []any{q.ID, q.Name, words(q.Configs), asText(q.Filter), q.Sample, q.Enabled, now, s.Tenant, now, now,
			s.Tenant, words(q.Configs), len(q.Configs), s.Tenant, MostQueues}})
	if err != nil {
		return ReviewQueue{}, err
	}
	made, err := s.Get(ctx, q.ID)
	if errors.Is(err, ErrNone) {
		if err := s.configs(ctx, q.Configs); err != nil {
			return ReviewQueue{}, err
		}
		err = notMade(ctx, s.DB, s.Tenant, "saga_review_queue", q.Name)
	}
	return made, err
}

// Change alters a queue that is at the given version. One that is switched on begins with what is written from then on.
func (s *Reviews) Change(ctx context.Context, id string, version int64, edit func(*ReviewQueue) error) (ReviewQueue, error) {
	q, err := s.Get(ctx, id)
	if err != nil {
		return q, err
	}
	if q.Version != version {
		return ReviewQueue{}, conflict(q.Version)
	}
	if err := edit(&q); err != nil {
		return ReviewQueue{}, err
	}
	if err := s.configs(ctx, q.Configs); err != nil {
		return ReviewQueue{}, err
	}
	q.Version = version + 1
	now := s.Clock.Now().UnixMilli()
	res, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_review_queue SET name = ?, configs = ?, filter = ?, sample_percent = ?," +
		" position = CASE WHEN enabled = 0 AND ? = 1 THEN ? ELSE position END, enabled = ?, updated_at = ?, version = version + 1" +
		" WHERE tenant_id = ? AND id = ? AND version = ? AND " + configsThere,
		Args: []any{q.Name, words(q.Configs), asText(q.Filter), q.Sample, q.Enabled, now, q.Enabled, now, s.Tenant, id, version,
			s.Tenant, words(q.Configs), len(q.Configs)}})
	return changed(res, err, q, func() (ReviewQueue, int64, error) {
		now, err := s.Get(ctx, id)
		return now, now.Version, err
	})
}

// Delete removes a queue with its items. The scores that were given stay.
func (s *Reviews) Delete(ctx context.Context, id string) error {
	if _, err := s.Get(ctx, id); err != nil {
		return err
	}
	if err := forget(ctx, s.DB, s.Clock, id); err != nil {
		return err
	}
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM saga_review_item WHERE tenant_id = ? AND queue = ?", Args: []any{s.Tenant, id}},
		rq.Stmt{SQL: "DELETE FROM saga_review_queue WHERE tenant_id = ? AND id = ?", Args: []any{s.Tenant, id}})
	return err
}

// Position gives up to when the traces were looked at for an enabled queue. due is false when it is not to be filled now.
func (s *Reviews) Position(ctx context.Context, id string) (position time.Time, due bool, err error) {
	var at, open int64
	err = s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT position, (SELECT count(*) FROM saga_review_item WHERE tenant_id = ? AND queue = ? AND state = 'open')" +
		" FROM saga_review_queue WHERE tenant_id = ? AND id = ? AND enabled = 1", Args: []any{s.Tenant, id, s.Tenant, id}}, &at, &open)
	return time.UnixMilli(at).UTC(), open < MostOpen, err
}

// Fill puts traces into a queue and moves its position on, in one transaction. A trace that is there already, open or
// closed, is passed over. When the queue was changed since it was read, nothing is written.
func (s *Reviews) Fill(ctx context.Context, q ReviewQueue, traces []string, position time.Time) error {
	now := s.Clock.Now().UnixMilli()
	list := make([][2]string, len(traces))
	for i, trace := range traces {
		list[i] = [2]string{ids.New("rvi"), trace}
	}
	same := " EXISTS (SELECT 1 FROM saga_review_queue WHERE tenant_id = ? AND id = ? AND version = ? AND enabled = 1)"
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT OR IGNORE INTO saga_review_item (id, queue, trace, state, tenant_id, created_at, updated_at)" +
		" SELECT value ->> 0, ?, value ->> 1, 'open', ?, ?, ? FROM json_each(?) WHERE" + same,
		Args: []any{q.ID, s.Tenant, now, now, asText(list), s.Tenant, q.ID, q.Version}},
		rq.Stmt{SQL: "UPDATE saga_review_queue SET position = max(position, ?) WHERE tenant_id = ? AND id = ? AND version = ? AND enabled = 1",
			Args: []any{position.UnixMilli(), s.Tenant, q.ID, q.Version}})
	return err
}

func (s *Reviews) items(ctx context.Context, where string, args ...any) ([]ReviewItem, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, queue, trace, span, state, assignee, claimed_at, done_by, done_at FROM saga_review_item" +
		" WHERE tenant_id = ?" + where + " ORDER BY id LIMIT 1", Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	var out []ReviewItem
	for rows.Next() {
		var i ReviewItem
		if err := rows.Scan(&i.ID, &i.Queue, &i.Trace, &i.Span, &i.State, &i.Assignee, &i.ClaimedAt, &i.DoneBy, &i.DoneAt); err != nil {
			return nil, err
		}
		out = append(out, i)
	}
	return out, nil
}

// Add puts a trace, or one span of it, into a queue, and gives the item that is there when there is one already.
func (s *Reviews) Add(ctx context.Context, queue, trace, span string) (ReviewItem, error) {
	now := s.Clock.Now().UnixMilli()
	if _, err := s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT OR IGNORE INTO saga_review_item (id, queue, trace, span, state, tenant_id, created_at, updated_at)" +
		" SELECT ?, id, ?, ?, 'open', ?, ?, ? FROM saga_review_queue WHERE tenant_id = ? AND id = ?",
		Args: []any{ids.New("rvi"), trace, span, s.Tenant, now, now, s.Tenant, queue}}); err != nil {
		return ReviewItem{}, err
	}
	list, err := s.items(ctx, " AND queue = ? AND trace = ? AND span = ?", queue, trace, span)
	if err == nil && len(list) == 0 {
		return ReviewItem{}, ErrNone
	}
	if err != nil {
		return ReviewItem{}, err
	}
	return list[0], nil
}

// Next gives this reviewer an open item that is nobody else's, for ClaimLife from now: the one they have already, or else
// the oldest. found is false when there is none. The choice and the claim are one statement, so no two have the same.
func (s *Reviews) Next(ctx context.Context, queue, reviewer string) (item ReviewItem, found bool, err error) {
	now := s.Clock.Now()
	if _, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_review_item SET assignee = ?, claimed_at = ?, updated_at = ? WHERE tenant_id = ? AND id =" +
		" (SELECT id FROM saga_review_item WHERE tenant_id = ? AND queue = ? AND state = 'open' AND (assignee IS NULL OR assignee = ? OR claimed_at < ?)" +
		" ORDER BY assignee IS ? DESC, id LIMIT 1)",
		Args: []any{reviewer, now.UnixMilli(), now.UnixMilli(), s.Tenant, s.Tenant, queue, reviewer, now.Add(-ClaimLife).UnixMilli(), reviewer}}); err != nil {
		return ReviewItem{}, false, err
	}
	list, err := s.items(ctx, " AND queue = ? AND state = 'open' AND assignee = ?", queue, reviewer)
	if err != nil || len(list) == 0 {
		return ReviewItem{}, false, err
	}
	return list[0], true, nil
}

// Item gives an open item that is this reviewer's and makes it theirs for ClaimLife more, or ErrNotYours. ErrNone says
// that the queue has no such item.
func (s *Reviews) Item(ctx context.Context, queue, id, reviewer string) (ReviewItem, error) {
	now := s.Clock.Now().UnixMilli()
	if _, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_review_item SET claimed_at = ?, updated_at = ? WHERE tenant_id = ? AND queue = ? AND id = ?" +
		" AND state = 'open' AND assignee = ?", Args: []any{now, now, s.Tenant, queue, id, reviewer}}); err != nil {
		return ReviewItem{}, err
	}
	list, err := s.items(ctx, " AND queue = ? AND id = ?", queue, id)
	switch {
	case err != nil:
		return ReviewItem{}, err
	case len(list) == 0:
		return ReviewItem{}, ErrNone
	case list[0].State != Open || list[0].Assignee == nil || *list[0].Assignee != reviewer:
		return ReviewItem{}, ErrNotYours
	}
	return list[0], nil
}

// Close ends an item of this reviewer as done or skipped, or gives ErrNotYours.
func (s *Reviews) Close(ctx context.Context, id, reviewer, state string) error {
	now := s.Clock.Now().UnixMilli()
	if _, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_review_item SET state = ?, done_by = ?, done_at = ?, updated_at = ?" +
		" WHERE tenant_id = ? AND id = ? AND state = 'open' AND assignee = ?", Args: []any{state, reviewer, now, now, s.Tenant, id, reviewer}}); err != nil {
		return err
	}
	list, err := s.items(ctx, " AND id = ?", id)
	if err == nil && (len(list) == 0 || list[0].State != state || list[0].DoneBy == nil || *list[0].DoneBy != reviewer) {
		return ErrNotYours
	}
	return err
}
