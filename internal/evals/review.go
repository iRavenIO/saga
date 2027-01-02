package evals

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/once"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/ingest"
	"github.com/iRavenIO/saga/internal/store"
)

const (
	mostQueueConfigs = 10
	// settled is how long after it was last written a trace is taken as complete.
	settled = 3 * time.Minute
	// fillAtOnce is how many traces one round puts into a queue. The next round goes on.
	fillAtOnce = 1000
	// goneAtOnce is how many items without a trace one request passes over.
	goneAtOnce = 100
)

type reviewQueue struct {
	ID      string        `json:"id"`
	Name    string        `json:"name"`
	Configs []string      `json:"configs"`
	Filter  domain.Filter `json:"filter"`
	Sample  int           `json:"sample_percent"`
	Enabled bool          `json:"enabled"`
	Items   store.Items   `json:"items"`
	Version int64         `json:"version"`
}

type queueFields struct {
	Name    *string         `json:"name"`
	Configs *[]string       `json:"configs"`
	Filter  json.RawMessage `json:"filter"`
	Sample  *int            `json:"sample_percent"`
	Enabled *bool           `json:"enabled"`
}

type patchQueue struct {
	Version *int64 `json:"version"`
	queueFields
}

type reviewItem struct {
	ID           string     `json:"id"`
	Queue        string     `json:"queue"`
	Trace        string     `json:"trace"`
	Span         string     `json:"span"`
	State        string     `json:"state"`
	Assignee     *string    `json:"assignee"`
	ClaimedUntil *time.Time `json:"claimed_until"`
	DoneBy       *string    `json:"done_by"`
	DoneAt       *time.Time `json:"done_at"`
}

func moment(ms *int64, more time.Duration) *time.Time {
	if ms == nil {
		return nil
	}
	t := time.UnixMilli(*ms).Add(more).UTC()
	return &t
}

func showItem(i store.ReviewItem) reviewItem {
	return reviewItem{i.ID, i.Queue, i.Trace, i.Span, i.State, i.Assignee, moment(i.ClaimedAt, store.ClaimLife), i.DoneBy, moment(i.DoneAt, 0)}
}

func showQueue(q store.ReviewQueue, n store.Items) reviewQueue {
	return reviewQueue{q.ID, q.Name, q.Configs, q.Filter, q.Sample, q.Enabled, n, q.Version}
}

func (in queueFields) apply(q *store.ReviewQueue) error {
	set(&q.Name, in.Name)
	set(&q.Configs, in.Configs)
	set(&q.Sample, in.Sample)
	set(&q.Enabled, in.Enabled)
	if err := standing(in.Filter, &q.Filter); err != nil {
		return err
	}
	if !okName(q.Name, mostName) {
		return httpx.Invalid("name")
	}
	if len(q.Configs) == 0 || len(q.Configs) > mostQueueConfigs {
		return httpx.Invalid("configs")
	}
	for i, id := range q.Configs {
		if !ids.Valid(id, "scc") || slices.Contains(q.Configs[:i], id) {
			return httpx.Invalid("configs")
		}
	}
	return sample(q.Sample)
}

func queueFault(err error) error {
	if errors.Is(err, store.ErrNoConfig) {
		return broken("configs", "unknown")
	}
	return fault(err, "review_queues")
}

func (h *Handlers) listQueues(w http.ResponseWriter, r *http.Request) error {
	list, err := h.Reviews.List(r.Context())
	if err != nil {
		return fault(err, "")
	}
	counts, err := h.Reviews.Counts(r.Context(), "")
	if err != nil {
		return fault(err, "")
	}
	out := make([]reviewQueue, len(list))
	for i, q := range list {
		out[i] = showQueue(q, counts[q.ID])
	}
	return onePage(w, "review_queues", out)
}

func (h *Handlers) answerQueue(w http.ResponseWriter, r *http.Request, status int, q store.ReviewQueue) error {
	counts, err := h.Reviews.Counts(r.Context(), q.ID)
	if err != nil {
		return fault(err, "")
	}
	return httpx.JSON(w, status, showQueue(q, counts[q.ID]))
}

func (h *Handlers) getQueue(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r, "id", "rvq")
	if err != nil {
		return err
	}
	q, err := h.Reviews.Get(r.Context(), id)
	if err != nil {
		return fault(err, "")
	}
	return h.answerQueue(w, r, http.StatusOK, q)
}

func (h *Handlers) createQueue(w http.ResponseWriter, r *http.Request) error {
	if id, ok := once.Found(r.Context()); ok {
		q, err := h.Reviews.Get(r.Context(), id)
		if err != nil {
			return queueFault(err)
		}
		return h.answerQueue(w, r, http.StatusCreated, q)
	}
	var in queueFields
	if err := decode(r, &in); err != nil {
		return err
	}
	q := store.ReviewQueue{Sample: 100, Enabled: true}
	if err := in.apply(&q); err != nil {
		return err
	}
	q, err := h.Reviews.Create(r.Context(), q)
	if err != nil {
		return queueFault(err)
	}
	return httpx.JSON(w, http.StatusCreated, showQueue(q, store.Items{}))
}

func (h *Handlers) changeQueue(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r, "id", "rvq")
	if err != nil {
		return err
	}
	var in patchQueue
	if err := decode(r, &in); err != nil {
		return err
	}
	if in.Version == nil {
		return httpx.Invalid("version")
	}
	q, err := h.Reviews.Change(r.Context(), id, *in.Version, in.apply)
	if err != nil {
		return queueFault(err)
	}
	return h.answerQueue(w, r, http.StatusOK, q)
}

func (h *Handlers) deleteQueue(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r, "id", "rvq")
	if err != nil {
		return err
	}
	if err := h.Reviews.Delete(r.Context(), id); err != nil {
		return fault(err, "")
	}
	return httpx.NoContent(w)
}

// reviewer gives the person who reviews, and refuses everybody who may not both read content and write scores. The route
// has asked for saga.scores.write alone. An item is one person's for a time, so a key, which is nobody, reviews nothing.
func reviewer(r *http.Request) (string, error) {
	c := credential.From(r.Context())
	if c.Kind != credential.User || c.App || c.User == "" {
		return "", errs.New("forbidden")
	}
	for _, permission := range []string{writeScores, readContent} {
		if err := also(r, permission); err != nil {
			return "", err
		}
	}
	return c.User, nil
}

func (h *Handlers) addItem(w http.ResponseWriter, r *http.Request) error {
	if _, err := reviewer(r); err != nil {
		return err
	}
	id, err := pathID(r, "id", "rvq")
	if err != nil {
		return err
	}
	var in struct {
		Trace string `json:"trace"`
		Span  string `json:"span"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	there := domain.ValidID(in.Trace) && (in.Span == "" || domain.ValidID(in.Span))
	if there {
		if there, err = h.Traces.Has(r.Context(), in.Trace, in.Span); err != nil {
			return err
		}
	}
	if !there {
		return errs.New("trace_not_found")
	}
	item, err := h.Reviews.Add(r.Context(), id, in.Trace, in.Span)
	if err != nil {
		return fault(err, "")
	}
	return httpx.JSON(w, http.StatusCreated, showItem(item))
}

// nextItem gives a reviewer an item that nobody else has, with the trace and its content.
func (h *Handlers) nextItem(w http.ResponseWriter, r *http.Request) error {
	who, err := reviewer(r)
	if err != nil {
		return err
	}
	id, err := pathID(r, "id", "rvq")
	if err != nil {
		return err
	}
	if _, err := h.Reviews.Get(r.Context(), id); err != nil {
		return fault(err, "")
	}
	w.Header().Set("Cache-Control", "private, no-store")
	for range goneAtOnce {
		item, found, err := h.Reviews.Next(r.Context(), id, who)
		if err != nil {
			return fault(err, "")
		}
		if !found {
			return httpx.NoContent(w)
		}
		tree, err := h.Traces.Trace(r.Context(), item.Trace, "", true)
		if err != nil {
			return err
		}
		if tree != nil {
			if tree.Said() {
				h.Record.Open(r.Context(), credential.From(r.Context()), item.Trace)
			}
			return httpx.JSON(w, http.StatusOK, map[string]any{"item": showItem(item), "body": tree})
		}
		// The trace has ended since it was put here.
		if err := h.Reviews.Close(r.Context(), item.ID, who, store.Skipped); err != nil && !errors.Is(err, store.ErrNotYours) {
			return fault(err, "")
		}
	}
	return httpx.NoContent(w)
}

func (h *Handlers) claimed(r *http.Request) (item store.ReviewItem, who string, err error) {
	if who, err = reviewer(r); err != nil {
		return item, "", err
	}
	queue, err := pathID(r, "id", "rvq")
	if err != nil {
		return item, "", err
	}
	id, err := pathID(r, "item", "rvi")
	if err != nil {
		return item, "", err
	}
	item, err = h.Reviews.Item(r.Context(), queue, id, who)
	return item, who, fault(err, "")
}

// finishItem writes the scores of a reviewer and closes the item. The scores name the trace of the item, whatever the body
// says, and only configs of the queue. They are written first: a request that fails between the two is sent again and
// writes the same scores.
func (h *Handlers) finishItem(w http.ResponseWriter, r *http.Request) error {
	item, who, err := h.claimed(r)
	if err != nil {
		return err
	}
	var in struct {
		Scores []struct {
			Config  string          `json:"config"`
			Value   json.RawMessage `json:"value"`
			Comment string          `json:"comment"`
		} `json:"scores"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	q, err := h.Reviews.Get(r.Context(), item.Queue)
	if err != nil {
		return fault(err, "")
	}
	if len(in.Scores) == 0 || len(in.Scores) > len(q.Configs) {
		return httpx.Invalid("scores")
	}
	given := make([]ingest.Given, len(in.Scores))
	for i, s := range in.Scores {
		if !slices.Contains(q.Configs, s.Config) {
			return errs.New("invalid_request", map[string]any{"index": i, "field": "config", "rule": "queue"})
		}
		given[i] = ingest.Given{Trace: item.Trace, Span: item.Span, Config: s.Config, Value: s.Value, Comment: s.Comment}
	}
	written, err := h.Give(r.Context(), ingest.By{Source: "review", Author: who}, given)
	if err != nil {
		return err
	}
	if err := h.Reviews.Close(r.Context(), item.ID, who, store.Done); err != nil {
		return fault(err, "")
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"ids": written})
}

func (h *Handlers) skipItem(w http.ResponseWriter, r *http.Request) error {
	item, who, err := h.claimed(r)
	if err != nil {
		return err
	}
	if err := h.Reviews.Close(r.Context(), item.ID, who, store.Skipped); err != nil {
		return fault(err, "")
	}
	return httpx.NoContent(w)
}

// FillQueues puts the traces that were written since the last round into the queues that ask for them. A round that is
// done twice fills no trace twice.
func (h *Handlers) FillQueues(ctx context.Context) error {
	list, err := h.Reviews.List(ctx)
	if err != nil {
		return err
	}
	to := h.Clock.Now().Add(-settled).Truncate(time.Millisecond)
	for _, q := range list {
		if !q.Enabled || q.Sample == 0 {
			continue
		}
		position, due, err := h.Reviews.Position(ctx, q.ID)
		if errs.Is(err, "not_found") || err == nil && (!due || !position.Before(to)) {
			continue
		}
		if err != nil {
			return err
		}
		traces, upTo, err := h.Traces.Fresh(ctx, q.Filter, position, to, q.Sample, fillAtOnce)
		if err != nil {
			// One filter that the store cannot answer does not keep the others waiting.
			logx.Event(ctx, "review_queue.not_filled", logx.ID(q.ID), logx.ErrorKind("trace_store"))
			continue
		}
		if err := h.Reviews.Fill(ctx, q, traces, upTo); err != nil {
			return err
		}
	}
	return nil
}
