// Package evals holds the routes and the work of the evals service: score configs, review queues, prompts, datasets,
// judges and experiments.
package evals

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/ingest"
	"github.com/iRavenIO/saga/internal/ledger"
	"github.com/iRavenIO/saga/internal/opened"
	"github.com/iRavenIO/saga/internal/store"
)

const (
	read  = "saga.config.read"
	write = "saga.evals.write"
	// run opens what an experiment needs to be made and run, and nothing that changes a prompt, a judge or what is there.
	run         = "saga.experiments.run"
	readTraces  = "saga.traces.read"
	readContent = "saga.content.read"
	// readRows opens the items of a dataset and the rows of an experiment, and no trace.
	readRows    = "saga.evals.content"
	writeScores = "saga.scores.write"
	export      = "saga.export"

	// exported is published for each file of content that leaves.
	exported = "odin.saga.export.made"

	mostName        = 200
	mostDescription = 2000
	mostFilter      = 8 << 10
)

// Handlers holds what the routes and the work need.
type Handlers struct {
	Tenant      string
	Clock       clock.Clock
	Configs     *store.ScoreConfigs
	Reviews     *store.Reviews
	Prompts     *store.Prompts
	Datasets    *store.Datasets
	Judges      *store.Judges
	Experiments *store.Experiments
	// Traces reads the trace store, and Write gives the connection that writes to it.
	Traces *chq.Reader
	Write  func(ctx context.Context) (chq.Spans, error)
	// Give writes scores by the rules of the route of scores.
	Give func(ctx context.Context, by ingest.By, given []ingest.Given) ([]string, error)
	// Cache holds the published prompts, the locks of the work and what is known of the ceiling.
	Cache  cache.Client
	Events queue.Publisher
	// Ledger is told of each judge and each prompt that changes.
	Ledger ledger.Ledger
	// Record takes who gets the content of a trace of somebody else.
	Record *opened.Record
	// Kept says whether any content is kept.
	Kept   func() bool
	Huginn *Huginn
	// On tells whether Huginn is part of the installation. Without it judges and experiments are off.
	On func(ctx context.Context) (bool, error)
	// OutsideTag gives saga.evals.outside_tag.
	OutsideTag func() string
	// Parallel gives saga.evals.parallel.
	Parallel func() int
	// RowWait is the first wait before a row of an experiment is sent again, and a second when it is 0.
	RowWait time.Duration

	// Judged counts the scores that judges gave, and Unjudged the answers of judges that could not be used.
	Judged, Unjudged atomic.Int64
	work             work
}

// Register adds the routes, each with its permission. None of them has AllowUser, so a member's role opens them, or
// a key of the installation that holds the permission as a scope: no application with a user's token and no user's own key
// comes in. A second permission is asked for by the handler.
func (h *Handlers) Register(rt *authz.Router) {
	need := func(p string) authz.Rule { return authz.Rule{Permission: p} }
	running := authz.Rule{Permission: write, Or: run}
	rt.Handle("GET /saga/v1/score-configs", h.listConfigs, need(read))
	rt.Handle("GET /saga/v1/score-configs/{id}", h.getConfig, need(read))
	rt.Handle("POST /saga/v1/score-configs", h.createConfig, need(write), httpx.Idempotent())
	rt.Handle("PATCH /saga/v1/score-configs/{id}", h.changeConfig, need(write))
	rt.Handle("DELETE /saga/v1/score-configs/{id}", h.deleteConfig, need(write))

	rt.Handle("GET /saga/v1/review-queues", h.listQueues, need(read))
	rt.Handle("GET /saga/v1/review-queues/{id}", h.getQueue, need(read))
	rt.Handle("POST /saga/v1/review-queues", h.createQueue, need(write), httpx.Idempotent())
	rt.Handle("PATCH /saga/v1/review-queues/{id}", h.changeQueue, need(write))
	rt.Handle("DELETE /saga/v1/review-queues/{id}", h.deleteQueue, need(write))
	// Never Idempotent: that would keep the answer of next, which holds content. The handlers ask for saga.content.read too.
	rt.Handle("POST /saga/v1/review-queues/{id}/items", h.addItem, need(writeScores))
	rt.Handle("POST /saga/v1/review-queues/{id}/next", h.nextItem, need(writeScores))
	rt.Handle("POST /saga/v1/review-queues/{id}/items/{item}/done", h.finishItem, need(writeScores))
	rt.Handle("POST /saga/v1/review-queues/{id}/items/{item}/skip", h.skipItem, need(writeScores))

	rt.Handle("GET /saga/v1/admin/prompts", h.listPrompts, need(read))
	rt.Handle("POST /saga/v1/admin/prompts", h.createPrompt, need(write), httpx.Idempotent())
	rt.Handle("GET /saga/v1/admin/prompts/{name}", h.getPrompt, need(read))
	rt.Handle("POST /saga/v1/admin/prompts/{name}/versions", h.addVersion, need(write), httpx.Idempotent())
	rt.Handle("PUT /saga/v1/admin/prompts/{name}/labels/{label}", h.setLabel, need(write))
	rt.Handle("DELETE /saga/v1/admin/prompts/{name}/labels/{label}", h.dropLabel, need(write))
	rt.Handle("GET /saga/v1/admin/prompts/{name}/compare", h.comparePrompt, need(read))

	rt.Handle("GET /saga/v1/datasets", h.listDatasets, need(read))
	rt.Handle("GET /saga/v1/datasets/{id}", h.getDataset, need(read))
	rt.Handle("POST /saga/v1/datasets", h.createDataset, running, httpx.Idempotent())
	rt.Handle("PATCH /saga/v1/datasets/{id}", h.changeDataset, need(write))
	rt.Handle("DELETE /saga/v1/datasets/{id}", h.deleteDataset, need(write))
	rt.Handle("GET /saga/v1/datasets/{id}/items", h.listItems, authz.Rule{Permission: readContent, Or: readRows})
	rt.Handle("POST /saga/v1/datasets/{id}/items", h.addItems, running, httpx.Body(mostItemBytes), httpx.Idempotent())
	rt.Handle("DELETE /saga/v1/datasets/{id}/items/{item}", h.removeItem, need(write))
	rt.Handle("POST /saga/v1/datasets/{id}/items/from-traces", h.addSpans, need(write), httpx.Idempotent())
	rt.Handle("GET /saga/v1/datasets/{id}/export", h.exportItems, need(export))

	rt.Handle("GET /saga/v1/judges", h.withHuginn(h.listJudges), need(read))
	rt.Handle("GET /saga/v1/judges/{id}", h.withHuginn(h.getJudge), need(read))
	rt.Handle("POST /saga/v1/judges", h.withHuginn(h.createJudge), need(write), httpx.Idempotent())
	rt.Handle("PATCH /saga/v1/judges/{id}", h.withHuginn(h.changeJudge), need(write))
	rt.Handle("DELETE /saga/v1/judges/{id}", h.withHuginn(h.deleteJudge), need(write))
	// Never Idempotent: the reason can quote the content.
	rt.Handle("POST /saga/v1/judges/{id}/try", h.withHuginn(h.tryJudge), need(write), httpx.Rate("judge_try", 30))

	rt.Handle("GET /saga/v1/experiments", h.withHuginn(h.listExperiments), need(read))
	rt.Handle("GET /saga/v1/experiments/compare", h.withHuginn(h.compareExperiments), need(read))
	rt.Handle("GET /saga/v1/experiments/{id}", h.withHuginn(h.getExperiment), authz.Rule{Permission: read, Or: readRows})
	rt.Handle("POST /saga/v1/experiments", h.withHuginn(h.createExperiment), running, httpx.Idempotent())
	rt.Handle("POST /saga/v1/experiments/{id}/stop", h.withHuginn(h.stopExperiment), running)
	rt.Handle("POST /saga/v1/experiments/{id}/continue", h.withHuginn(h.continueExperiment), running)
	rt.Handle("DELETE /saga/v1/experiments/{id}", h.withHuginn(h.deleteExperiment), need(write))
}

// holds tells whether the caller has a permission beside the one of the route.
func holds(r *http.Request, permission string) bool {
	return authz.Rule{Permission: permission}.Decide(credential.From(r.Context())) == nil
}

// also refuses a caller who lacks a second permission.
func also(r *http.Request, permission string) error {
	return authz.Rule{Permission: permission}.Decide(credential.From(r.Context()))
}

// maker is who made something: a person, or a key that acts for nobody.
func maker(r *http.Request) string {
	c := credential.From(r.Context())
	if c.User != "" {
		return c.User
	}
	return c.Key
}

// doer is a caller as an event names them.
func doer(r *http.Request) queue.Actor {
	c := credential.From(r.Context())
	if c.Kind == credential.Key {
		return queue.Actor{Kind: c.Kind, ID: c.Key}
	}
	return queue.Actor{Kind: c.Kind, ID: c.User}
}

// withHuginn hides a route while Huginn is off, as if it were not there. When that cannot be known, nothing is done.
func (h *Handlers) withHuginn(next httpx.HandlerFunc) httpx.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) error {
		if on, err := h.On(r.Context()); err != nil {
			return err
		} else if !on {
			return errs.New("not_found")
		}
		return next(w, r)
	}
}

func decode(r *http.Request, v any) error {
	err := httpx.Decode(r, v, httpx.MaxBody)
	var e *errs.Error
	if errors.As(err, &e) {
		// The name of an unknown field is the caller's own text, and is not said back.
		if _, tooLarge := e.Details["max_bytes"]; !tooLarge {
			return errs.New(e.Code)
		}
	}
	return err
}

func broken(field, rule string) error {
	return errs.New("invalid_request", map[string]any{"field": field, "rule": rule})
}

// fault turns what a store says into the answer. list is the name of the list that can be full.
func fault(err error, list string) error {
	var known *errs.Error
	var used *store.InUse
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrNone):
		return errs.New("not_found")
	case errors.Is(err, store.ErrFull):
		return httpx.Invalid(list)
	case errors.Is(err, store.ErrTaken):
		return broken("name", "taken")
	case errors.Is(err, store.ErrNoConfig):
		return broken("config", "unknown")
	case errors.Is(err, store.ErrNotYours):
		return errs.New("version_conflict")
	case errors.As(err, &used):
		return errs.New("in_use", map[string]any{"by": used.By, "id": used.ID})
	case errors.As(err, &known):
		return err
	}
	return errors.Join(errs.New("store_unavailable", map[string]any{"store": "small"}), err)
}

// traceFault is the answer when a write to the trace store fails. Its own words can hold values, so they go nowhere.
func traceFault(ctx context.Context, err error) error {
	if err == nil || errors.Is(err, context.Canceled) {
		return err
	}
	logx.Event(ctx, "evals.store_failed", logx.ErrorKind("trace_store"))
	return errs.New("store_unavailable", map[string]any{"store": "trace"})
}

// pathID reads an id with this prefix from the path.
func pathID(r *http.Request, name, prefix string) (string, error) {
	id := r.PathValue(name)
	if !ids.Valid(id, prefix) {
		return "", errs.New("not_found")
	}
	return id, nil
}

func okName(name string, most int) bool {
	return strings.TrimSpace(name) != "" && utf8.RuneCountInString(name) <= most && domain.OneLine(name) == name
}

func set[T any](to, from *T) {
	if from != nil {
		*to = *from
	}
}

// standing reads a filter that is asked again and again. A range has no sense there, and words of the content belong to
// the search.
func standing(raw json.RawMessage, into *domain.Filter) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var f domain.Filter
	d := json.NewDecoder(strings.NewReader(string(raw)))
	d.DisallowUnknownFields()
	if len(raw) > mostFilter || d.Decode(&f) != nil || f.Check() != "" {
		return httpx.Invalid("filter")
	}
	if !f.From.IsZero() || !f.To.IsZero() || f.Q != "" {
		return broken("filter", "standing")
	}
	*into = f
	return nil
}

func sample(percent int) error {
	if percent < 0 || percent > 100 {
		return httpx.Invalid("sample_percent")
	}
	return nil
}

func onePage(w http.ResponseWriter, name string, list any) error {
	return httpx.JSON(w, http.StatusOK, map[string]any{name: list, "next_cursor": nil})
}
