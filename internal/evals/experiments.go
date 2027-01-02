package evals

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/once"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
)

const (
	mostExperimentJudges = 10
	mostChecks           = 10
	mostCompared         = 5
	mostDiffering        = 500
	mostSystem           = 64 << 10
)

func number(n int64) string { return strconv.FormatInt(n, 10) }

// target is what an experiment calls, as a caller gives it and as an answer shows it.
type target struct {
	Name     string              `json:"name,omitempty"`
	Model    string              `json:"model,omitempty"`
	Provider string              `json:"provider,omitempty"`
	Prompt   *store.TargetPrompt `json:"prompt,omitempty"`
	System   *systemText         `json:"system,omitempty"`
	// SystemSHA256 is only in an answer. The text itself is in the answer about one experiment, for whoever may read content.
	SystemSHA256 string `json:"system_sha256,omitempty"`
	KeepTools    bool   `json:"keep_tools,omitempty"`
	AllItems     bool   `json:"all_items,omitempty"`
}

type systemText struct {
	Text string `json:"text"`
}

// skipped counts the items that an experiment left out, and says why.
type skipped struct {
	Items  int64  `json:"items"`
	Reason string `json:"reason"`
}

// longerChat is why an item is left out: its chat holds more than one question, so answers to an earlier system text too.
const longerChat = "longer_chat"

type experiment struct {
	ID             string             `json:"id"`
	Name           string             `json:"name"`
	Dataset        string             `json:"dataset"`
	DatasetVersion int64              `json:"dataset_version"`
	Target         target             `json:"target"`
	Settings       store.CallSettings `json:"settings"`
	Judges         []string           `json:"judges"`
	Checks         []store.Check      `json:"checks"`
	State          string             `json:"state"`
	Reason         string             `json:"reason"`
	Total          int64              `json:"total"`
	Done           int64              `json:"done"`
	Failed         int64              `json:"failed"`
	Skipped        *skipped           `json:"skipped,omitempty"`
	Parts          *domain.Parts      `json:"parts,omitempty"`
	HeldOut        bool               `json:"held_out"`
	LeftOut        int64              `json:"left_out"`
	MadeBy         string             `json:"made_by"`
	CreatedAt      time.Time          `json:"created_at"`
}

type experimentRow struct {
	Item    string      `json:"item"`
	Trace   *string     `json:"trace,omitempty"`
	Output  *string     `json:"output,omitempty"`
	Ms      uint32      `json:"ms"`
	Credits uint64      `json:"credits"`
	Error   string      `json:"error"`
	Scores  []chq.Value `json:"scores"`
	At      time.Time   `json:"at"`
}

// showExperiment is an experiment without the system text of its target.
func showExperiment(e store.Experiment) experiment {
	t := target{Name: e.Target.Name, Model: e.Target.Model, Provider: e.Target.Provider, Prompt: e.Target.Prompt,
		SystemSHA256: e.Target.SystemSHA256, KeepTools: e.Target.KeepTools, AllItems: e.Target.AllItems}
	var left *skipped
	if e.Skipped > 0 {
		left = &skipped{e.Skipped, longerChat}
	}
	return experiment{e.ID, e.Name, e.Dataset, e.DatasetVersion, t, e.Settings, append([]string{}, e.Judges...), append([]store.Check{}, e.Checks...), e.State, e.Reason, e.Total, e.Done, e.Failed, left,
		e.Parts, e.HeldOut, e.LeftOut, e.MadeBy, time.UnixMilli(e.CreatedAt).UTC()}
}

// showTo is an experiment with everything that this caller may read of it.
func showTo(r *http.Request, e store.Experiment) experiment {
	out := showExperiment(e)
	if e.Target.System != "" && holds(r, readContent) {
		out.Target.System = &systemText{e.Target.System}
	}
	return out
}

type place struct {
	T int64  `json:"t"`
	I string `json:"i"`
}

func (h *Handlers) listExperiments(w http.ResponseWriter, r *http.Request) error {
	page, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	var after place
	if page.Cursor != "" {
		if err := httpx.DecodeCursor(page.Cursor, &after); err != nil {
			return err
		}
		if !ids.Valid(after.I, "exp") {
			return httpx.Invalid("cursor")
		}
	}
	name := r.URL.Query().Get("name")
	if r.URL.Query().Has("name") && !okName(name, mostName) {
		return httpx.Invalid("name")
	}
	list, err := h.Experiments.List(r.Context(), name, after.T, after.I, page.Limit+1)
	if err != nil {
		return fault(err, "")
	}
	var more *string
	if len(list) > page.Limit {
		list = list[:page.Limit]
		last := list[len(list)-1]
		c := httpx.EncodeCursor(place{last.CreatedAt, last.ID})
		more = &c
	}
	out := make([]experiment, len(list))
	for i, e := range list {
		out[i] = showExperiment(e)
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"experiments": out, "next_cursor": more})
}

func (h *Handlers) experimentOf(r *http.Request) (store.Experiment, error) {
	id, err := pathID(r, "id", "exp")
	if err != nil {
		return store.Experiment{}, err
	}
	e, err := h.Experiments.Get(r.Context(), id)
	return e, fault(err, "")
}

func (h *Handlers) getExperiment(w http.ResponseWriter, r *http.Request) error {
	e, err := h.experimentOf(r)
	if err != nil {
		return err
	}
	if r.URL.Query().Get("rows") != "1" {
		w.Header().Set("Cache-Control", "private, no-store")
		return httpx.JSON(w, http.StatusOK, showTo(r, e))
	}
	// The rows are the traces of its calls. Who may read rows alone gets no trace with them.
	inTraces, inRows := holds(r, readTraces), holds(r, readRows)
	if !inTraces && !inRows {
		return errs.New("forbidden")
	}
	page, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	after, err := itemCursor(page.Cursor)
	if err != nil {
		return err
	}
	content := inRows || holds(r, readContent)
	rows, err := h.Traces.Rows(r.Context(), e.ID, after, page.Limit+1, content)
	if err != nil {
		return err
	}
	more := len(rows) > page.Limit
	if more {
		rows = rows[:page.Limit]
	}
	traces := make([]string, len(rows))
	for i, v := range rows {
		traces[i] = v.Trace
	}
	scores, err := h.Traces.Values(r.Context(), traces)
	if err != nil {
		return err
	}
	if content {
		// An output can repeat what its item was made from, so showing it is an opening of those traces.
		shown := make([]string, 0, len(rows))
		for _, v := range rows {
			if v.Output != "" {
				shown = append(shown, v.Item)
			}
		}
		from, err := h.Traces.FromTraces(r.Context(), e.Dataset, shown)
		if err != nil {
			return err
		}
		h.Record.Open(r.Context(), credential.From(r.Context()), from...)
	}
	out := make([]experimentRow, len(rows))
	for i, v := range rows {
		out[i] = experimentRow{Item: v.Item, Ms: v.Ms, Credits: v.Credits, Error: v.Error, Scores: append([]chq.Value{}, scores[v.Trace]...), At: v.At}
		if content {
			out[i].Output = &v.Output
		}
		if inTraces {
			out[i].Trace = &v.Trace
		}
	}
	shown := showTo(r, e)
	if !inTraces {
		shown.MadeBy = ""
	}
	w.Header().Set("Cache-Control", "private, no-store")
	return httpx.JSON(w, http.StatusOK, struct {
		experiment
		Rows []experimentRow `json:"rows"`
		Next *string         `json:"next_cursor"`
	}{shown, out, cursorAfter(more, func() string { return rows[len(rows)-1].Item })})
}

func (h *Handlers) createExperiment(w http.ResponseWriter, r *http.Request) error {
	if id, ok := once.Found(r.Context()); ok {
		e, err := h.Experiments.Get(r.Context(), id)
		if err != nil {
			return fault(err, "")
		}
		return httpx.JSON(w, http.StatusCreated, showExperiment(e))
	}
	var in struct {
		Name     string             `json:"name"`
		Dataset  string             `json:"dataset"`
		Target   target             `json:"target"`
		Settings store.CallSettings `json:"settings"`
		Judges   []string           `json:"judges"`
		Checks   []store.Check      `json:"checks"`
		Parts    *domain.Parts      `json:"parts"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	t, s := in.Target, in.Settings
	switch {
	case !okName(in.Name, mostName):
		return httpx.Invalid("name")
	case !ids.Valid(in.Dataset, "dts"):
		return httpx.Invalid("dataset")
	// Either a name, or a model of one provider.
	case (t.Name == "") == (t.Model == ""), (t.Model == "") != (t.Provider == ""):
		return httpx.Invalid("target")
	case !header(t.Name) || !header(t.Model) || !header(t.Provider):
		return httpx.Invalid("target")
	case s.Temperature != nil && (*s.Temperature < 0 || *s.Temperature > 2 || math.IsNaN(*s.Temperature)):
		return httpx.Invalid("temperature")
	case s.MaxTokens != nil && (*s.MaxTokens < 1 || *s.MaxTokens > 1_000_000):
		return httpx.Invalid("max_tokens")
	case !okSystem(t):
		return httpx.Invalid("target")
	case in.Parts != nil && !in.Parts.Valid():
		return httpx.Invalid("parts")
	case len(in.Judges) > mostExperimentJudges:
		return httpx.Invalid("judges")
	case len(in.Checks) > mostChecks:
		return httpx.Invalid("checks")
	}
	for i, id := range in.Judges {
		if !ids.Valid(id, "jdg") || slices.Contains(in.Judges[:i], id) {
			return httpx.Invalid("judges")
		}
		if _, err := h.Judges.Get(r.Context(), id); errors.Is(err, store.ErrNone) {
			return httpx.Invalid("judges")
		} else if err != nil {
			return fault(err, "")
		}
	}
	for i, c := range in.Checks {
		if c.Kind != store.HoldsExpected || !ids.Valid(c.Config, "scc") || slices.Contains(in.Checks[:i], c) {
			return httpx.Invalid("checks")
		}
		config, err := h.Configs.Get(r.Context(), c.Config)
		if err != nil && !errors.Is(err, store.ErrNone) {
			return fault(err, "")
		}
		if err != nil || config.Type != domain.ScoreBoolean {
			return httpx.Invalid("checks")
		}
	}
	if t.Prompt != nil {
		if !domain.ValidPromptName(t.Prompt.Name) {
			return errs.New("prompt_not_found")
		}
		p, err := h.Prompts.Get(r.Context(), t.Prompt.Name)
		if err == nil {
			_, err = h.Prompts.Version(r.Context(), p.ID, t.Prompt.Version)
		}
		if err != nil {
			return promptFault(err)
		}
	}
	if err := h.Huginn.HasKey(r.Context()); err != nil {
		return err
	}
	made := store.Target{Name: t.Name, Model: t.Model, Provider: t.Provider, Prompt: t.Prompt, KeepTools: t.KeepTools, AllItems: t.AllItems}
	if t.System != nil {
		sum := sha256.Sum256([]byte(t.System.Text))
		made.System, made.SystemSHA256 = t.System.Text, hex.EncodeToString(sum[:])
	}
	d, err := h.Datasets.Get(r.Context(), in.Dataset)
	if errors.Is(err, store.ErrNone) {
		return broken("dataset", "unknown")
	}
	if err != nil {
		return fault(err, "")
	}
	e, err := h.takes(r.Context(), d, store.Experiment{Name: in.Name, Dataset: in.Dataset, Target: made, Settings: s, Judges: in.Judges, Checks: in.Checks, Parts: in.Parts, MadeBy: maker(r)})
	if err != nil {
		return err
	}
	e, err = h.Experiments.Create(r.Context(), e, d.HeldOut)
	if errors.Is(err, store.ErrNone) {
		// Since it was read it was removed, or got other items or a held-out part.
		return errs.New("version_conflict")
	}
	if err != nil {
		return fault(err, "")
	}
	return httpx.JSON(w, http.StatusCreated, showExperiment(e))
}

// takes works out which items an experiment runs and how many they are. The run counts them again.
func (h *Handlers) takes(ctx context.Context, d store.Dataset, e store.Experiment) (store.Experiment, error) {
	left, err := h.Traces.Ungrouped(ctx, d.ID, d.ItemVersion)
	if err != nil {
		return e, err
	}
	if left > 0 {
		return e, errs.New("groups_not_ready")
	}
	e.DatasetVersion = d.ItemVersion
	if held := d.HeldOut; held != nil && e.Parts == nil {
		e.Leaves = held
		if e.LeftOut, _, err = h.Traces.CountItems(ctx, d.ID, d.ItemVersion, chq.Pick{In: held}); err != nil {
			return e, err
		}
	} else if held != nil {
		same, apart := e.Parts.Against(*held)
		if !same && !apart {
			return e, errs.New("held_out_mixed", map[string]any{"held_out": held})
		}
		e.HeldOut = same
	}
	e.Total, _, err = h.Traces.CountItems(ctx, d.ID, d.ItemVersion, chq.Pick{In: e.Parts, Out: e.Leaves})
	return e, err
}

// okSystem tells whether the part of a target about the system text is whole. What was no UTF-8 came through the reading of
// the body as U+FFFD, and would be another text than the one that was sent.
func okSystem(t target) bool {
	if t.System == nil {
		return t.SystemSHA256 == "" && !t.KeepTools && !t.AllItems
	}
	text := t.System.Text
	return t.SystemSHA256 == "" && t.Prompt == nil && strings.TrimSpace(text) != "" && len(text) <= mostSystem && !strings.ContainsRune(text, utf8.RuneError)
}

// header tells whether a text can stand in a header.
func header(text string) bool {
	return len(text) <= mostName && !strings.ContainsFunc(text, func(r rune) bool { return r < '!' || r > '~' })
}

func (h *Handlers) stopExperiment(w http.ResponseWriter, r *http.Request) error {
	return h.turn(w, r, store.Stopped, store.Queued, store.Running)
}

// continueExperiment lets a run go on that was stopped or failed, or that finished with rows that hold an error. The good
// rows stay.
func (h *Handlers) continueExperiment(w http.ResponseWriter, r *http.Request) error {
	e, err := h.experimentOf(r)
	if err != nil {
		return err
	}
	if err := h.Huginn.HasKey(r.Context()); err != nil {
		return err
	}
	from := []string{store.Stopped, store.Failed}
	if e.Failed > 0 {
		from = append(from, store.Finished)
	}
	return h.turn(w, r, store.Queued, from...)
}

func (h *Handlers) turn(w http.ResponseWriter, r *http.Request, to string, from ...string) error {
	e, err := h.experimentOf(r)
	if err != nil {
		return err
	}
	if _, err := h.Experiments.Turn(r.Context(), e.ID, to, from...); err != nil {
		return fault(err, "")
	}
	if e, err = h.Experiments.Get(r.Context(), e.ID); err != nil {
		return fault(err, "")
	}
	return httpx.JSON(w, http.StatusOK, showExperiment(e))
}

func (h *Handlers) deleteExperiment(w http.ResponseWriter, r *http.Request) error {
	e, err := h.experimentOf(r)
	if err != nil {
		return err
	}
	spans, err := h.Write(r.Context())
	if err != nil {
		return traceFault(r.Context(), err)
	}
	if err := h.Experiments.Delete(r.Context(), e.ID); err != nil {
		return fault(err, "")
	}
	if err := spans.DropExperiment(r.Context(), h.Tenant, e.ID); err != nil {
		return traceFault(r.Context(), err)
	}
	return httpx.NoContent(w)
}

func (h *Handlers) compareExperiments(w http.ResponseWriter, r *http.Request) error {
	if err := also(r, readTraces); err != nil {
		return err
	}
	list, before, err := compared(r)
	if err != nil {
		return err
	}
	type side struct {
		ID      string     `json:"id"`
		Name    string     `json:"name"`
		Scores  []chq.Mean `json:"scores"`
		Credits uint64     `json:"credits"`
		Ms      float64    `json:"ms"`
		Rows    uint64     `json:"rows"`
		Errors  uint64     `json:"errors"`
	}
	type differing struct {
		Item   string                 `json:"item"`
		Scores map[string][]chq.Value `json:"scores"`
	}
	sides := make([]side, len(list))
	all := make([]store.Experiment, len(list))
	for i, id := range list {
		e, err := h.Experiments.Get(r.Context(), id)
		if err != nil {
			return fault(err, "")
		}
		sum, err := h.Traces.Totals(r.Context(), id)
		if err != nil {
			return err
		}
		scores, err := h.Traces.ExperimentScores(r.Context(), id)
		if err != nil {
			return err
		}
		all[i] = e
		sides[i] = side{id, e.Name, scores, sum.Credits, sum.Ms, sum.Rows, sum.Errors}
	}
	items, scores, err := h.Traces.Differing(r.Context(), list, mostDiffering+1)
	if err != nil {
		return err
	}
	out := map[string]any{"experiments": sides}
	if len(items) > mostDiffering {
		items, out["truncated"] = items[:mostDiffering], true
	}
	differ := make([]differing, len(items))
	for i, item := range items {
		differ[i] = differing{item, scores[item]}
	}
	out["differ"] = differ
	if r.URL.Query().Has("score") {
		if err := h.result(r, all[:before], all[before:], out); err != nil {
			return err
		}
	}
	return httpx.JSON(w, http.StatusOK, out)
}
