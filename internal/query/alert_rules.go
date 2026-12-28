package query

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/once"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
)

type alertRule struct {
	ID        string             `json:"id"`
	Title     string             `json:"title"`
	Measure   string             `json:"measure"`
	Filter    domain.AlertFilter `json:"filter"`
	Window    int                `json:"window_minutes"`
	For       int                `json:"for_minutes"`
	Op        string             `json:"op"`
	Threshold float64            `json:"threshold"`
	Severity  string             `json:"severity"`
	Enabled   bool               `json:"enabled"`
	Version   int64              `json:"version"`

	Firing      bool       `json:"firing"`
	Result      string     `json:"result"`
	Value       *float64   `json:"value"`
	JudgedUntil *time.Time `json:"judged_until"`
	Skipped     int64      `json:"skipped"`
	Failures    int64      `json:"failures"`
	Fault       *string    `json:"fault"`
}

// ruleFields are the fields of a rule in a body. What is not there is nil.
type ruleFields struct {
	Title     *string         `json:"title"`
	Measure   *string         `json:"measure"`
	Filter    json.RawMessage `json:"filter"`
	Window    *int            `json:"window_minutes"`
	For       *int            `json:"for_minutes"`
	Op        *string         `json:"op"`
	Threshold *float64        `json:"threshold"`
	Severity  *string         `json:"severity"`
	Enabled   *bool           `json:"enabled"`
}

type patchAlertRule struct {
	Version *int64 `json:"version"`
	ruleFields
}

func showRule(r store.AlertRule) alertRule {
	out := alertRule{ID: r.ID, Title: r.Title, Measure: r.Measure, Filter: r.Filter, Window: r.Window, For: r.For, Op: r.Op,
		Threshold: r.Threshold, Severity: r.Severity, Enabled: r.Enabled, Version: r.Version, Firing: r.State.Firing,
		Result: r.State.Result, Value: r.State.Value, Skipped: r.State.Skipped, Failures: r.Failures}
	if out.Result == "" {
		out.Result = "none"
	}
	if !r.State.Judged.IsZero() {
		out.JudgedUntil = &r.State.Judged
	}
	if r.Fault != "" {
		out.Fault = &r.Fault
	}
	return out
}

func ruleFault(err error) error {
	switch {
	case errors.Is(err, store.ErrNoRule):
		return errs.New("not_found")
	case errors.Is(err, store.ErrTooManyRules):
		return httpx.Invalid("alert_rules")
	}
	return fault(err)
}

func ruleID(r *http.Request) (string, error) {
	id := r.PathValue("id")
	if !ids.Valid(id, "arl") {
		return "", errs.New("not_found")
	}
	return id, nil
}

// apply puts the fields that are there into the rule and checks what comes of it. A rule on scores needs a config that
// is there and has numbers to make an average of.
func (h *Handlers) apply(r *http.Request, in ruleFields, rule *domain.AlertRule) error {
	set(&rule.Title, in.Title)
	set(&rule.Measure, in.Measure)
	set(&rule.Window, in.Window)
	set(&rule.For, in.For)
	set(&rule.Op, in.Op)
	set(&rule.Threshold, in.Threshold)
	set(&rule.Severity, in.Severity)
	set(&rule.Enabled, in.Enabled)
	// null is a field that is not there, as it is for the others.
	if len(in.Filter) > 0 && string(in.Filter) != "null" {
		// A field that this filter does not have, such as a person or a word, is refused and not passed over.
		d := json.NewDecoder(bytes.NewReader(in.Filter))
		d.DisallowUnknownFields()
		rule.Filter = domain.AlertFilter{}
		if d.Decode(&rule.Filter) != nil {
			return httpx.Invalid("filter")
		}
	}
	if field := rule.Check(); field != "" {
		return httpx.Invalid(field)
	}
	if rule.Measure != domain.ScoreAverage {
		return nil
	}
	if !ids.Valid(rule.Filter.Config, "scc") {
		return httpx.Invalid("filter")
	}
	found, err := h.Configs.Find(r.Context(), []string{rule.Filter.Config}, nil)
	if err != nil {
		return fault(err)
	}
	if len(found) == 0 || found[0].Type == domain.ScoreCategory {
		return httpx.Invalid("filter")
	}
	return nil
}

func set[T any](to, from *T) {
	if from != nil {
		*to = *from
	}
}

func (h *Handlers) listRules(w http.ResponseWriter, r *http.Request) error {
	list, err := h.Rules.List(r.Context())
	if err != nil {
		return ruleFault(err)
	}
	out := make([]alertRule, len(list))
	for i, v := range list {
		out[i] = showRule(v)
	}
	// There are at most 100, so they are all on one page.
	return httpx.JSON(w, http.StatusOK, map[string]any{"rules": out, "next_cursor": nil})
}

func (h *Handlers) getRule(w http.ResponseWriter, r *http.Request) error {
	id, err := ruleID(r)
	if err != nil {
		return err
	}
	rule, err := h.Rules.Get(r.Context(), id)
	if err != nil {
		return ruleFault(err)
	}
	return httpx.JSON(w, http.StatusOK, showRule(rule))
}

func (h *Handlers) createRule(w http.ResponseWriter, r *http.Request) error {
	if id, ok := once.Found(r.Context()); ok {
		rule, err := h.Rules.Get(r.Context(), id)
		if err != nil {
			return ruleFault(err)
		}
		return httpx.JSON(w, http.StatusCreated, showRule(rule))
	}
	var in ruleFields
	if err := decode(r, &in); err != nil {
		return err
	}
	if in.Threshold == nil {
		return httpx.Invalid("threshold") // 0 is a threshold, so none is not taken for it
	}
	rule := domain.AlertRule{For: domain.ForMinutes, Enabled: true}
	if err := h.apply(r, in, &rule); err != nil {
		return err
	}
	made, err := h.Rules.Create(r.Context(), rule, doer(credential.From(r.Context())))
	if err != nil {
		return ruleFault(err)
	}
	return httpx.JSON(w, http.StatusCreated, showRule(made))
}

func (h *Handlers) changeRule(w http.ResponseWriter, r *http.Request) error {
	id, err := ruleID(r)
	if err != nil {
		return err
	}
	var in patchAlertRule
	if err := decode(r, &in); err != nil {
		return err
	}
	if in.Version == nil {
		return httpx.Invalid("version")
	}
	rule, err := h.Rules.Change(r.Context(), id, *in.Version, func(rule *domain.AlertRule) error { return h.apply(r, in.ruleFields, rule) },
		doer(credential.From(r.Context())))
	if err != nil {
		return ruleFault(err)
	}
	return httpx.JSON(w, http.StatusOK, showRule(rule))
}

func (h *Handlers) deleteRule(w http.ResponseWriter, r *http.Request) error {
	id, err := ruleID(r)
	if err != nil {
		return err
	}
	if err := h.Rules.Delete(r.Context(), id, doer(credential.From(r.Context()))); err != nil {
		return ruleFault(err)
	}
	return httpx.NoContent(w)
}
