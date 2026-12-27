package chq

import (
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/saga/internal/domain"
)

// where gives the condition of a filter on the rows of saga.trace, with the tenant first and then the rows
// that have not ended at now: ClickHouse removes an ended row only when it next merges. No value of the
// filter is in the text: each is a parameter in a. Q is not looked at, as it needs content and belongs to
// search. A zero From or To sets no bound.
func where(a *args, tenant string, now time.Time, f domain.Filter) string {
	c := []string{"tenant = " + a.text(tenant), "row_until > " + a.instant(now)}
	add := func(parts ...string) { c = append(c, strings.Join(parts, "")) }
	if !f.From.IsZero() {
		add("first_at >= ", a.instant(f.From))
	}
	if !f.To.IsZero() {
		add("first_at < ", a.instant(f.To))
	}
	if f.User != "" {
		add("user = ", a.text(f.User))
	}
	if f.Session != "" {
		add("session = ", a.text(f.Session))
	}
	if len(f.Name) > 0 {
		add("hasAny(names, ", a.list(f.Name), ")")
	}
	if len(f.Model) > 0 {
		add("hasAny(models, ", a.list(f.Model), ")")
	}
	if len(f.Provider) > 0 {
		add("hasAny(providers, ", a.list(f.Provider), ")")
	}
	switch f.Status {
	case "ok":
		add("errors = 0")
	case "error":
		add("errors > 0")
	case domain.StatusRefused:
		add(refused(a))
	case domain.StatusFailed:
		add(failed(a))
	}
	if len(f.Code) > 0 {
		add("hasAny(codes, ", a.list(f.Code), ")")
	}
	if f.Kind != "" {
		add("root_kind = ", a.text(f.Kind))
	}
	for _, name := range slices.Sorted(maps.Keys(f.Tags)) {
		key := a.text(name)
		add("mapContains(tags, ", key, ") AND tags[", key, "] = ", a.text(f.Tags[name]))
	}
	if f.MinCredits != nil {
		add("credits >= ", a.number(*f.MinCredits))
	}
	if f.MaxCredits != nil {
		add("credits <= ", a.number(*f.MaxCredits))
	}
	if f.MinMs != nil {
		add("ms >= ", a.number(*f.MinMs))
	}
	if f.MaxMs != nil {
		add("ms <= ", a.number(*f.MaxMs))
	}
	if f.Score != nil {
		add(scored(a, tenant, *f.Score))
	}
	return strings.Join(c, " AND ")
}

// scored is the condition of a trace that has a score as the filter asks.
func scored(a *args, tenant string, s domain.ScoreFilter) string {
	// The direction is one of these two words, never the caller's text.
	than := " < "
	if s.Op == "above" {
		than = " > "
	}
	return "trace IN (SELECT trace FROM {saga}.score FINAL WHERE tenant = " + a.text(tenant) + " AND name = " +
		a.text(s.Name) + " AND removed = 0 AND value_text = '' AND value_number" + than + a.real(s.Value) + ")"
}

// refused and failed are the conditions of a trace that was refused and of one that failed. No trace is both.
func refused(a *args) string { return "hasAny(codes, " + a.list(domain.Refusals) + ")" }

func failed(a *args) string { return "errors > 0 AND NOT " + refused(a) }
