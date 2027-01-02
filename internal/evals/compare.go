package evals

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/evals/chance"
	"github.com/iRavenIO/saga/internal/store"
)

// mostTries is the most experiments of one side of a comparison.
const mostTries = 5

// compared reads which experiments a comparison is about: ids, or before and after, of which the first are the first side.
func compared(r *http.Request) (list []string, before int, err error) {
	q := r.URL.Query()
	if q.Has("before") || q.Has("after") {
		if q.Has("ids") {
			return nil, 0, httpx.Invalid("ids")
		}
		for _, name := range []string{"before", "after"} {
			side := strings.Split(q.Get(name), ",")
			if len(side) > mostTries || !validList(side) {
				return nil, 0, httpx.Invalid(name)
			}
			if before == 0 {
				before = len(side)
			}
			list = append(list, side...)
		}
		if !validList(list) {
			return nil, 0, httpx.Invalid("after")
		}
		return list, before, nil
	}
	list = strings.Split(q.Get("ids"), ",")
	if len(list) < 2 || len(list) > mostCompared || !validList(list) {
		return nil, 0, httpx.Invalid("ids")
	}
	if q.Has("score") {
		return nil, 0, httpx.Invalid("before") // which of them is which side
	}
	return list, 0, nil
}

func validList(list []string) bool {
	for i, id := range list {
		if !ids.Valid(id, "exp") || slices.Contains(list[:i], id) {
			return false
		}
	}
	return true
}

func notComparable(field string) error {
	return errs.New("not_comparable", map[string]any{"field": field})
}

func same(a, b any) bool {
	x, wrongX := json.Marshal(a)
	y, wrongY := json.Marshal(b)
	return wrongX == nil && wrongY == nil && bytes.Equal(x, y)
}

// alike refuses two sides that differ in more than their target. One that still runs is refused too: whoever looks
// while the cases come in, and stops when it looks good, finds a better version among equal ones.
func alike(before, after []store.Experiment) error {
	if len(before) != len(after) {
		return notComparable("tries")
	}
	sorted := func(list []string) []string { return slices.Sorted(slices.Values(list)) }
	first := before[0]
	for _, e := range slices.Concat(before, after) {
		switch {
		case e.Dataset != first.Dataset:
			return notComparable("dataset")
		case e.DatasetVersion != first.DatasetVersion:
			return notComparable("dataset_version")
		case !same(e.Parts, first.Parts) || !same(e.Leaves, first.Leaves):
			return notComparable("parts")
		case !same(e.Settings, first.Settings):
			return notComparable("settings")
		case !slices.Equal(sorted(e.Judges), sorted(first.Judges)):
			return notComparable("judges")
		case !same(byConfig(e.Checks), byConfig(first.Checks)):
			return notComparable("checks")
		case e.State != store.Finished:
			return notComparable("state")
		}
	}
	for _, side := range [][]store.Experiment{before, after} {
		for _, e := range side {
			if !same(e.Target, side[0].Target) {
				return notComparable("target")
			}
		}
	}
	return nil
}

func byConfig(list []store.Check) []store.Check {
	return slices.SortedFunc(slices.Values(list), func(a, b store.Check) int {
		return cmp.Or(cmp.Compare(a.Config, b.Config), cmp.Compare(a.Kind, b.Kind))
	})
}

// sideShown is what stands beside the result, so that a version that is only longer or dearer is seen.
type sideShown struct {
	Experiments []string `json:"experiments"`
	// AnswerChars is the mean length of the answers in characters.
	AnswerChars float64 `json:"answer_chars"`
	Credits     uint64  `json:"credits"`
}

// result adds to a comparison what its counted score comes to.
func (h *Handlers) result(r *http.Request, before, after []store.Experiment, out map[string]any) error {
	ctx, q := r.Context(), r.URL.Query()
	lower := q.Get("better") == "lower"
	if !lower && q.Get("better") != "higher" {
		return httpx.Invalid("better")
	}
	config, err := h.Configs.Get(ctx, q.Get("score"))
	if errors.Is(err, store.ErrNone) {
		return httpx.Invalid("score")
	}
	if err != nil {
		return fault(err, "")
	}
	if config.Type == domain.ScoreCategory {
		return errs.New("score_not_comparable")
	}
	if err := alike(before, after); err != nil {
		return err
	}
	all := slices.Concat(before, after)
	list := make([]string, len(all))
	for i, e := range all {
		list[i] = e.ID
	}
	var kinds []string
	for _, c := range before[0].Checks {
		if c.Config == config.ID {
			kinds = append(kinds, c.Kind)
		}
	}
	scores, err := h.Traces.OwnScores(ctx, list, config.ID, before[0].Judges, kinds)
	if err != nil {
		return err
	}
	by, err := h.counts(r, before[0].Judges, kinds, config.ID, scores)
	if err != nil {
		return err
	}
	groups, err := h.Traces.GroupsOf(ctx, before[0].Dataset, list)
	if err != nil {
		return err
	}
	rows, err := h.Traces.Outcomes(ctx, list)
	if err != nil {
		return err
	}
	c := counting{groups: groups, rows: rows, scores: map[string]float64{}, lower: lower, config: config}
	for _, s := range scores {
		if s.By == by {
			c.scores[s.Trace] = s.Value
		}
	}
	first, second := list[:len(before)], list[len(before):]
	asked, err := c.cases(first, second)
	if err != nil {
		return err
	}
	asked.LowerIsBetter, asked.OneIn, asked.Source = lower, chance.Bar(1), chance.FromUncheckedJudge
	asked.Numeric = config.Type == domain.ScoreNumber
	asked.OldText = before[0].Target.System != after[0].Target.System // until the judge reads neither
	if slices.Contains(kinds, by) {
		asked.Source, asked.OldText = chance.FromCheck, false
	}
	asked.Seed = append(slices.Sorted(slices.Values(first)), slices.Sorted(slices.Values(second))...)
	out["result"] = chance.Judge(asked)
	for name, side := range map[string][]string{"before": first, "after": second} {
		shown := sideShown{Experiments: side}
		if shown.AnswerChars, err = h.Traces.AnswerChars(ctx, side); err != nil {
			return err
		}
		for _, id := range side {
			sum, err := h.Traces.Totals(ctx, id)
			if err != nil {
				return err
			}
			shown.Credits += sum.Credits
		}
		out[name] = shown
	}
	return nil
}

// counts finds the judge, or the kind of the check, whose scores count. One that was removed or got another config since is known by its scores.
func (h *Handlers) counts(r *http.Request, judges, checks []string, config string, scores []chq.OwnScore) (string, error) {
	gives := map[string]bool{}
	for _, s := range scores {
		gives[s.By] = true
	}
	for _, kind := range checks {
		gives[kind] = true
	}
	for _, id := range judges {
		j, err := h.Judges.Get(r.Context(), id)
		if err != nil && !errors.Is(err, store.ErrNone) {
			return "", fault(err, "")
		}
		if err == nil && j.Config == config {
			gives[id] = true
		}
	}
	if len(gives) == 0 {
		return "", httpx.Invalid("score") // nothing in these experiments gives it
	}
	q := r.URL.Query()
	if q.Has("by") {
		if !gives[q.Get("by")] {
			return "", httpx.Invalid("by")
		}
		return q.Get("by"), nil
	}
	if len(gives) > 1 {
		return "", httpx.Invalid("by")
	}
	for id := range gives {
		return id, nil
	}
	return "", nil
}

// counting holds what the cases of a comparison are made from.
type counting struct {
	// groups is the group of each item, rows what each experiment came to on each item, and scores the counted score of
	// each trace.
	groups map[string]string
	rows   map[string]map[string]chq.Outcome
	scores map[string]float64
	lower  bool
	config store.ScoreConfig
}

// worst is the value of a side that gave no answer: the bound on the bad side, or else the worst value seen.
func (c counting) worst() (value float64, seen bool) {
	bound := c.config.Min
	if c.lower {
		bound = c.config.Max
	}
	switch {
	case c.config.Type == domain.ScoreBoolean && c.lower:
		return 1, false
	case c.config.Type == domain.ScoreBoolean:
		return 0, false
	case bound != nil:
		return *bound, false
	}
	first := true
	for _, v := range c.scores {
		if first || v < value != c.lower && v != value {
			value, first = v, false
		}
	}
	return value, true
}

// cases makes one case of the items of each group. A group in which an item has no answer to score, or no score, is left
// out whole: what is left of it could be the items that suit one side.
func (c counting) cases(before, after []string) (chance.Asked, error) {
	var out chance.Asked
	worst, seen := c.worst()
	type group struct {
		// size is the sum of what was added, without the signs.
		sum, size        float64
		items            int64
		failed, unjudged bool
	}
	groups := map[string]*group{}
	all := slices.Concat(before, after)
	var items []string
	for _, id := range all {
		for item := range c.rows[id] {
			items = append(items, item)
		}
	}
	// In one order each time, for the rounding and for the draws.
	slices.Sort(items)
	for _, item := range slices.Compact(items) {
		name, there := c.groups[item]
		if !there {
			continue // it was removed for a deleted user
		}
		if name == "" {
			return out, errs.New("groups_not_ready")
		}
		missing := func(id string) bool { _, there := c.rows[id][item]; return !there }
		if slices.ContainsFunc(all, missing) {
			out.OneSided++ // the experiments are finished, so the target of one left it out
			continue
		}
		g := groups[name]
		if g == nil {
			g = &group{}
			groups[name] = g
		}
		g.items++
		for i, id := range all {
			row, value := c.rows[id][item], worst
			switch {
			case row.Error == noAnswer:
				out.WorstSeen = out.WorstSeen || seen
			case row.Error != "":
				g.failed = true
			default:
				if value, there = c.scores[row.Trace]; !there {
					g.unjudged = true
				}
			}
			g.size += math.Abs(value)
			if i < len(before) {
				value = -value
			}
			g.sum += value
		}
	}
	for _, name := range slices.Sorted(maps.Keys(groups)) {
		switch g := groups[name]; {
		case g.failed:
			out.Failed++
		case g.unjudged:
			out.Unjudged++
		default:
			out.Cases = append(out.Cases, chance.Case{Sum: chance.Zero(g.sum, g.size), Over: g.items * int64(len(before))})
		}
	}
	return out, nil
}
