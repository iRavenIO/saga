package domain

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func aRule(change func(*AlertRule)) AlertRule {
	r := AlertRule{Title: "too many errors", Measure: ErrorRate, Window: 15, For: 2, Op: "above", Threshold: 0.2,
		Severity: "warning", Enabled: true}
	if change != nil {
		change(&r)
	}
	return r
}

func TestAlertRule_Check(t *testing.T) {
	long := strings.Repeat("x", 257)
	many := make([]string, 21)
	for i := range many {
		many[i] = "n"
	}
	require.Empty(t, aRule(nil).Check())
	for name, c := range map[string]struct {
		field  string
		change func(*AlertRule)
	}{
		"no title":                   {"title", func(r *AlertRule) { r.Title = "" }},
		"a long title":               {"title", func(r *AlertRule) { r.Title = long }},
		"a title of two lines":       {"title", func(r *AlertRule) { r.Title = "a\nb" }},
		"no measure":                 {"measure", func(r *AlertRule) { r.Measure = "" }},
		"a measure of the caller":    {"measure", func(r *AlertRule) { r.Measure = "count() FROM saga.span --" }},
		"a comparison of the caller": {"op", func(r *AlertRule) { r.Op = ">" }},
		"no window":                  {"window_minutes", func(r *AlertRule) { r.Window = 0 }},
		"more than a day":            {"window_minutes", func(r *AlertRule) { r.Window = 1441 }},
		"at once":                    {"for_minutes", func(r *AlertRule) { r.For = 0 }},
		"more than an hour":          {"for_minutes", func(r *AlertRule) { r.For = 61 }},
		"no number":                  {"threshold", func(r *AlertRule) { r.Threshold = math.NaN() }},
		"no end":                     {"threshold", func(r *AlertRule) { r.Threshold = math.Inf(1) }},
		"more than all":              {"threshold", func(r *AlertRule) { r.Threshold = 1.1 }},
		"less than none":             {"threshold", func(r *AlertRule) { r.Threshold = -1 }},
		"a severity of the caller":   {"severity", func(r *AlertRule) { r.Severity = "loud" }},
		"too many names":             {"filter", func(r *AlertRule) { r.Filter.Name = many }},
		"too many models":            {"filter", func(r *AlertRule) { r.Filter.Model = many }},
		"too many providers":         {"filter", func(r *AlertRule) { r.Filter.Provider = many }},
		"an empty name":              {"filter", func(r *AlertRule) { r.Filter.Name = []string{""} }},
		"a long model":               {"filter", func(r *AlertRule) { r.Filter.Model = []string{long} }},
		"a tag with a long value":    {"filter", func(r *AlertRule) { r.Filter.Tags = Pairs{"a": long} }},
		"a tag with an odd name":     {"filter", func(r *AlertRule) { r.Filter.Tags = Pairs{"a b": "x"} }},
		"a config for calls":         {"filter", func(r *AlertRule) { r.Filter.Config = "scc_1" }},
		"scores of no config":        {"filter", func(r *AlertRule) { r.Measure, r.Threshold = ScoreAverage, 3 }},
		"scores of a model": {"filter", func(r *AlertRule) {
			r.Measure, r.Filter = ScoreAverage, AlertFilter{Config: "scc_1", Model: []string{"m"}}
		}},
	} {
		require.Equal(t, c.field, aRule(c.change).Check(), name)
	}
	require.Empty(t, aRule(func(r *AlertRule) {
		r.Measure, r.Threshold, r.Filter = ScoreAverage, -3, AlertFilter{Config: "scc_1"}
	}).Check(), "a score may be below zero")
	require.Empty(t, aRule(func(r *AlertRule) {
		r.Measure, r.Threshold = CostPerHour, 5_000_000
		r.Filter = AlertFilter{Name: many[:20], Model: many[:20], Provider: many[:20], Tags: Pairs{"env": "prod"}}
	}).Check())
}

func TestAlertRule_SameQuestion(t *testing.T) {
	was := aRule(func(r *AlertRule) { r.Filter = AlertFilter{Name: []string{"chat"}, Tags: Pairs{"env": "prod"}} })
	for name, c := range map[string]struct {
		same   bool
		change func(*AlertRule)
	}{
		"the title":     {true, func(r *AlertRule) { r.Title = "b" }},
		"the severity":  {true, func(r *AlertRule) { r.Severity = "info" }},
		"the measure":   {false, func(r *AlertRule) { r.Measure = CallsPerMinute }},
		"the name":      {false, func(r *AlertRule) { r.Filter.Name = []string{"other"} }},
		"a tag":         {false, func(r *AlertRule) { r.Filter.Tags = Pairs{"env": "test"} }},
		"the window":    {false, func(r *AlertRule) { r.Window++ }},
		"the time":      {false, func(r *AlertRule) { r.For++ }},
		"the direction": {false, func(r *AlertRule) { r.Op = "below" }},
		"the threshold": {false, func(r *AlertRule) { r.Threshold = 0.3 }},
		"switched off":  {false, func(r *AlertRule) { r.Enabled = false }},
	} {
		now := was
		c.change(&now)
		require.Equal(t, c.same, was.SameQuestion(now), name)
	}
}

// judged runs a rule over one value for each minute, "-" for none and "?" for a window that is not judged, and gives
// what is told, with the minute.
func judged(t *testing.T, r AlertRule, s AlertState, start time.Time, values string) (AlertState, []string) {
	t.Helper()
	var told []string
	for i, v := range strings.Fields(values) {
		to := start.Add(time.Duration(i) * time.Minute)
		var value *float64
		switch v {
		case "?":
			continue
		case "-":
		default:
			value = new(float64)
			*value = map[string]float64{"low": 0.1, "even": 0.2, "high": 0.3}[v]
		}
		var news string
		if s, news = r.Judge(s, to, value); news != "" {
			told = append(told, news+" "+to.Format("15:04"))
		}
		require.True(t, s.Judged.Equal(to))
	}
	return s, told
}

func TestAlertRule_Judge(t *testing.T) {
	noon := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	for name, c := range map[string]struct {
		values string
		told   []string
	}{
		"it opens when it held for its time, once":       {"low high high high high high", []string{"raised 12:03"}},
		"a short rise is nothing":                        {"high high low high high low", nil},
		"the threshold itself is not above it":           {"even even even even", nil},
		"it closes when it was calm for its time, once":  {"high high high low low low low low low low", []string{"raised 12:02", "cleared 12:08"}},
		"a short calm closes nothing":                    {"high high high low low low low high low low low low", []string{"raised 12:02"}},
		"around the threshold it does not flap":          {"high high high low high low high low high low", []string{"raised 12:02"}},
		"no calls at all end it, after the same calm":    {"high high high - - - - - -", []string{"raised 12:02", "cleared 12:08"}},
		"no calls open nothing":                          {"- - - - - -", nil},
		"no calls break a run":                           {"high high - high high", nil},
		"a window that was not judged is no break":       {"high ? high", []string{"raised 12:02"}},
		"nobody saw for long: the run begins anew":       {"high ? ? ? ? ? ? ? ? ? ? high high high", []string{"raised 12:13"}},
		"an open alert is not closed by not seeing":      {"high high high ? ? ? ? ? ? ? ? ? ? ? high", []string{"raised 12:02"}},
		"nor is a calm that nobody saw a calm":           {"high high high low ? ? ? ? ? ? ? ? ? ? low low", []string{"raised 12:02"}},
		"an open alert is raised again once in the hour": {strings.Repeat("high ", 130), []string{"raised 12:02", "raised 13:02", "raised 14:02"}},
	} {
		t.Run(name, func(t *testing.T) {
			_, told := judged(t, aRule(nil), AlertState{}, noon, c.values)
			require.Equal(t, c.told, told)
		})
	}

	t.Run("what is seen of the last judgement", func(t *testing.T) {
		s, _ := judged(t, aRule(nil), AlertState{}, noon, "low ? ? high")
		require.Equal(t, Holds, s.Result)
		require.InDelta(t, 0.3, *s.Value, 0)
		require.Equal(t, int64(2), s.Skipped, "a window that nobody judged is counted")
		s, _ = judged(t, aRule(nil), s, noon.Add(4*time.Minute), "-")
		require.Equal(t, NoData, s.Result, "no calls are a state of their own")
		require.Nil(t, s.Value, "and no zero")
		s, _ = judged(t, aRule(nil), s, noon.Add(5*time.Minute), "low")
		require.Equal(t, HoldsNot, s.Result)
	})
	t.Run("below", func(t *testing.T) {
		below := aRule(func(r *AlertRule) { r.Op = "below" })
		_, told := judged(t, below, AlertState{}, noon, "even even even even high high high low low low")
		require.Equal(t, []string{"raised 12:09"}, told)
	})
	t.Run("a longer time holds for both ends", func(t *testing.T) {
		slow := aRule(func(r *AlertRule) { r.For = 7 })
		_, told := judged(t, slow, AlertState{}, noon, strings.Repeat("high ", 8)+strings.Repeat("low ", 9))
		require.Equal(t, []string{"raised 12:07", "cleared 12:15"}, told)
	})
}
