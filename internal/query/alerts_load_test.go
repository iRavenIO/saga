package query

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/stretchr/testify/require"
)

// slowly answers every rule after this long.
func (g *judging) slowly(v float64, takes time.Duration) {
	g.numbers.value = func(ctx context.Context, title string) (*float64, error) {
		g.clock.Add(takes)
		return constant(v)(ctx, title)
	}
}

// Rules that need more time than there is keep nobody from hearing of the alerts, and none of them is forgotten.
func TestJudge_SlowRules_AlertsAreTold(t *testing.T) {
	var titles []string
	for i := range 20 {
		titles = append(titles, fmt.Sprintf("r%02d", i))
	}
	g := judge(t, titles...)
	g.slowly(0.5, 3500*time.Millisecond)
	for end := g.clock.Now().Add(2 * time.Hour); g.clock.Now().Before(end); g.clock.Add(JudgeEvery) {
		require.NoError(t, g.Round(t.Context()))
	}
	told := g.told()
	for _, title := range titles {
		require.Contains(t, told, "raised saga.rule.arl_"+title)
		s := g.rules.state("arl_" + title).State
		require.True(t, s.Firing)
		require.Less(t, g.clock.Now().Sub(s.Judged), domain.Unseen, "%s waits too long", title)
	}
	require.Less(t, len(g.rules.news), len(titles), "the news of more than one round wait")
	require.Positive(t, g.Late.Load(), "what a round had no time for is counted")
	require.Positive(t, g.Skipped.Load(), "and so are the windows that were never judged")
}

func (g *judging) waits(n int) {
	for i := range n {
		id := fmt.Sprintf("aln_%d", i)
		g.rules.news = append(g.rules.news, store.AlertNews{ID: id, Rule: "arl_x", What: domain.Raised, Severity: "info", Data: `{}`})
	}
}

// A queue that takes each message slowly keeps no rule from being judged.
func TestJudge_SlowTelling_RulesAreJudged(t *testing.T) {
	g := judge(t, "a", "b")
	g.waits(100)
	g.queue.slow = func() { g.clock.Add(2 * time.Second) }
	start := g.clock.Now()
	require.NoError(t, g.Round(t.Context()))
	require.Equal(t, "a b", g.numbers.titles())
	require.NotEmpty(t, g.told())
	require.Less(t, g.clock.Now().Sub(start), leaseLife, "all of it within the lease")
}

func TestJudge_WhatIsDecided_IsToldFirst(t *testing.T) {
	g := judge(t, "a")
	g.waits(1)
	before := -1
	g.numbers.value = func(ctx context.Context, title string) (*float64, error) {
		before = len(g.told())
		return constant(0.1)(ctx, title)
	}
	require.NoError(t, g.Round(t.Context()))
	require.Equal(t, 1, before, "the news waited for the rules")
}

// One copy reads the rules, another judges the window before, opens the alert and gives the work back, and then the
// first goes on. It must see what the other found.
func TestJudge_AnotherCopyBetweenReadAndClaim_NothingIsLost(t *testing.T) {
	g := judge(t, "a")
	g.minutes(t, 1)
	other := g.copy("cpy_b")
	g.clock.Add(time.Minute)
	g.rules.claiming = func() {
		g.clock.Add(-time.Minute)
		require.NoError(t, g.Round(t.Context()))
		require.NoError(t, g.rules.Release(t.Context(), "cpy_a"))
		g.clock.Add(time.Minute)
	}
	require.NoError(t, other.Round(t.Context()))
	require.True(t, g.rules.state("arl_a").State.Firing, "the alert that the other copy opened is lost")
	g.clock.Add(time.Minute)
	for range 30 {
		require.NoError(t, other.Round(t.Context()))
		g.clock.Add(time.Minute)
	}
	require.Equal(t, []string{"raised saga.rule.arl_a"}, g.told(), "it is told once")
	g.numbers.value = constant(0.1)
	for range 10 {
		require.NoError(t, other.Round(t.Context()))
		g.clock.Add(time.Minute)
	}
	require.Equal(t, []string{"raised saga.rule.arl_a", "cleared saga.rule.arl_a"}, g.told())
}

// The same, and the fault is over when the second copy looks: the alert that the first one opened must end.
func TestJudge_AnotherCopyBetweenReadAndClaim_TheAlertEnds(t *testing.T) {
	g := judge(t, "a")
	g.minutes(t, 1)
	other := g.copy("cpy_b")
	g.clock.Add(time.Minute)
	g.rules.claiming = func() {
		g.clock.Add(-time.Minute)
		require.NoError(t, g.Round(t.Context()))
		require.NoError(t, g.rules.Release(t.Context(), "cpy_a"))
		g.clock.Add(time.Minute)
		g.numbers.value = constant(0.1)
	}
	for range 60 {
		require.NoError(t, other.Round(t.Context()))
		g.clock.Add(time.Minute)
	}
	require.Equal(t, []string{"raised saga.rule.arl_a", "cleared saga.rule.arl_a"}, g.told(), "the receiver's alert stays open")
}

// A rule that is changed while it is judged is read again and judged as it is now; one that is deleted is let go.
func TestJudge_RuleChangedMeanwhile_IsReadAgain(t *testing.T) {
	g := judge(t, "a", "b")
	g.numbers.value = func(ctx context.Context, title string) (*float64, error) {
		if r := &g.rules.rules[0]; title == "a" && r.Version == 1 {
			r.Version, r.Threshold = 2, 0.9
		}
		return constant(0.5)(ctx, title)
	}
	require.NoError(t, g.Round(t.Context()))
	require.Equal(t, "a a b", g.numbers.titles())
	require.Equal(t, domain.HoldsNot, g.rules.state("arl_a").State.Result, "the answer is to the question of now")
	require.Equal(t, int64(2), g.Judged.Load())

	g.clock.Add(time.Minute)
	g.numbers.value = func(ctx context.Context, title string) (*float64, error) {
		g.rules.rules = slices.DeleteFunc(g.rules.rules, func(r store.AlertRule) bool { return r.ID == "arl_a" })
		return constant(0.5)(ctx, title)
	}
	require.NoError(t, g.Round(t.Context()))
	require.Equal(t, "a b", g.numbers.titles())

	// One that is changed at every look does not hold the round for ever.
	g.clock.Add(time.Minute)
	g.numbers.value = func(ctx context.Context, title string) (*float64, error) {
		g.rules.rules[0].Version++
		return constant(0.5)(ctx, title)
	}
	require.NoError(t, g.Round(t.Context()))
	require.Less(t, len(strings.Fields(g.numbers.titles())), 10)
}

// Clocks that differ by a little are no fault: such a copy works, and the lease is not taken from it.
func TestJudge_ClockALittleAhead_IsBelieved(t *testing.T) {
	g := judge(t, "a")
	first, _ := g.copyOff("cpy_a", domain.Skew)
	require.NoError(t, first.Round(t.Context()))
	require.Equal(t, "a", g.numbers.titles())
	other := g.copy("cpy_b")
	rule := g.rules.state("arl_a")
	g.rules.rules = append(g.rules.rules, store.AlertRule{ID: "arl_new", Version: 1, AlertRule: rule.AlertRule})
	require.NoError(t, other.Round(t.Context()))
	require.Empty(t, g.numbers.titles(), "the lease is that of the first copy")
	require.NoError(t, g.rules.Release(t.Context(), "cpy_a"))
	require.NoError(t, other.Round(t.Context()))
	require.Equal(t, "a", g.numbers.titles(), "the new rule alone")
	require.Equal(t, rule.State, g.rules.state("arl_a").State)
	require.Zero(t, other.Skipped.Load())
}

// A copy that stops between sending and noting sends again, with the same id, so that the receiver knows the repeat.
func TestJudge_ToldTwice_HasOneID(t *testing.T) {
	g := judge(t)
	g.waits(1)
	g.rules.forgets = true
	require.Error(t, g.Round(t.Context()))
	g.rules.forgets = false
	require.NoError(t, g.Round(t.Context()))
	require.Len(t, g.told(), 2)
	require.Equal(t, []string{"aln_0", "aln_0"}, g.queue.ids)
}

// null is a field that is not there, as for every other field of a change. It must not make the rule one on all calls.
func TestAlertRules_NullFilter_ChangesNothing(t *testing.T) {
	var in patchAlertRule
	require.NoError(t, json.Unmarshal([]byte(`{"version":1,"title":null,"filter":null,"threshold":0.3}`), &in))
	rule := judge(t, "a").rules.rules[0].AlertRule
	rule.Filter = domain.AlertFilter{Name: []string{"chat"}}
	require.NoError(t, (&Handlers{}).apply(nil, in.ruleFields, &rule))
	require.Equal(t, domain.AlertFilter{Name: []string{"chat"}}, rule.Filter)
	require.Equal(t, "a", rule.Title)
	require.InDelta(t, 0.3, rule.Threshold, 0)

	require.NoError(t, json.Unmarshal([]byte(`{"filter":{}}`), &in))
	require.NoError(t, (&Handlers{}).apply(nil, in.ruleFields, &rule))
	require.Equal(t, domain.AlertFilter{}, rule.Filter, "who wants all calls says so")
}
