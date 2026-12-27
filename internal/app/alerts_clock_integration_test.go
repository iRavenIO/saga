//go:build integration

package app

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/stretchr/testify/require"
)

// A copy that slept for three hours with a judgement in its hand writes nothing, also when no other took its place, and
// neither does one that gave its lease back.
func TestRules_LeaseIsOver_NothingIsSaved(t *testing.T) {
	a := alerts(t)
	r := a.rule(t, nil)
	hold := a.claimed(t, "cpy_a", time.Minute)
	open := domain.AlertState{Firing: true, Result: domain.Holds, Judged: a.clock.Now(), Told: a.clock.Now()}
	a.clock.Add(3 * time.Hour)
	require.False(t, a.save(t, hold, r, open), "it writes the window of three hours ago")
	require.Zero(t, a.state(t, r.ID).State)
	a.fail(t, hold, r)
	require.Zero(t, a.state(t, r.ID).Failures)
	require.NotContains(t, a.waiting(t), domain.Raised)

	hold = a.claimed(t, "cpy_a", time.Minute)
	require.NoError(t, a.rules.Release(t.Context(), "cpy_a"))
	require.False(t, a.save(t, hold, r, open))
}

// No time of a rule goes back, whoever holds the lease.
func TestRules_NoTimeGoesBack(t *testing.T) {
	a := alerts(t)
	r := a.rule(t, nil)
	hold := a.claimed(t, "cpy_a", time.Hour)
	now := a.clock.Now()
	at := func(judged, since, told time.Duration) domain.AlertState {
		return domain.AlertState{Firing: true, Result: domain.Holds, Judged: now.Add(judged), Since: now.Add(since), Told: now.Add(told)}
	}
	require.True(t, a.save(t, hold, r, at(0, 0, 0)))
	r = a.state(t, r.ID)
	for name, back := range map[string]domain.AlertState{"judged": at(-time.Minute, 0, 0), "judged again": at(0, 0, 0),
		"since": at(time.Minute, -time.Minute, 0), "told": at(time.Minute, 0, -time.Minute)} {
		require.False(t, a.save(t, hold, r, back), name)
		require.Equal(t, r.State, a.state(t, r.ID).State, name)
	}
	next := at(time.Minute, 0, 0)
	next.Since = time.Time{}
	require.True(t, a.save(t, hold, r, next), "a count that ended is none, and not one that goes back")
}

// tooLarge is a store that refuses the statement of a rule at a bound.
func (a *alerting) tooLarge() *chq.Reader {
	r := a.reader()
	r.Conn = func(context.Context) (chq.Querier, error) { return refused{}, nil }
	return r
}

// An admin sees on the rule that it cannot be judged and why, it is told once, and both end when it can be judged.
func TestRules_CannotBeJudged_TheRuleSaysSo(t *testing.T) {
	a := alerts(t)
	r := a.rule(t, nil)
	a.rounds(t, 1)
	a.heard(t)
	seen := func() (fault any, failures float64) {
		t.Helper()
		status, body := a.do(t, a.admin, "GET", "/saga/v1/alert-rules/"+r.ID, "")
		require.Equal(t, http.StatusOK, status, body)
		var got map[string]any
		require.NoError(t, json.Unmarshal([]byte(body), &got))
		require.Contains(t, got, "fault", body)
		return got["fault"], got["failures"].(float64)
	}
	fault, _ := seen()
	require.Nil(t, fault)
	good := a.judge.Traces
	a.judge.Traces = a.readsBy(a.tooLarge())
	a.rounds(t, 20)
	fault, failures := seen()
	require.Equal(t, "too_much_data", fault)
	require.Greater(t, failures, 2.0)
	sent := a.told.Sent("")
	require.Equal(t, []string{"alert_rule.not_judged " + r.ID}, a.heard(t), "once, and not at each try")
	require.JSONEq(t, `{"rule":"`+r.ID+`","reason":"too_much_data"}`, string(sent[0].Data))

	a.judge.Traces = good
	a.rounds(t, 9)
	fault, failures = seen()
	require.Nil(t, fault)
	require.Zero(t, failures)

	// A rule that asks something else begins without the fault.
	a.judge.Traces = a.readsBy(a.tooLarge())
	a.rounds(t, 1)
	fault, _ = seen()
	require.Equal(t, "too_much_data", fault)
	_, err := a.rules.Change(t.Context(), r.ID, 1, func(r *domain.AlertRule) error { r.Window = 5; return nil }, queue.Actor{})
	require.NoError(t, err)
	fault, _ = seen()
	require.Nil(t, fault)
}

// interrupted is the trace store that goes away after the rows are written, the first time.
type interrupted struct {
	chq.Spans
	fails int
}

func (i *interrupted) Traces(ctx context.Context, tenant string, traces []string) error {
	if i.fails--; i.fails >= 0 {
		return errors.New("away")
	}
	return i.Spans.Traces(ctx, tenant, traces)
}

// A span from a clock that is far ahead, which the queue delivers again after its row was written, counts once in what
// the alert rules read.
func TestIngest_ClockAhead_ComesAgain_CountsOnce(t *testing.T) {
	p := ingesting(t)
	call := record("tr", "far", measured)
	call["at"], call["ms"] = time.Now().Add(20*time.Hour).UTC().Format(time.RFC3339Nano), 1000
	p.publish(t, call)
	store := &interrupted{chq.Spans{Conn: p.trace.Conn, In: here}, 3}
	p.start(t, p.writer(store), nil, 0)
	p.drained(t)
	require.Negative(t, store.fails, "it was not delivered again")
	require.Equal(t, []string{"1 5"}, p.one(t, "SELECT concat(toString(count()), ' ', toString(sum(credits))) FROM {saga}.call_end FINAL"))
	require.Equal(t, []string{"1 1"}, p.one(t, "SELECT concat(toString(count()), ' ', toString(countIf(arrayExists(n -> startsWith(n, 'clock:'), cut))))"+
		" FROM {saga}.span FINAL"), "and says that its time was corrected")
}

// The same across the end of a month: the call is in one of the two and not in both.
func TestIngest_ClockAhead_ComesAgain_AcrossAMonth(t *testing.T) {
	r := queryService(t)
	end := time.Date(r.now.Year(), r.now.Month(), 1, 0, 0, 0, 0, time.UTC)
	arrived := end.Add(-2 * time.Second)
	clk := testkit.Clock(arrived.Add(time.Second))
	p := &pipeline{setup: r.s}
	w := p.writer(&interrupted{chq.Spans{Conn: r.s.trace.Conn, In: here}, 1})
	w.Live, w.Clock = nowhere{}, clk
	sent := arrived.Add(2 * time.Hour)
	batch := func() []*queue.Delivery {
		call := record("tr", "far", measured)
		call["at"], call["ms"] = sent.Add(-time.Millisecond).Format(time.RFC3339Nano), 1
		out := deliveries(t, call)
		out[0].ID, out[0].At = "evt_far", sent.Format(time.RFC3339Nano)
		took(out[0], arrived)
		return out
	}
	require.Error(t, w.Write(t.Context(), batch()))
	clk.Add(5 * time.Second)
	require.NoError(t, w.Write(t.Context(), batch()))
	calls := func(from, to time.Time) uint64 {
		o, err := r.reader.Overview(t.Context(), from, to, 24*time.Hour)
		require.NoError(t, err)
		return o.Totals.Calls
	}
	require.EqualValues(t, 1, calls(end.AddDate(0, 0, -5), end), "it is of the month in which it came")
	require.Zero(t, calls(end, end.AddDate(0, 0, 5)))
}

type nowhere struct{}

func (nowhere) PublishPlain(context.Context, string, any) error { return nil }
