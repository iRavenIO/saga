package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/stretchr/testify/require"
)

// madeRules keeps rules in memory, with the fence and the versions of the real store.
type madeRules struct {
	mu     sync.Mutex
	rules  []store.AlertRule
	news   []store.AlertNews
	fence  int64
	holder string
	until  time.Time
	claims int
	made   int
	// claiming, when a test sets it, runs once before the next claim, as another copy would.
	claiming func()
	// forgets makes Told fail, as a copy that stops between sending and noting.
	forgets bool
}

// names is the queue with the ids that it was given.
type names struct {
	*testkit.FakeQueue
	ids  []string
	slow func()
}

func (q *names) PublishAs(ctx context.Context, subject, id string, actor queue.Actor, data any) error {
	if q.slow != nil {
		q.slow()
	}
	err := q.Publish(ctx, subject, actor, data)
	if err == nil {
		q.ids = append(q.ids, id)
	}
	return err
}

func (m *madeRules) List(context.Context) ([]store.AlertRule, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.rules), nil
}

func (m *madeRules) Claim(_ context.Context, holder string, now time.Time, life time.Duration) (int64, bool, error) {
	if f := m.claiming; f != nil {
		m.claiming = nil
		f()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.claims++
	over := !now.Before(m.until) || m.until.After(now.Add(life+domain.Skew))
	if m.holder != holder || over {
		if m.holder != "" && !over {
			return 0, false, nil
		}
		m.fence++
	}
	m.holder, m.until = holder, now.Add(life)
	return m.fence, true, nil
}

func (m *madeRules) Release(_ context.Context, holder string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.holder == holder {
		m.until = time.Time{}
	}
	return nil
}

func (m *madeRules) find(fence int64, now time.Time, r store.AlertRule) *store.AlertRule {
	i := slices.IndexFunc(m.rules, func(o store.AlertRule) bool {
		return o.ID == r.ID && o.Version == r.Version && o.State.Judged.Equal(r.State.Judged)
	})
	if i < 0 || fence != m.fence || !m.until.After(now) {
		return nil
	}
	return &m.rules[i]
}

func (m *madeRules) Save(_ context.Context, fence int64, now time.Time, r store.AlertRule, next domain.AlertState, news, data string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	row := m.find(fence, now, r)
	if row == nil || !next.Judged.After(row.State.Judged) || next.Told.Before(row.State.Told) {
		return false, nil
	}
	row.State, row.Failures, row.NextAt, row.Fault = next, 0, time.Time{}, ""
	if news != "" {
		m.made++
		m.news = append(m.news, store.AlertNews{ID: fmt.Sprint(m.made), Rule: r.ID, What: news, Severity: r.Severity, Data: data})
	}
	return true, nil
}

func (m *madeRules) Fail(_ context.Context, fence int64, now time.Time, r store.AlertRule, fault string, next time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if row := m.find(fence, now, r); row != nil {
		if row.Fault == "" {
			m.made++
			m.news = append(m.news, store.AlertNews{ID: fmt.Sprint(m.made), Rule: r.ID, What: domain.NotJudged,
				Data: fmt.Sprintf(`{"rule":%q,"reason":%q}`, r.ID, fault)})
		}
		row.Failures++
		row.NextAt, row.Fault = next, fault
	}
	return nil
}

func (m *madeRules) Untold(context.Context) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.news) > 0, nil
}

func (m *madeRules) News(_ context.Context, limit int) ([]store.AlertNews, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.news[:min(limit, len(m.news))]), nil
}

func (m *madeRules) Told(_ context.Context, n store.AlertNews) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.forgets {
		return errs.New("store_unavailable")
	}
	m.news = slices.DeleteFunc(m.news, func(o store.AlertNews) bool { return o.ID == n.ID })
	return nil
}

func (m *madeRules) state(id string) store.AlertRule {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.rules[slices.IndexFunc(m.rules, func(r store.AlertRule) bool { return r.ID == id })]
}

// asked is one window that a rule was measured over.
type asked struct {
	title    string
	from, to time.Time
}

// numbers answers for the trace store, whose clock is the one that everything goes by.
type numbers struct {
	clock  *testkit.FakeClock
	asked  []asked
	value  func(ctx context.Context, title string) (*float64, error)
	away   error
	probes int
}

func (n *numbers) Measure(ctx context.Context, r domain.AlertRule, from, to time.Time) (*float64, error) {
	n.asked = append(n.asked, asked{r.Title, from, to})
	return n.value(ctx, r.Title)
}

func (n *numbers) Now(context.Context) (time.Time, error) {
	n.probes++
	return n.clock.Now(), n.away
}

func (n *numbers) titles() string {
	var out []string
	for _, a := range n.asked {
		out = append(out, a.title)
	}
	n.asked = nil
	return strings.Join(out, " ")
}

func constant(v float64) func(context.Context, string) (*float64, error) {
	return func(context.Context, string) (*float64, error) { return &v, nil }
}

// tooMuch is what the trace store says of a statement that asks for more than its bounds.
func tooMuch(t *testing.T) error {
	t.Helper()
	r := &chq.Reader{Tenant: "t", Limits: chq.ReadLimits, Clock: testkit.Clock(someTime), Conn: func(context.Context) (chq.Querier, error) {
		return refusing{}, nil
	}}
	_, err := r.Measure(t.Context(), domain.AlertRule{Measure: domain.ErrorRate, Window: 1}, someTime.Add(-time.Minute), someTime)
	require.Error(t, err)
	return err
}

type refusing struct{}

func (refusing) Query(context.Context, string, ...any) (driver.Rows, error) {
	return nil, &clickhouse.Exception{Code: 158}
}

var someTime = time.Date(2026, 12, 24, 12, 0, 10, 0, time.UTC)

type judging struct {
	*Judge
	rules   *madeRules
	numbers *numbers
	queue   *names
	clock   *testkit.FakeClock
	waiting queue.Waiting
	silent  error
}

func judge(t *testing.T, titles ...string) *judging {
	t.Helper()
	clk := testkit.Clock(someTime)
	g := &judging{clock: clk, rules: &madeRules{}, numbers: &numbers{clock: clk, value: constant(0.5)}, queue: &names{FakeQueue: testkit.Queue("t", clk)}}
	for i, title := range titles {
		g.rules.rules = append(g.rules.rules, store.AlertRule{ID: "arl_" + title, Version: 1, AlertRule: domain.AlertRule{Title: title,
			Measure: domain.ErrorRate, Window: 10 + i, For: 1, Op: "above", Threshold: 0.2, Severity: "warning", Enabled: true}})
	}
	g.Judge = g.copy("cpy_a")
	return g
}

// copy is one more copy of the service, on the same stores.
func (g *judging) copy(holder string) *Judge {
	return &Judge{Rules: g.rules, Traces: g.numbers, Queue: g.queue, Clock: g.clock, Holder: holder,
		Waiting: func(context.Context) (queue.Waiting, error) { return g.waiting, g.silent }}
}

// minutes runs a round in each of n minutes.
func (g *judging) minutes(t *testing.T, n int) {
	t.Helper()
	for range n {
		require.NoError(t, g.Round(t.Context()))
		g.clock.Add(time.Minute)
	}
}

func (g *judging) told() []string {
	var out []string
	for _, s := range g.queue.Sent("") {
		var d struct{ Key string }
		_ = json.Unmarshal(s.Data, &d)
		out = append(out, strings.TrimPrefix(s.Subject, "odin.saga.alert.")+" "+d.Key)
	}
	return out
}

// A window is judged two minutes after its end, once, over whole minutes.
func TestJudge_Window(t *testing.T) {
	g := judge(t, "a")
	for range 5 {
		require.NoError(t, g.Round(t.Context()))
		g.clock.Add(10 * time.Second) // still the same minute
	}
	to := time.Date(2026, 12, 24, 11, 58, 0, 0, time.UTC)
	require.Equal(t, []asked{{"a", to.Add(-10 * time.Minute), to}}, g.numbers.asked)
	g.clock.Add(10 * time.Second)
	require.NoError(t, g.Round(t.Context()))
	require.Equal(t, to.Add(time.Minute), g.numbers.asked[1].to)
}

func TestJudge_NothingToDo_TakesNoLease(t *testing.T) {
	g := judge(t, "a")
	g.rules.rules[0].Enabled = false
	g.minutes(t, 3)
	require.Empty(t, g.numbers.asked, "a rule that is switched off is not judged")
	require.Zero(t, g.rules.claims)
	require.Zero(t, g.numbers.probes)
}

func TestJudge_OneCopy(t *testing.T) {
	g := judge(t, "a", "b")
	other := g.copy("cpy_b")
	require.NoError(t, g.Round(t.Context()))
	require.Equal(t, "a b", g.numbers.titles())
	g.clock.Add(time.Minute)
	require.NoError(t, other.Round(t.Context()))
	require.Empty(t, g.numbers.titles(), "another copy holds the work")
	g.clock.Add(time.Minute)
	require.NoError(t, other.Round(t.Context()))
	require.Equal(t, "a b", g.numbers.titles(), "a copy that is gone does not hold it for ever")
}

// A copy that slept through its lease finds that another has done the work: what it found is not kept and not told.
func TestJudge_LostLease_KeepsAndTellsNothing(t *testing.T) {
	g := judge(t, "a")
	g.minutes(t, 1)
	other := g.copy("cpy_b")
	before := g.numbers.value
	g.numbers.value = func(ctx context.Context, title string) (*float64, error) {
		g.numbers.value = constant(0.1)
		g.clock.Add(leaseLife)
		require.NoError(t, other.Round(ctx))
		return before(ctx, title)
	}
	require.NoError(t, g.Round(t.Context()))
	got := g.rules.state("arl_a").State
	require.NotNil(t, got.Value)
	require.InDelta(t, 0.1, *got.Value, 0, "the value is that of the copy that holds the work")
	require.False(t, got.Firing)
	require.Empty(t, g.told())
}

// Near the end of its lease a copy begins nothing more, and the rules that waited longest come first next time.
func TestJudge_TimeOfARound(t *testing.T) {
	titles := strings.Fields("a b c d e f g h i j k l m n o")
	g := judge(t, titles...)
	g.numbers.value = func(ctx context.Context, title string) (*float64, error) {
		g.clock.Add(6 * time.Second)
		return constant(0.1)(ctx, title)
	}
	start := g.clock.Now()
	require.NoError(t, g.Round(t.Context()))
	require.LessOrEqual(t, g.clock.Now().Sub(start), judgeFor+6*time.Second)
	require.Equal(t, "a b c d e f g", g.numbers.titles())
	require.EqualValues(t, 8, g.Late.Load())
	require.NoError(t, g.Round(t.Context()))
	require.Equal(t, "h i j k l m n", g.numbers.titles())
	require.NoError(t, g.Round(t.Context()))
	require.Equal(t, "o a b c d e f", g.numbers.titles())
}

func TestJudge_BadRule_StopsNoOther(t *testing.T) {
	g := judge(t, "bad", "good")
	bad := tooMuch(t)
	g.numbers.value = func(ctx context.Context, title string) (*float64, error) {
		if title == "bad" {
			return nil, bad
		}
		return constant(0.1)(ctx, title)
	}
	var tried []int
	for minute := range 40 {
		require.NoError(t, g.Round(t.Context()))
		got := g.numbers.titles()
		require.Contains(t, got, "good", "minute %d", minute)
		if strings.Contains(got, "bad") {
			tried = append(tried, minute)
		}
		g.clock.Add(time.Minute)
	}
	require.Equal(t, []int{0, 1, 3, 7, 15, 23, 31, 39}, tried, "each time later, and at the latest after eight minutes")
	require.Positive(t, g.rules.state("arl_bad").Failures)
	require.Empty(t, g.rules.state("arl_bad").State.Result, "a rule that fails has no answer")

	g.numbers.value = constant(0.1)
	g.minutes(t, 8)
	require.Zero(t, g.rules.state("arl_bad").Failures)
	require.Equal(t, domain.HoldsNot, g.rules.state("arl_bad").State.Result)
}

// An error that is not of the rule itself is the store's when that does not answer either.
func TestJudge_StoreAway_NothingIsJudged(t *testing.T) {
	g := judge(t, "a", "b")
	g.minutes(t, 3)
	require.Equal(t, []string{"raised saga.rule.arl_a", "raised saga.rule.arl_b"}, g.told())
	g.numbers.titles()

	g.numbers.away = errs.New("store_unavailable")
	for range 10 {
		require.Error(t, g.Round(t.Context()))
		g.clock.Add(time.Minute)
	}
	require.Empty(t, g.numbers.titles(), "the store is asked once a round and not once a rule")
	// It goes away in the middle of a round.
	g.numbers.away = nil
	g.numbers.value = func(context.Context, string) (*float64, error) {
		g.numbers.away = errs.New("store_unavailable")
		return nil, g.numbers.away
	}
	require.Error(t, g.Round(t.Context()))
	require.Equal(t, "a", g.numbers.titles())
	for _, id := range []string{"arl_a", "arl_b"} {
		r := g.rules.state(id)
		require.True(t, r.State.Firing, "an alert does not end because nobody can look")
		require.Zero(t, r.Failures, "no rule is put off for it")
	}
	require.Len(t, g.told(), 2)

	// Back again: the newest window is judged once, and the others are said to be missed.
	g.clock.Add(time.Minute)
	g.numbers.away, g.numbers.value = nil, constant(0.5)
	require.NoError(t, g.Round(t.Context()))
	require.Equal(t, "a b", g.numbers.titles())
	require.Equal(t, int64(11), g.rules.state("arl_a").State.Skipped)
	require.Len(t, g.told(), 2, "and it is not told again")
}

// An error of one statement with a store that answers is the rule's own.
func TestJudge_UnknownError_IsTheRules(t *testing.T) {
	g := judge(t, "a", "b")
	g.numbers.value = func(ctx context.Context, title string) (*float64, error) {
		if title == "a" {
			return nil, errs.New("store_unavailable")
		}
		return constant(0.1)(ctx, title)
	}
	require.NoError(t, g.Round(t.Context()))
	require.Equal(t, "a b", g.numbers.titles())
	require.Equal(t, int64(1), g.rules.state("arl_a").Failures)
}

// While spans of a window can still wait in the queue the window is not judged: half of it says nothing.
func TestJudge_WriterBehind_WindowIsNotJudged(t *testing.T) {
	to := someTime.Truncate(time.Minute).Add(-Settle)
	for name, c := range map[string]struct {
		waiting queue.Waiting
		silent  error
		want    string
	}{
		"sent within a minute of the end": {waiting: queue.Waiting{Oldest: to.Add(time.Minute)}, want: "scores"},
		"sent before the end":             {waiting: queue.Waiting{Oldest: to.Add(-time.Hour)}, want: "scores"},
		"nobody knows":                    {silent: errs.New("queue_unavailable"), want: "scores"},
		"only younger ones wait":          {waiting: queue.Waiting{Oldest: to.Add(time.Minute + time.Millisecond)}, want: "calls scores"},
		"nothing waits":                   {want: "calls scores"},
	} {
		t.Run(name, func(t *testing.T) {
			g := judge(t, "calls", "scores")
			g.rules.rules[1].Measure = domain.ScoreAverage
			g.waiting, g.silent = c.waiting, c.silent
			err := g.Round(t.Context())
			require.Equal(t, c.silent != nil, err != nil)
			require.Equal(t, c.want, g.numbers.titles())
			require.Equal(t, c.want == "scores", g.rules.state("arl_calls").State.Judged.IsZero())
			require.Zero(t, g.rules.state("arl_calls").Failures)
		})
	}
}

func TestJudge_QueueAway_ToldLaterInOrder(t *testing.T) {
	g := judge(t, "a")
	g.queue.SetDown(true)
	require.NoError(t, g.Round(t.Context()))
	g.clock.Add(time.Minute)
	require.Error(t, g.Round(t.Context()), "it opened, and nobody could be told")
	g.clock.Add(time.Minute)
	require.True(t, g.rules.state("arl_a").State.Firing)
	g.numbers.value = constant(0.1)
	for range 8 {
		require.Error(t, g.Round(t.Context()))
		g.clock.Add(time.Minute)
	}
	require.False(t, g.rules.state("arl_a").State.Firing, "the rules are judged meanwhile")
	require.Empty(t, g.told())
	g.queue.SetDown(false)
	g.minutes(t, 3)
	require.Equal(t, []string{"raised saga.rule.arl_a", "cleared saga.rule.arl_a"}, g.told())
}

// What an alert says is numbers and the rule's id: Odin mails it and sends it to the webhooks.
func TestJudge_WhatIsTold(t *testing.T) {
	g := judge(t, "errors", "cost")
	for i := range g.rules.rules {
		g.rules.rules[i].Filter = domain.AlertFilter{Name: []string{"hushname"}, Tags: domain.Pairs{"hushtag": "hushvalue"}}
	}
	g.rules.rules[1].Measure, g.rules.rules[1].Threshold = domain.CostPerHour, 5_000_000
	g.rules.rules[1].Severity = "critical"
	g.numbers.value = func(ctx context.Context, title string) (*float64, error) {
		return constant(map[string]float64{"errors": 0.25, "cost": 7_500_000.4}[title])(ctx, title)
	}
	g.minutes(t, 2)
	sent := g.queue.Sent("odin.saga.alert.raised")
	require.Len(t, sent, 2)
	require.JSONEq(t, `{"key":"saga.rule.arl_errors","severity":"warning","data":{"rule":"arl_errors","value":0.25,"threshold":0.2}}`,
		string(sent[0].Data))
	require.JSONEq(t, `{"key":"saga.rule.arl_cost","severity":"critical","data":{"rule":"arl_cost","value":7500000.4,"threshold":5000000,
		"amount_credits":7500000,"limit_credits":5000000}}`, string(sent[1].Data), "a mail shows credits as money")
	require.Nil(t, sent[0].Actor, "nobody did it")
	g.numbers.value = func(context.Context, string) (*float64, error) { return nil, nil }
	g.minutes(t, 7)
	sent = g.queue.Sent("odin.saga.alert.cleared")
	require.Len(t, sent, 2)
	require.JSONEq(t, `{"key":"saga.rule.arl_errors","severity":"warning","data":{"rule":"arl_errors","threshold":0.2}}`, string(sent[0].Data))
}

// Who made, changed or deleted a rule stands in the record of events.
func TestJudge_TellsWhoChangedARule(t *testing.T) {
	g := judge(t)
	g.rules.news = []store.AlertNews{{ID: "1", Rule: "arl_x", What: "changed", Data: `{"rule":"arl_x","fields":["threshold"]}`,
		Actor: queue.Actor{Kind: "user", ID: "usr_1"}}}
	require.NoError(t, g.Round(t.Context()))
	sent := g.queue.Sent("odin.saga.alert_rule.changed")
	require.Len(t, sent, 1)
	require.JSONEq(t, `{"rule":"arl_x","fields":["threshold"]}`, string(sent[0].Data))
	require.Equal(t, &queue.Actor{Kind: "user", ID: "usr_1"}, sent[0].Actor)
	require.Empty(t, g.rules.news)
}

// A service that is told to stop does not blame the rule it was looking at, and leaves the work to another at once.
func TestJudge_Run_StopsAndGivesTheLeaseBack(t *testing.T) {
	g := judge(t, "a")
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	g.numbers.value = func(ctx context.Context, _ string) (*float64, error) {
		stop()
		<-ctx.Done()
		return nil, errors.Join(errs.New("store_unavailable"), ctx.Err())
	}
	var ready bool
	tick := make(chan time.Time)
	done := make(chan struct{})
	go func() {
		defer close(done)
		g.Run(ctx, func() bool { was := ready; ready = true; return was }, tick)
	}()
	tick <- time.Time{} // it was not ready at the start, and is now
	<-done
	require.Equal(t, "a", g.numbers.titles())
	require.Zero(t, g.rules.state("arl_a").Failures)
	other := g.copy("cpy_b")
	g.numbers.value = constant(0.1)
	require.NoError(t, other.Round(t.Context()))
	require.Equal(t, "a", g.numbers.titles(), "no wait for the lease of a copy that ended")
}
