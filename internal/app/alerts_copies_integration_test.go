//go:build integration

package app

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/stretchr/testify/require"
)

// between is the rules with something that happens right before a claim or a save, once, as another copy or a person
// would do it.
type between struct {
	*store.AlertRules
	claiming, saving func()
}

func onlyOnce(f *func()) {
	if g := *f; g != nil {
		*f = nil
		g()
	}
}

func (b *between) Claim(ctx context.Context, holder string, now time.Time, life time.Duration) (int64, bool, error) {
	onlyOnce(&b.claiming)
	return b.AlertRules.Claim(ctx, holder, now, life)
}

func (b *between) Save(ctx context.Context, fence int64, now time.Time, r store.AlertRule, next domain.AlertState, news, data string) (bool, error) {
	onlyOnce(&b.saving)
	return b.AlertRules.Save(ctx, fence, now, r, next, news, data)
}

// fixed answers every rule with one value.
type fixed struct {
	timed
	v float64
}

func (a *alerting) fixed(v float64) *fixed { return &fixed{a.readsBy(nil), v} }

func (f *fixed) Measure(context.Context, domain.AlertRule, time.Time, time.Time) (*float64, error) {
	v := f.v
	return &v, nil
}

// Two copies on the real store: B reads the rules, A judges the window before, opens the alert and gives the work back,
// then B claims. The receiver hears of the alert once, and of its end.
func TestRules_TwoCopiesInterleaved(t *testing.T) {
	for name, after := range map[string]float64{"it goes on": 0.5, "it is over at once": 0.1} {
		t.Run(name, func(t *testing.T) {
			a := alerts(t)
			r := a.rule(t, nil)
			value := a.fixed(0.5)
			a.judge.Traces = value
			a.rounds(t, 1)
			other, rules := a.copy("cpy_b"), &between{AlertRules: a.rules}
			other.Rules, other.Traces = rules, value
			a.heard(t)
			rules.claiming = func() {
				a.clock.Add(-time.Minute)
				require.NoError(t, a.judge.Round(t.Context()))
				require.NoError(t, a.rules.Release(t.Context(), "cpy_a"))
				a.clock.Add(time.Minute)
				value.v = after
			}
			a.clock.Add(time.Minute)
			other.Queue = a.told
			require.NoError(t, other.Round(t.Context()))
			require.True(t, a.state(t, r.ID).State.Firing, "what the other copy found is written over")
			for range 20 {
				a.clock.Add(time.Minute)
				require.NoError(t, other.Round(t.Context()))
			}
			value.v = 0.1
			for range 10 {
				a.clock.Add(time.Minute)
				require.NoError(t, other.Round(t.Context()))
			}
			ids := a.told.ids
			require.Equal(t, []string{"alert.raised " + r.ID, "alert.cleared " + r.ID}, a.heard(t))
			require.Len(t, slices.Compact(ids), 2)
		})
	}
}

// A rule that is changed or deleted between the read and the write is not judged by what it was.
func TestRules_ChangedBetweenReadAndSave(t *testing.T) {
	a := alerts(t)
	r := a.rule(t, func(r *domain.AlertRule) { r.For = 1 })
	rules := &between{AlertRules: a.rules}
	a.judge.Rules, a.judge.Traces = rules, a.fixed(0.5)
	a.rounds(t, 1)
	a.heard(t)
	by := queue.Actor{Kind: "user", ID: "usr_admin"}
	rules.saving = func() {
		_, err := a.rules.Change(t.Context(), r.ID, r.Version, func(r *domain.AlertRule) error { r.Threshold = 0.9; return nil }, by)
		require.NoError(t, err)
	}
	require.NoError(t, a.judge.Round(t.Context()))
	s := a.state(t, r.ID).State
	require.False(t, s.Firing)
	require.Equal(t, domain.HoldsNot, s.Result, "the round reads again and judges the rule as it is now")
	require.Equal(t, []string{"alert_rule.changed " + r.ID}, a.heard(t))

	a.clock.Add(time.Minute)
	rules.saving = func() { require.NoError(t, a.rules.Delete(t.Context(), r.ID, by)) }
	require.NoError(t, a.judge.Round(t.Context()))
	require.Equal(t, []string{"alert_rule.deleted " + r.ID}, a.heard(t))
}

// wrong is a clock that is off by so much.
type wrong struct {
	*testkit.FakeClock
	off time.Duration
}

func (w wrong) Now() time.Time { return w.FakeClock.Now().Add(w.off) }

// A copy with a wrong clock runs beside a right one on the real store: the alert is raised once, no window is missed, and
// the wrong copy never has the lease.
func TestRules_CopyWithAWrongClock(t *testing.T) {
	for _, off := range []time.Duration{72 * time.Hour, -72 * time.Hour, 10 * time.Minute} {
		t.Run(off.String(), func(t *testing.T) {
			a := alerts(t)
			r := a.rule(t, nil)
			a.judge.Traces = a.fixed(0.5)
			other := a.copy("cpy_wrong")
			other.Traces, other.Clock, other.Queue = a.fixed(0.5), wrong{a.clock, off}, a.told
			for range 59 {
				require.NoError(t, other.Round(t.Context()))
				require.NoError(t, a.judge.Round(t.Context()))
				a.clock.Add(time.Minute)
			}
			require.Equal(t, []string{"alert_rule.created " + r.ID, "alert.raised " + r.ID}, a.heard(t))
			require.Zero(t, a.state(t, r.ID).State.Skipped)
			require.Zero(t, other.Judged.Load())
			require.EqualValues(t, 59, other.ClockOff.Load())
			require.Equal(t, []string{"cpy_a 1"}, read(t, a.s.db, "SELECT holder || ' ' || fence FROM saga_lease"))
		})
	}
}

// A lease from a time in which the clock of the trace store itself was days ahead is not believed. One that lasts a
// little longer than it should is.
func TestRules_LeaseOfDays(t *testing.T) {
	const ahead = 72 * time.Hour
	a := alerts(t)
	a.clock.Add(ahead)
	first := a.claimed(t, "cpy_a", time.Minute)
	a.clock.Add(-ahead)
	require.Greater(t, a.claimed(t, "cpy_b", time.Minute), first)
	a.clock.Add(-domain.Skew)
	_, mine, err := a.rules.Claim(t.Context(), "cpy_c", a.clock.Now(), time.Minute)
	require.NoError(t, err)
	require.False(t, mine)
}

// The queue drops a second message with an id that it knows, so the news of a window has the id of that window: the
// hourly repeat of an open alert is no repeat of the message.
func TestRules_News_HasTheIDOfItsWindow(t *testing.T) {
	a := alerts(t)
	r := a.rule(t, nil)
	fence := a.claimed(t, "cpy_a", 2*time.Hour)
	raised := func() {
		t.Helper()
		_, err := a.s.db.Exec(t.Context(), rq.Stmt{SQL: "DELETE FROM saga_alert_news"})
		require.NoError(t, err)
		to := a.clock.Now().Truncate(time.Minute)
		done, err := a.rules.Save(t.Context(), fence, a.clock.Now(), r, domain.AlertState{Firing: true, Result: domain.Holds, Judged: to, Told: to}, domain.Raised, "{}")
		require.NoError(t, err)
		require.True(t, done)
		require.Equal(t, []string{fmt.Sprintf("%s:raised:%d", r.ID, to.UnixMilli())}, read(t, a.s.db, "SELECT id FROM saga_alert_news"))
		r = a.state(t, r.ID)
	}
	raised()
	a.clock.Add(domain.Remind)
	raised()
}

// meddling is a clock that does something when it is asked, which is after a rule was read and before it is written.
type meddling struct {
	now  time.Time
	then func()
}

func (m *meddling) Now() time.Time {
	onlyOnce(&m.then)
	return m.now
}

// Each statement that changes or deletes a rule names the tenant itself. Between the read and the write the rule goes
// to another tenant: then nothing of it is changed, deleted or told.
func TestRules_ChangeAndDelete_OfTheTenantAlone(t *testing.T) {
	a := alerts(t)
	by := queue.Actor{Kind: "user", ID: "usr_admin"}
	for _, do := range []string{"change", "delete"} {
		t.Run(do, func(t *testing.T) {
			r := a.opened(t)
			_, err := a.s.db.Exec(t.Context(), rq.Stmt{SQL: "DELETE FROM saga_alert_news"})
			require.NoError(t, err)
			mine := &store.AlertRules{DB: a.s.db, Tenant: a.s.stack.Tenant, Clock: &meddling{now: a.clock.Now(), then: func() {
				_, err := a.s.db.Exec(t.Context(), rq.Stmt{SQL: "UPDATE saga_alert_rule SET tenant_id = 'other' WHERE id = ?", Args: []any{r.ID}})
				require.NoError(t, err)
			}}}
			if do == "change" {
				_, err = mine.Change(t.Context(), r.ID, r.Version, func(r *domain.AlertRule) error { r.Threshold = 0.9; return nil }, by)
				require.ErrorIs(t, err, store.ErrNoRule)
			} else {
				require.NoError(t, mine.Delete(t.Context(), r.ID, by))
			}
			require.Equal(t, []string{"1 1 0.2"}, read(t, a.s.db,
				"SELECT version || ' ' || firing || ' ' || threshold FROM saga_alert_rule WHERE tenant_id = 'other' AND id = '"+r.ID+"'"))
			require.Empty(t, read(t, a.s.db, "SELECT what FROM saga_alert_news"))
		})
	}
}

// reader reads as a rule does, by the clock of the test.
func (a *alerting) reader() *chq.Reader {
	return &chq.Reader{In: here, Conn: func(context.Context) (chq.Querier, error) { return a.sent, nil }, Tenant: a.s.stack.Tenant,
		Limits: chq.ReadLimits, Clock: a.clock}
}

// A call that ended exactly between two windows is in one of them.
func TestRule_CallAtTheEdge_IsInOneWindow(t *testing.T) {
	a := alerts(t)
	edge := a.clock.Now().Add(-time.Hour)
	a.write(t, a.span("tr", "a", 0, func(s *domain.Span) { s.At, s.Ms = edge.Add(-7*time.Second), 7000 }))
	in := func(from, to time.Time) float64 {
		v, err := a.reader().Measure(t.Context(), domain.AlertRule{Measure: domain.CallsPerMinute, Window: 1}, from, to)
		require.NoError(t, err)
		return *v
	}
	require.Zero(t, in(edge.Add(-time.Minute), edge))
	require.InDelta(t, 1, in(edge, edge.Add(time.Minute)), 0)
}

// months writes n calls over 25 days with ids of traces in no order, as real ones are, and lets the store merge them.
func (a *alerting) months(t *testing.T, n int) {
	t.Helper()
	const step = 100_000 // a million at once take 1.5 GiB of the store's memory
	apart := (25 * 24 * time.Hour / time.Duration(n)).Microseconds()
	for from := 0; from < n; from += step {
		require.NoError(t, a.s.trace.Exec(t.Context(), fmt.Sprintf(`INSERT INTO {saga}.span (tenant, trace, span, kind, name, source, at, ms, status, level,
			written_at, content_until, row_until) SELECT ?, toString(generateUUIDv4()), 'a', 'call', 'chat', 'huginn',
			fromUnixTimestamp64Milli(toInt64(? - intDiv(number * %d, 1000))), 100, 'ok', 'facts', now64(3), now() + INTERVAL 1 DAY,
			now() + INTERVAL 2 DAY FROM numbers(%d, %d)`, apart, from, min(step, n-from)), a.s.stack.Tenant, a.now.UnixMilli()))
	}
	for _, table := range a.s.rows(t, `SELECT name, name FROM system.tables WHERE database = '{saga}' AND name IN ('span', 'call_end')`) {
		require.NoError(t, a.s.trace.Exec(t.Context(), "OPTIMIZE TABLE {saga}."+table[0]+" FINAL"))
	}
}

// planned counts the rows that the store means to read for the next statements.
func (a *alerting) planned(t *testing.T) func() uint64 {
	t.Helper()
	var all uint64
	a.sent.before = func(ctx context.Context, q string, args []any) {
		rows, err := a.s.trace.Query(context.WithoutCancel(ctx), "EXPLAIN ESTIMATE "+q, args...)
		require.NoError(t, err)
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var database, table string
			var parts, n, marks uint64
			require.NoError(t, rows.Scan(&database, &table, &parts, &n, &marks))
			all += n
		}
		require.NoError(t, rows.Err())
	}
	return func() uint64 {
		n := all
		all = 0
		return n
	}
}

// The judge reads the minutes of its window and not the month, whatever order the traces have in the store.
func TestRule_ReadsItsWindowAlone(t *testing.T) {
	const total, granule = 1_000_000, 8192
	a := alerts(t)
	a.months(t, total)
	planned := a.planned(t)
	to := a.now.Add(-20 * time.Hour)
	v, err := a.reader().Measure(t.Context(), domain.AlertRule{Measure: domain.CallsPerMinute, Window: 10}, to.Add(-10*time.Minute), to)
	require.NoError(t, err)
	require.InDelta(t, float64(total)/(25*24*60), *v, 0.2)
	require.LessOrEqual(t, planned(), uint64(3*granule), "of %d rows", total)
}

// What a window costs in a store of so many spans: SAGA_MEASURE=1000000,10000000. It prints and holds to nothing.
func TestRule_CostOfAWindow(t *testing.T) {
	if !strings.Contains(os.Getenv(measure), "000") {
		t.Logf("NOT MEASURED: set %s=1000000,10000000 to time a window in stores of these sizes", measure)
		return
	}
	for _, size := range strings.Split(os.Getenv(measure), ",") {
		n, err := strconv.Atoi(size)
		require.NoError(t, err)
		t.Run(size, func(t *testing.T) {
			a := alerts(t)
			a.months(t, n)
			for _, window := range []int{10, 60, 1440} {
				rule := domain.AlertRule{Measure: domain.LatencyP95, Window: window}
				to := a.now.Add(-time.Hour)
				planned := a.planned(t)
				_, err := a.reader().Measure(t.Context(), rule, to.Add(-time.Duration(window)*time.Minute), to)
				rows := planned()
				a.sent.before = nil
				var took []time.Duration
				for range 7 {
					began := time.Now()
					_, err = a.reader().Measure(t.Context(), rule, to.Add(-time.Duration(window)*time.Minute), to)
					took = append(took, time.Since(began))
				}
				slices.Sort(took)
				t.Logf("| %d | %d min | %d | %d ms | %d ms | %v |", n, window, rows, took[3].Milliseconds(), took[6].Milliseconds(), err)
			}
			t.Logf("disk: %v", a.s.rows(t, `SELECT table, formatReadableSize(sum(bytes_on_disk)) FROM system.parts
				WHERE database = '{saga}' AND active GROUP BY table ORDER BY table`))
		})
	}
}

// The calls that were there before the migration are read as well, those of a copy of an older version too, and to run
// it again counts nothing twice.
func TestMigration_CallEnds_RowsFromBefore(t *testing.T) {
	a := alerts(t)
	for _, name := range []string{"call_end_fill", "call_end"} {
		require.NoError(t, a.s.trace.Exec(t.Context(), "DROP TABLE {saga}."+name+" SYNC"))
	}
	ended := a.clock.Now().Add(-time.Hour)
	call := func(id string) chq.Row {
		return a.span("tr_"+id, id, 0, func(s *domain.Span) { s.At = ended.Add(-time.Second) })
	}
	a.write(t, call("before"), a.span("tr_old", "old", 72*time.Hour, nil))
	for range 2 {
		for _, sql := range migration(t, "{saga}", "0007_call_end.sql") {
			require.NoError(t, a.s.trace.Exec(t.Context(), sql), sql)
		}
		a.write(t, call("after")) // the inserts name no column that is new, as those of an older copy
	}
	v, err := a.reader().Measure(t.Context(), domain.AlertRule{Measure: domain.CallsPerMinute, Window: 1}, ended.Add(-time.Minute), ended)
	require.NoError(t, err)
	require.InDelta(t, 2, *v, 0)
	require.Equal(t, []string{"after", "before"}, a.s.one(t, "SELECT DISTINCT span FROM {saga}.call_end ORDER BY span"),
		"a call that no window will look at again is not kept a second time")
}
