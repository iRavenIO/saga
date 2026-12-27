package query

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ownClock is the clock of one copy: that of the stores, and off by so much.
type ownClock struct {
	*testkit.FakeClock
	off time.Duration
}

func (c *ownClock) Now() time.Time { return c.FakeClock.Now().Add(c.off) }

// copyOff is a copy whose clock is off by so much.
func (g *judging) copyOff(holder string, off time.Duration) (*Judge, *ownClock) {
	own := &ownClock{g.clock, off}
	j := g.copy(holder)
	j.Clock = own
	return j, own
}

// never notes the first time that a time of a rule went back, or that a window was judged before its end and the time to
// settle.
func (g *judging) never(was store.AlertRule, first *string) store.AlertRule {
	is, wrong := g.rules.state(was.ID), ""
	if is.State.Judged.Before(was.State.Judged) {
		wrong = fmt.Sprintf("the last judged window goes back from %v to %v", was.State.Judged, is.State.Judged)
	}
	if is.State.Told.Before(was.State.Told) {
		wrong = fmt.Sprintf("the time of telling goes back from %v to %v", was.State.Told, is.State.Told)
	}
	for _, a := range g.numbers.asked {
		if a.to.After(g.clock.Now().Add(-Settle)) {
			wrong = fmt.Sprintf("at %v the window to %v is judged", g.clock.Now(), a.to)
		}
	}
	g.numbers.asked = nil
	*first = cmp.Or(*first, wrong)
	return is
}

// A copy whose clock is wrong works beside one that is right, for as long as an alert is due. The rule is raised once and
// told once, the right copy misses no window, and the wrong one does no work of the rules at all.
func TestJudge_CopyWithAWrongClock_SilencesNothing(t *testing.T) {
	for name, off := range map[string]time.Duration{"72 h ahead": 72 * time.Hour, "72 h behind": -72 * time.Hour, "10 min ahead": 10 * time.Minute} {
		for _, when := range []string{"the whole hour", "ten minutes of it"} {
			t.Run(name+", "+when, func(t *testing.T) {
				g := judge(t, "a")
				right, _ := g.copyOff("cpy_right", 0)
				wrong, own := g.copyOff("cpy_wrong", off)
				was := g.rules.state("arl_a")
				start, worked, broken := g.clock.Now(), int64(0), ""
				for g.clock.Now().Before(start.Add(59 * time.Minute)) {
					passed := g.clock.Now().Sub(start)
					own.off = off
					if when != "the whole hour" && (passed < 20*time.Minute || passed >= 30*time.Minute) {
						own.off = 0
					}
					// Each is the first one to look in half of the turns.
					first, second := wrong, right
					if passed%(2*JudgeEvery) == 0 {
						first, second = right, wrong
					}
					before := wrong.Judged.Load()
					require.NoError(t, first.Round(t.Context()))
					require.NoError(t, second.Round(t.Context()))
					if own.off != 0 {
						worked += wrong.Judged.Load() - before
					}
					was = g.never(was, &broken)
					g.clock.Add(JudgeEvery)
				}
				assert.Equal(t, []string{"raised saga.rule.arl_a"}, g.told())
				assert.True(t, was.State.Firing)
				assert.Zero(t, was.State.Skipped)
				assert.Zero(t, right.Skipped.Load())
				assert.Zero(t, worked, "the copy with the wrong clock judges")
				assert.Empty(t, broken)
			})
		}
	}
}

// Within what clocks may differ a copy works, and by the time of the trace store: no window is judged before its end and
// the time that its spans have to arrive.
func TestJudge_NoWindowBeforeItsEnd(t *testing.T) {
	for _, off := range []time.Duration{4 * time.Minute, -4 * time.Minute} {
		g := judge(t, "a")
		g.rules.rules[0].Op = "below"
		a, _ := g.copyOff("cpy_a", off)
		was, broken := g.rules.state("arl_a"), ""
		for range 60 {
			require.NoError(t, a.Round(t.Context()))
			was = g.never(was, &broken)
			require.Empty(t, broken)
			require.Equal(t, newest(g.clock.Now()), was.State.Judged, "and none later than it can be")
			g.clock.Add(JudgeEvery)
		}
		require.Positive(t, a.Judged.Load())
	}
}

// A copy that slept for hours with the value in its hand writes nothing when it wakes, also when nobody took its place.
func TestJudge_SleptPastItsLease_SavesNothing(t *testing.T) {
	g := judge(t, "a")
	before := g.numbers.value
	g.numbers.value = func(ctx context.Context, title string) (*float64, error) {
		g.clock.Add(3 * time.Hour)
		return before(ctx, title)
	}
	require.NoError(t, g.Round(t.Context()))
	require.Zero(t, g.rules.state("arl_a").State)
}

// A rule that the store refuses at a bound says so itself, and that is told once.
func TestJudge_PastItsBounds_TheRuleSaysSo(t *testing.T) {
	g := judge(t, "a")
	bad := tooMuch(t)
	g.numbers.value = func(context.Context, string) (*float64, error) { return nil, bad }
	g.minutes(t, 40)
	require.Positive(t, g.rules.state("arl_a").Failures)
	require.Equal(t, []string{"odin.saga.alert_rule.not_judged"}, g.subjects())
	require.JSONEq(t, `{"rule":"arl_a","reason":"too_much_data"}`, string(g.queue.Sent("")[0].Data))
}

func (g *judging) subjects() []string {
	var out []string
	for _, s := range g.queue.Sent("") {
		out = append(out, s.Subject)
	}
	return out
}

// A copy whose clock is off says so once an hour, and counts each round that it left out.
func TestJudge_ClockIsOff_IsSaidOnceAnHour(t *testing.T) {
	logs := &bytes.Buffer{}
	logx.Setup(logs, "query", false)
	t.Cleanup(func() { logx.Setup(os.Stdout, "", false) })
	g := judge(t, "a")
	wrong, _ := g.copyOff("cpy_wrong", -72*time.Hour)
	for range 150 {
		require.NoError(t, wrong.Round(t.Context()))
		g.clock.Add(time.Minute)
	}
	require.Equal(t, 3, strings.Count(logs.String(), `"alert_rules.clock_off"`))
	require.EqualValues(t, 150, wrong.ClockOff.Load())
	require.Zero(t, g.rules.claims)
	require.Empty(t, g.numbers.asked)
}

// When the trace store does not say what time it is, nothing is done, not even telling, and that is counted.
func TestJudge_NoTime_NoWork(t *testing.T) {
	g := judge(t, "a")
	g.waits(1)
	g.numbers.away = errs.New("store_unavailable")
	for range 3 {
		require.Error(t, g.Round(t.Context()))
	}
	require.EqualValues(t, 3, g.NoTime.Load())
	require.Zero(t, g.rules.claims)
	require.Empty(t, g.told())
	g.numbers.away = nil
	require.NoError(t, g.Round(t.Context()))
	require.Len(t, g.told(), 1)
}

// The wait for an answer of the store is not taken for a clock that is wrong.
func TestJudge_SlowAnswer_IsNoWrongClock(t *testing.T) {
	g := judge(t, "a")
	a, own := g.copyOff("cpy_a", 0)
	a.Traces = &slowTime{g.numbers, func() { own.off += 10 * time.Minute }}
	require.NoError(t, a.Round(t.Context()))
	require.Zero(t, a.ClockOff.Load())
}

type slowTime struct {
	*numbers
	passes func()
}

func (s *slowTime) Now(ctx context.Context) (time.Time, error) {
	defer s.passes()
	return s.numbers.Now(ctx)
}

// Marks from a time in which the clock of the store itself was wrong. The lease and the wait of a failure are not
// believed. The last window never goes back: such a rule stands still, and the log says so once an hour.
func TestJudge_TheStoreWasAhead(t *testing.T) {
	logs := &bytes.Buffer{}
	logx.Setup(logs, "query", false)
	t.Cleanup(func() { logx.Setup(os.Stdout, "", false) })
	const ahead = 72 * time.Hour
	g := judge(t, "good", "bad")
	bad := tooMuch(t)
	g.numbers.value = func(ctx context.Context, title string) (*float64, error) {
		if title == "bad" {
			return nil, bad
		}
		return constant(0.1)(ctx, title)
	}
	g.clock.Add(ahead)
	require.NoError(t, g.Round(t.Context()))
	g.clock.Add(-ahead)
	g.numbers.titles()
	g.numbers.value = constant(0.1)
	was, other := g.rules.state("arl_good").State, g.copy("cpy_b")
	for range 90 {
		require.NoError(t, other.Round(t.Context()))
		g.clock.Add(time.Minute)
	}
	require.Equal(t, strings.TrimSpace(strings.Repeat("bad ", 90)), g.numbers.titles())
	require.Equal(t, was, g.rules.state("arl_good").State)
	require.Equal(t, 2, strings.Count(logs.String(), `"alert_rules.judged_ahead"`))
}
