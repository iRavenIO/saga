package ingest

import (
	"context"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/stretchr/testify/require"
)

func took(d *queue.Delivery, at time.Time) { d.Arrived = at }

func stamp(t time.Time) string { return t.Format(time.RFC3339Nano) }

// far is a message that the queue took at arrived, of a span that began at at, sent at sent by the clock of its sender.
func far(t *testing.T, span string, at time.Time, ms int, sent string, arrived time.Time) *queue.Delivery {
	t.Helper()
	d := delivery(t, span, map[string]any{"at": stamp(at), "ms": ms})
	d.ID, d.At = "evt_"+span, sent
	took(d, arrived)
	return d
}

func (m *memory) times() map[string]time.Time {
	out := map[string]time.Time{}
	for _, r := range m.rows {
		out[r.Facts.Span] = r.At
	}
	return out
}

// A gateway whose clock is hours ahead must not keep its spans in the queue, where they would stop the alert rules on
// calls for as long. They are written at once, each at the time before its sending that its own clock tells.
func TestWrite_ClockFarAhead_IsNotBelieved(t *testing.T) {
	w, store := writer(t, "facts")
	now := w.Clock.Now().UTC().Truncate(time.Millisecond)
	const off = 2 * time.Hour
	require.NoError(t, w.Write(t.Context(), []*queue.Delivery{
		far(t, "told", now.Add(off-time.Minute), 40_000, stamp(now.Add(off)), now),
		far(t, "untold", now.Add(off), 7000, "no time", now),
		far(t, "odd", now.Add(off), 7000, stamp(now.AddDate(-1, 0, 0)), now),
		far(t, "edge", now.Add(domain.MaxAhead+domain.Skew), 1, stamp(now), now),
		far(t, "wrong", now.Add(off), domain.MaxMs+1, stamp(now.Add(off)), now),
		far(t, "never", now.Add(25*time.Hour), 1, stamp(now), now),
		far(t, "right", now.Add(-time.Second), 1, stamp(now), now),
	}))
	got := map[string]time.Duration{}
	for span, at := range store.times() {
		got[span] = now.Sub(at)
	}
	require.Equal(t, map[string]time.Duration{"told": time.Minute, "untold": 7 * time.Second, "odd": 7 * time.Second, "right": time.Second}, got,
		"one that is ahead by no more than the clocks may differ still waits until it can be written")
	require.EqualValues(t, 4, w.Ahead.Load(), "each is counted")
}

// After a backlog of three hours a call of then lands then, and not in the window that is judged now.
func TestWrite_ClockFarAhead_AfterABacklog(t *testing.T) {
	w, store := writer(t, "facts")
	now := w.Clock.Now().UTC().Truncate(time.Millisecond)
	arrived, off := now.Add(-3*time.Hour), 5*time.Hour
	require.NoError(t, w.Write(t.Context(), []*queue.Delivery{
		far(t, "a", arrived.Add(off-time.Minute), 1, stamp(arrived.Add(off)), arrived),
	}))
	require.Equal(t, map[string]time.Time{"a": arrived.Add(-time.Minute)}, store.times())
}

// The row of a span whose time was corrected keeps the time that was given, at every level, and nobody else can write
// such a mark.
func TestWrite_ClockFarAhead_TheRowSaysSo(t *testing.T) {
	for _, level := range []string{"facts", "content"} {
		w, store := writer(t, level)
		now := w.Clock.Now().UTC().Truncate(time.Millisecond)
		given := now.Add(2 * time.Hour)
		forged := far(t, "forged", now, 1, stamp(now), now)
		forged.Data = delivery(t, "forged", map[string]any{"cut": []string{"clock:2026-12-24T12:00:00.000Z"}}).Data
		require.NoError(t, w.Write(t.Context(), []*queue.Delivery{far(t, "a", given, 1, stamp(given), now), forged}))
		require.Len(t, store.rows, 2)
		require.Contains(t, store.rows[0].Cut, "clock:"+given.Format("2006-01-02T15:04:05.000Z"), level)
		for _, note := range store.rows[1].Cut {
			require.NotContains(t, note, "clock:", level)
		}
	}
}

// What decides is the clock of the sender, so all that one sender says of a trace is moved by the same time, the long
// call too that began when its clock was not yet past the bound.
func TestWrite_ClockFarAhead_TheSameShiftForEachOfASender(t *testing.T) {
	w, store := writer(t, "facts")
	now := w.Clock.Now().UTC().Truncate(time.Millisecond)
	const off = 12 * time.Minute
	sent := stamp(now.Add(off))
	require.NoError(t, w.Write(t.Context(), []*queue.Delivery{
		far(t, "long", now.Add(off-time.Hour), 3_600_000, sent, now),
		far(t, "middle", now.Add(off-4*time.Minute), 240_000, sent, now),
		far(t, "short", now.Add(off-time.Second), 1000, sent, now),
	}))
	require.Equal(t, map[string]time.Time{"long": now.Add(-time.Hour), "middle": now.Add(-4 * time.Minute), "short": now.Add(-time.Second)}, store.times())
}

// broken fails after the rows are written, as a store does that goes away in the middle.
type broken struct {
	*memory
	fails int
}

func (b *broken) Traces(context.Context, string, []string) error {
	if b.fails--; b.fails >= 0 {
		return context.DeadlineExceeded
	}
	return nil
}

// A message that comes again gives its span the same time, however late: the store then replaces the row by its equal.
func TestWrite_ClockFarAhead_ComesAgain_SameTime(t *testing.T) {
	for name, known := range map[string]bool{"the queue says when it took it": true, "it does not": false} {
		t.Run(name, func(t *testing.T) {
			w, store := writer(t, "facts")
			w.Store = &broken{store, 3}
			clk := w.Clock.(*testkit.FakeClock)
			now := clk.Now().UTC().Truncate(time.Millisecond)
			arrived := now
			if !known {
				arrived = time.Time{}
			}
			d := func() []*queue.Delivery {
				return []*queue.Delivery{far(t, "a", now.Add(11*time.Minute), 1000, stamp(now.Add(12*time.Minute)), arrived)}
			}
			for _, later := range []time.Duration{0, 5 * time.Second, 3 * time.Minute, 5 * time.Hour} {
				clk.Add(later)
				_ = w.Write(t.Context(), d())
			}
			require.Len(t, store.rows, 4)
			for _, r := range store.rows {
				require.Equal(t, now.Add(-time.Minute), r.At)
				require.Equal(t, store.rows[0].Cut, r.Cut)
			}
			if known {
				require.Zero(t, w.Undated.Load())
			} else {
				require.EqualValues(t, 4, w.Undated.Load(), "a time that is not the queue's is counted")
			}
		})
	}
}
