package ingest

import (
	"context"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/stretchr/testify/require"
)

type at time.Time

func (c *at) Now() time.Time { return time.Time(*c) }

type sent struct{ all []string }

func (s *sent) Publish(_ context.Context, subject string, _ queue.Actor, data any) error {
	s.all = append(s.all, subject+" "+data.(map[string]any)["key"].(string))
	return nil
}

func TestBehindAlert(t *testing.T) {
	start := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	now := at(start)
	w := queue.Waiting{Oldest: start, OldestSequence: 1, First: 1}
	out := &sent{}
	a := &Alerter{Queue: out, Clock: &now, Read: func(context.Context) (queue.Waiting, error) { return w, nil }}
	check := func() []string {
		t.Helper()
		out.all = nil
		require.NoError(t, a.Check(t.Context()))
		return out.all
	}

	now = at(start.Add(5 * time.Minute))
	require.Empty(t, check())
	now = at(start.Add(5*time.Minute + time.Second))
	require.Equal(t, []string{"odin.saga.alert.raised saga.ingest.behind"}, check())
	require.Empty(t, check(), "raised once")
	w = queue.Waiting{First: 1, Delivered: 3}
	require.Equal(t, []string{"odin.saga.alert.cleared saga.ingest.behind"}, check())
}

func TestDroppedAlert(t *testing.T) {
	now := at(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))
	out := &sent{}
	var w queue.Waiting
	a := &Alerter{Queue: out, Clock: &now, Read: func(context.Context) (queue.Waiting, error) { return w, nil }}
	check := func(next queue.Waiting) []string {
		t.Helper()
		w, out.all = next, nil
		require.NoError(t, a.Check(t.Context()))
		return out.all
	}
	raised, cleared := []string{"odin.saga.alert.raised saga.ingest.dropped"}, []string{"odin.saga.alert.cleared saga.ingest.dropped"}

	require.Empty(t, check(queue.Waiting{First: 50}), "a new consumer has lost nothing")
	require.Empty(t, check(queue.Waiting{First: 50, Delivered: 60, Oldest: time.Time(now), OldestSequence: 55}))
	// Given to the writer, not acknowledged, and gone.
	require.Equal(t, raised, check(queue.Waiting{First: 58, Delivered: 60, Oldest: time.Time(now), OldestSequence: 58}))
	require.Equal(t, cleared, check(queue.Waiting{First: 58, Delivered: 70}))
	// Never given to the writer, seen also after a restart.
	a = &Alerter{Queue: out, Clock: &now, Read: a.Read}
	require.Equal(t, raised, check(queue.Waiting{First: 90, Delivered: 70}))
}

// A stream of commands removes what was acknowledged. The queue then gives no first message.
func TestDroppedAlert_AcknowledgedMessagesAreNoLoss(t *testing.T) {
	now := at(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))
	out := &sent{}
	w := queue.Waiting{Delivered: 60, Oldest: time.Time(now), OldestSequence: 5}
	a := &Alerter{Queue: out, Clock: &now, Read: func(context.Context) (queue.Waiting, error) { return w, nil }}
	require.NoError(t, a.Check(t.Context()))
	w = queue.Waiting{Delivered: 90, Oldest: time.Time(now), OldestSequence: 80}
	require.NoError(t, a.Check(t.Context()))
	require.Empty(t, out.all)
}

// A clock up to 10 minutes ahead must not raise the alert: its spans are written before they are behindAfter old.
func TestLater_ClockTenMinutesAheadStaysUnderTheAlert(t *testing.T) {
	require.LessOrEqual(t, later(10*time.Minute), behindAfter)
	require.Equal(t, time.Minute, later(6*time.Minute))
}

// The queue passes over what was given to the writer and removed by its age as over what was acknowledged.
func TestDroppedAlert_RemovedByAgeWithoutAGap(t *testing.T) {
	start := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	now := at(start)
	out := &sent{}
	w := queue.Waiting{Delivered: 5, Oldest: start, OldestSequence: 1}
	a := &Alerter{Queue: out, Clock: &now, Kept: time.Hour, Read: func(context.Context) (queue.Waiting, error) { return w, nil }}
	check := func() []string {
		t.Helper()
		out.all = nil
		require.NoError(t, a.Check(t.Context()))
		return out.all
	}
	require.Empty(t, check())
	now = at(start.Add(time.Hour))
	w = queue.Waiting{Delivered: 5}
	require.Contains(t, check(), "odin.saga.alert.raised saga.ingest.dropped")
	require.NotContains(t, check(), "odin.saga.alert.raised saga.ingest.dropped", "counted once")
}

// What was removed before the start is seen before the writer takes a message and passes over it.
func TestDroppedAlert_GapAtTheStart_SeenBeforeTheWriterTakes(t *testing.T) {
	now := at(time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC))
	out := &sent{}
	w := queue.Waiting{First: 90, Delivered: 70}
	a := &Alerter{Queue: out, Clock: &now, Read: func(context.Context) (queue.Waiting, error) { return w, nil }}
	took := false
	a.Start(t.Context(), func() {
		took = true
		require.Equal(t, []string{"odin.saga.alert.raised saga.ingest.dropped"}, out.all)
	})
	require.True(t, took)
}
