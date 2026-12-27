//go:build integration

package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/ingest"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

type testAlerts struct{ all []string }

func (s *testAlerts) Publish(_ context.Context, subject string, _ queue.Actor, data any) error {
	s.all = append(s.all, subject+" "+data.(map[string]any)["key"].(string))
	return nil
}

// alerts is what was sent about the writer's place in the queue.
func (p *pipeline) alerts(t *testing.T, a *ingest.Alerter, sent *testAlerts) []string {
	t.Helper()
	require.NoError(t, a.Check(t.Context()))
	return sent.all
}

func (p *pipeline) left(t *testing.T) uint64 {
	t.Helper()
	stream, err := p.js.Stream(t.Context(), p.stream)
	require.NoError(t, err)
	info, err := stream.Info(t.Context())
	require.NoError(t, err)
	return info.State.Msgs
}

func TestIngest_StoredSpan_MessageGoneFromTheStream(t *testing.T) {
	p := ingesting(t)
	p.publish(t, record("tr", "a", nil))
	require.EqualValues(t, 1, p.left(t))
	w := p.writer(chq.Spans{Conn: p.trace.Conn, In: here})
	p.start(t, w, nil, 0)
	p.drained(t)
	require.Equal(t, []string{"a"}, p.one(t, "SELECT span FROM {saga}.span"))
	for p.left(t) != 0 {
		time.Sleep(20 * time.Millisecond)
	}
	stream, err := p.js.Stream(t.Context(), p.stream)
	require.NoError(t, err)
	_, err = stream.GetLastMsgForSubject(t.Context(), p.subject)
	require.True(t, errors.Is(err, jetstream.ErrMsgNotFound), "%v", err)
}

// A span from a clock that is ahead waits, and the others of its batch do not wait with it. One that is further
// ahead than the stream keeps a message could never be written.
func TestIngest_SpanFromTheFuture_WaitsAndIsWritten(t *testing.T) {
	p := ingesting(t)
	at := func(d time.Duration) m { return m{"at": time.Now().Add(d).UTC().Format(time.RFC3339Nano)} }
	p.publish(t, record("tr", "soon", at(5*time.Minute+4*time.Second)))
	p.publish(t, record("tr", "never", at(25*time.Hour)))
	p.publish(t, record("tr", "now", nil))
	w := p.writer(chq.Spans{Conn: p.trace.Conn, In: here})
	p.start(t, w, nil, 0)
	spans := func() []string {
		return p.one(t, "SELECT arrayStringConcat(arraySort(groupUniqArray(span)), ',') FROM {saga}.span")
	}
	for p.left(t) != 1 {
		time.Sleep(20 * time.Millisecond)
	}
	require.Equal(t, []string{"now"}, spans())
	require.EqualValues(t, 1, w.Refused.Load(), "only the one that could never be written")

	// The one that waits is what waits, and nothing that was acknowledged before it counts as lost.
	sent := &testAlerts{}
	a := &ingest.Alerter{Queue: sent, Clock: clock.System{}, Read: func(ctx context.Context) (queue.Waiting, error) {
		return p.q.Waiting(ctx, p.stream, p.consumer, p.subject)
	}}
	require.Empty(t, p.alerts(t, a, sent))

	p.drained(t)
	require.Equal(t, []string{"now,soon"}, spans())
	require.EqualValues(t, 1, w.Refused.Load())
	require.Empty(t, p.alerts(t, a, sent))
}

// A gateway whose clock is hours ahead holds up nobody: its span is written at once, with the time of now, so nothing
// waits in the queue that would stop the alert rules.
func TestIngest_ClockHoursAhead_NothingWaits(t *testing.T) {
	p := ingesting(t)
	p.publish(t, record("tr", "far", m{"at": time.Now().Add(20 * time.Hour).UTC().Format(time.RFC3339Nano)}))
	w := p.writer(chq.Spans{Conn: p.trace.Conn, In: here})
	p.start(t, w, nil, 0)
	require.Eventually(t, func() bool {
		w, err := p.q.Waiting(t.Context(), p.stream, p.consumer, p.subject)
		return err == nil && w.Delivered > 0 && w.Oldest.IsZero()
	}, time.Minute, 50*time.Millisecond, "it waits")
	require.Equal(t, []string{"1"}, p.one(t, "SELECT toString(countIf(abs(dateDiff('second', at, now64(3))) < 600)) FROM {saga}.span"))
	require.EqualValues(t, 1, w.Ahead.Load())
	require.Zero(t, w.Refused.Load())
}
