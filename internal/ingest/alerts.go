package ingest

import (
	"cmp"
	"context"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
)

const (
	behindAfter = 5 * time.Minute
	// AlertEvery is how often the writer's place in the queue is looked at.
	AlertEvery = 30 * time.Second
)

// Alerter raises saga.ingest.behind and saga.ingest.dropped.
type Alerter struct {
	// Read says where the writer stands in the queue.
	Read  func(ctx context.Context) (queue.Waiting, error)
	Queue queue.Publisher
	Clock clock.Clock
	// Kept is how long the stream keeps a message; zero means that of the stream of commands.
	Kept time.Duration

	behind, dropped bool
	last            queue.Waiting
}

// Check looks once. A message was removed by age when the stream no longer keeps one that was still waiting at
// the last look, or one that the writer was never given. An acknowledged message leaves the stream too: the
// queue gives no First then, so such a gap is no loss. The number is told as "at_most": messages that were written
// in between, also just before their age removed them, are counted with the lost ones.
func (a *Alerter) Check(ctx context.Context) error {
	w, err := a.Read(ctx)
	if err != nil {
		return err
	}
	var lost uint64
	kept := cmp.Or(a.Kept, keptFor)
	// The queue passes over a message that was given to the writer and removed by its age as over an acknowledged
	// one: its places then show no gap. What the last look saw waiting, is gone now and is as old as the stream
	// keeps, was removed.
	aged := !a.last.Oldest.IsZero() && a.Clock.Now().Sub(a.last.Oldest) >= kept &&
		(w.Oldest.IsZero() || w.OldestSequence > a.last.OldestSequence)
	switch {
	case aged:
		next := w.OldestSequence
		if w.Oldest.IsZero() {
			next = max(w.First, w.Delivered+1)
		}
		if next > a.last.OldestSequence {
			lost = next - a.last.OldestSequence
		}
	case !a.last.Oldest.IsZero() && w.First > a.last.OldestSequence:
		lost = w.First - a.last.OldestSequence
	// After a restart there is no last look. A new consumer has been given nothing and has lost nothing.
	case w.Delivered > 0 && w.First > w.Delivered+1:
		lost = w.First - w.Delivered - 1
	}
	// The same removal is counted once.
	if lost > 0 && (aged || w.First != a.last.First) {
		if err := a.send(ctx, "raised", "saga.ingest.dropped", map[string]any{"at_most": lost}); err != nil {
			return err
		}
		a.dropped = true
	}
	var age time.Duration
	if !w.Oldest.IsZero() {
		age = a.Clock.Now().Sub(w.Oldest)
	}
	switch {
	case age > behindAfter:
		if !a.behind {
			if err := a.send(ctx, "raised", "saga.ingest.behind", map[string]any{"seconds": int(age.Seconds())}); err != nil {
				return err
			}
			a.behind = true
		}
	default:
		if a.behind {
			if err := a.send(ctx, "cleared", "saga.ingest.behind", map[string]any{}); err != nil {
				return err
			}
			a.behind = false
		}
		// The loss is over when the writer keeps up again and nothing more was removed.
		if a.dropped && lost == 0 {
			if err := a.send(ctx, "cleared", "saga.ingest.dropped", map[string]any{}); err != nil {
				return err
			}
			a.dropped = false
		}
	}
	a.last = w
	return nil
}

func (a *Alerter) send(ctx context.Context, what, key string, data map[string]any) error {
	logx.Event(ctx, "ingest.alert")
	return a.Queue.Publish(ctx, "odin.saga.alert."+what, queue.Actor{},
		map[string]any{"key": key, "severity": "warning", "data": data})
}

// Start looks once and then calls take, which takes the writer's messages: what was removed before this start is
// seen before the writer passes over it.
func (a *Alerter) Start(ctx context.Context, take func()) {
	if err := a.Check(ctx); err != nil && ctx.Err() == nil {
		logx.Event(ctx, "ingest.alert_not_checked", logx.ErrorKind("queue"))
	}
	take()
}

// Run checks until ctx ends.
func (a *Alerter) Run(ctx context.Context, ready func() bool) {
	tick := time.NewTicker(AlertEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if !ready() {
			continue
		}
		if err := a.Check(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "ingest.alert_not_checked", logx.ErrorKind("queue"))
		}
	}
}
