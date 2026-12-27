// Package opened records who gets the content of a trace of somebody else.
package opened

import (
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/chq"
)

const (
	// Subject is what is published: the actor, and a trace with its user. No content.
	Subject = "odin.saga.content.opened"
	// once is how long one actor and one trace make no second event, and most how many a copy remembers.
	once = 10 * time.Minute
	most = 10_000
	// took bounds the record of one answer, which the reading waits for.
	took = 2 * time.Second
)

// Record publishes what was opened. A nil Record records nothing.
type Record struct {
	Events queue.Publisher
	Clock  clock.Clock
	// Whose gives the user and the keys of traces.
	Whose func(ctx context.Context, traces []string) (map[string]chq.Whose, error)
	// Missed counts the openings that could not be recorded.
	Missed atomic.Int64

	mu   sync.Mutex
	seen map[string]time.Time
}

// fresh remembers a key, and says that it was not remembered.
func (r *Record) fresh(key string) bool {
	now := r.Clock.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if until, ok := r.seen[key]; ok && now.Before(until) {
		return false
	}
	if len(r.seen) >= most {
		maps.DeleteFunc(r.seen, func(_ string, until time.Time) bool { return !now.Before(until) })
	}
	if r.seen == nil || len(r.seen) >= most {
		r.seen = map[string]time.Time{}
	}
	r.seen[key] = now.Add(once)
	return true
}

func (r *Record) forget(keys ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, k := range keys {
		delete(r.seen, k)
	}
}

func actor(c credential.Caller) queue.Actor {
	if c.Kind == credential.Key {
		return queue.Actor{Kind: c.Kind, ID: c.Key}
	}
	return queue.Actor{Kind: c.Kind, ID: c.User}
}

// own says whether a trace is the caller's: that of their user, or one without a user that their key alone wrote. A
// trace of which nothing is known is not.
func own(c credential.Caller, w chq.Whose) bool {
	if w.User != "" {
		return c.User == w.User
	}
	return c.Key != "" && len(w.Keys) == 1 && w.Keys[0] == c.Key
}

func (r *Record) missed(ctx context.Context, n int) {
	r.Missed.Add(int64(n))
	logx.Event(ctx, "content.opening_not_recorded", logx.Count(n))
}

// Open records that the caller got content of these traces. It never stops the reading: what cannot be recorded is
// counted and logged.
func (r *Record) Open(ctx context.Context, c credential.Caller, traces ...string) {
	if r == nil || c.Kind == credential.Anonymous {
		return
	}
	by := actor(c)
	key := func(trace string) string { return by.Kind + " " + by.ID + " " + trace }
	var new []string
	for _, t := range traces {
		if t != "" && r.fresh(key(t)) {
			new = append(new, t)
		}
	}
	if len(new) == 0 {
		return
	}
	// A caller who leaves has been given the content all the same.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), took)
	defer cancel()
	whose, err := r.Whose(ctx, new)
	for i, t := range new {
		if err == nil {
			if own(c, whose[t]) {
				continue
			}
			err = r.Events.Publish(ctx, Subject, by, map[string]any{"trace": t, "user": whose[t].User})
		}
		if err != nil {
			// The next reading tries again.
			for _, rest := range new[i:] {
				r.forget(key(rest))
			}
			r.missed(ctx, len(new)-i)
			return
		}
	}
}

// File records that the caller got a file. traces gives those that show it. A file that a trace of the caller's shows
// is theirs already. One actor and one file are looked up once in the same time.
func (r *Record) File(ctx context.Context, c credential.Caller, sha string, traces func(context.Context) ([]string, error)) {
	if r == nil || c.Kind == credential.Anonymous {
		return
	}
	by := actor(c)
	key := by.Kind + " " + by.ID + " file " + sha
	if !r.fresh(key) {
		return
	}
	look, cancel := context.WithTimeout(context.WithoutCancel(ctx), took)
	defer cancel()
	list, err := traces(look)
	var whose map[string]chq.Whose
	if err == nil && len(list) > 0 {
		whose, err = r.Whose(look, list)
	}
	if err != nil {
		r.forget(key)
		r.missed(ctx, 1)
		return
	}
	if slices.ContainsFunc(list, func(t string) bool { return own(c, whose[t]) }) {
		return
	}
	before := r.Missed.Load()
	r.Open(ctx, c, list...)
	if r.Missed.Load() != before {
		r.forget(key)
	}
}
