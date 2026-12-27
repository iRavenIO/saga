package ingest

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/domain"
)

// What programs may send. The stream TRACE holds 2 GiB, and Huginn needs it too.
// Programs are refused once the oldest message has waited waitsAtMost, so what waits of theirs was sent within
// three windows of a minute at most: 960 MiB, which is less than half.
const (
	spansAMinute  = 120
	scoresAMinute = 120
	mediaAMinute  = 60
	// callerSpans is what the requests to /spans can hold. An OpenTelemetry request holds more spans, so the spans of
	// both routes are counted together.
	callerSpans = spansAMinute * mostSpans

	callerBytes = 32 << 20
	// keyBytes is for all keys of the installation together: none of them can take the quarter that is left for
	// users. All keys of one maker have at most half of it.
	keyBytes    = 240 << 20
	allBytes    = 320 << 20
	uploadBytes = 256 << 20
	waitsAtMost = 90 * time.Second
	// lookEvery is how often the queue is asked how long its oldest message has waited.
	lookEvery = 5 * time.Second
	// envelope is more than the queue adds to a record.
	envelope = 1 << 10
)

// Room bounds the bytes that programs send in a minute.
type Room struct {
	// Add adds to a count that ends after a while, and gives the sum.
	Add     func(ctx context.Context, key string, n int64) (int64, error)
	Clock   clock.Clock
	Waiting func(context.Context) (queue.Waiting, error)
	// The bounds of a minute: the records of one caller, those of all keys, those of all programs, and the uploads
	// of one caller.
	Caller, Keys, All, Upload int64

	mu     sync.Mutex
	looked time.Time
	behind error
	asking *question
}

// question is one question to the queue. All who come while it is asked wait for its answer.
type question struct {
	done   chan struct{}
	answer error
}

var addScript = cache.NewScript(`local n = redis.call('INCRBY', KEYS[1], ARGV[1])
if n == tonumber(ARGV[1]) then redis.call('PEXPIRE', KEYS[1], ARGV[2]) end
return n`)

// NewRoom counts in the cache, for all copies together.
func NewRoom(c cache.Client, clk clock.Clock, waiting func(context.Context) (queue.Waiting, error)) *Room {
	return &Room{Clock: clk, Waiting: waiting, Caller: callerBytes, Keys: keyBytes, All: allBytes, Upload: uploadBytes,
		Add: func(ctx context.Context, key string, n int64) (int64, error) {
			v, err := c.Run(ctx, addScript, []string{key}, n, (2 * time.Minute).Milliseconds())
			if err != nil {
				return 0, err
			}
			sum, ok := v.(int64)
			if !ok {
				return 0, errors.New("ingest: the cache gave no number")
			}
			return sum, nil
		}}
}

// open refuses a program while the writer is behind, or when that cannot be known. The queue is asked one question
// at a time, and nobody waits longer than one question takes: lookEvery at most.
func (r *Room) open(ctx context.Context) error {
	r.mu.Lock()
	if !r.looked.IsZero() && r.Clock.Now().Sub(r.looked) < lookEvery {
		defer r.mu.Unlock()
		return r.behind
	}
	q := r.asking
	if q == nil {
		q = &question{done: make(chan struct{})}
		r.asking = q
		r.mu.Unlock()
		r.ask(ctx, q)
		return q.answer
	}
	r.mu.Unlock()
	select {
	case <-q.done:
		return q.answer
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ask puts the question and gives everybody its answer, which holds from the moment it came. Without an answer the
// room is closed.
func (r *Room) ask(ctx context.Context, q *question) {
	q.answer = errs.New("queue_unavailable")
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.looked, r.behind, r.asking = r.Clock.Now(), q.answer, nil
		close(q.done)
	}()
	// The answer is for every caller, so one that leaves now does not spoil it.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lookEvery)
	defer cancel()
	if w, err := r.Waiting(ctx); err == nil && (w.Oldest.IsZero() || r.Clock.Now().Sub(w.Oldest) <= waitsAtMost) {
		q.answer = nil
	}
}

// take counts these bytes for the caller, and refuses them when a bound of this minute is passed.
func (r *Room) take(ctx context.Context, what string, c credential.Caller, bytes int64) error {
	_, err := r.hold(ctx, what, c, 0, bytes)
	return err
}

// held is what a request has counted: the keys of the counts of spans and of bytes. They have the minute in their
// names, so that something is given back to the minute it was taken from.
type held struct {
	room         *Room
	spans, bytes []string
}

// hold counts these spans and bytes for the caller. When a bound of this minute is passed, or something cannot be
// counted, it refuses them and gives back what it has counted.
func (r *Room) hold(ctx context.Context, what string, c credential.Caller, spans, bytes int64) (*held, error) {
	h := &held{room: r}
	who, byKey := domain.CountedAs(c)
	err := func() error {
		if spans > 0 {
			if err := r.count(ctx, &h.spans, "span_count", who, spans, callerSpans); err != nil {
				return err
			}
		}
		if what == "media" {
			return r.count(ctx, &h.bytes, what, who, bytes, r.Upload)
		}
		if err := r.count(ctx, &h.bytes, what, who, bytes, r.Caller); err != nil {
			return err
		}
		if byKey {
			// Each key has its own room above, so that a busy application does not shut out the others, and the keys
			// of one maker together cannot take everything. A record of an older release names no maker.
			if c.Maker != "" {
				if err := r.count(ctx, &h.bytes, what, "maker-"+c.Maker, bytes, r.Keys/2); err != nil {
					return err
				}
			}
			if err := r.count(ctx, &h.bytes, what, "keys", bytes, r.Keys); err != nil {
				return err
			}
		}
		return r.count(ctx, &h.bytes, what, "all", bytes, r.All)
	}()
	if err != nil {
		h.back(ctx, spans, bytes)
		return nil, err
	}
	return h, nil
}

// back gives back spans and bytes that were not sent, also when the caller has left. What cannot be given back ends
// with its minute.
func (h *held) back(ctx context.Context, spans, bytes int64) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sendFor)
	defer cancel()
	for _, key := range h.spans {
		_, _ = h.room.Add(ctx, key, -spans)
	}
	for _, key := range h.bytes {
		_, _ = h.room.Add(ctx, key, -bytes)
	}
}

// count adds n to one count of this minute, whose key it puts into counted, and refuses it when that is more than most.
func (r *Room) count(ctx context.Context, counted *[]string, what, who string, n, most int64) error {
	now := r.Clock.Now().Unix()
	key := cache.Key("saga", "bytes", what, who, strconv.FormatInt(now/60, 10))
	sum, err := r.Add(ctx, key, n)
	if err != nil {
		return err
	}
	*counted = append(*counted, key)
	// One that is larger than the bound by itself has the minute alone, or it could never be sent.
	if sum > most && sum != n {
		return errs.New("rate_limited", map[string]any{"retry_after": int(60 - now%60)})
	}
	return nil
}
