package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/stretchr/testify/require"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
)

// counting is the room of a test, with the bounds of the service and an empty queue.
func counting(clk clock.Clock) *Room {
	sums := map[string]int64{}
	r := NewRoom(nil, clk, func(context.Context) (queue.Waiting, error) { return queue.Waiting{}, nil })
	r.Add = func(_ context.Context, key string, n int64) (int64, error) { sums[key] += n; return sums[key], nil }
	return r
}

func TestRoom_RequestsAMinute(t *testing.T) {
	for path, c := range map[string]struct {
		most int
		body func(*service) obj
	}{
		spansPath:  {120, func(s *service) obj { return obj{"spans": []obj{s.span("a", nil)}} }},
		scoresPath: {120, func(*service) obj { return obj{"scores": []obj{{"trace": "tr", "name": "n", "value": 1}}} }},
		mediaPath:  {60, func(*service) obj { return obj{"sha256": strings.Repeat("ab", 32), "type": "image/png", "bytes": 9} }},
	} {
		s := serve(t, "content")
		key := s.issuer.Key(t, "saga.ingest")
		for n := range c.most {
			status, said := s.post(key, path, c.body(s))
			require.Less(t, status, 300, "%s %d %s", path, n, said)
		}
		status, _ := s.post(key, path, c.body(s))
		require.Equal(t, 429, status, path)
		status, _ = s.post(s.issuer.Key(t, "saga.ingest"), path, c.body(s))
		require.Less(t, status, 300, "another caller")
		s.clock.Add(time.Minute)
		status, _ = s.post(key, path, c.body(s))
		require.Less(t, status, 300, "the next minute")
	}
}

func TestRoom_UploadsOfACaller(t *testing.T) {
	s := serve(t, "content")
	s.h.MaxMedia = func() int64 { return 300 << 20 }
	ask := func(who string, bytes int64) int {
		s.uploads.key = ""
		status, _ := s.post(who, mediaPath, obj{"sha256": sha, "type": "image/png", "bytes": bytes})
		require.Equal(t, status == 200, s.uploads.key != "", "an address is made only for what is taken")
		return status
	}
	for range 4 {
		require.Equal(t, 200, ask(s.user(userA), 64<<20))
	}
	require.Equal(t, 429, ask(s.user(userA), 1))
	require.Equal(t, 200, ask(s.user(userB), 1))
	// A file that the settings allow can be sent, also when it is larger than the bound.
	s.clock.Add(time.Minute)
	require.Equal(t, 200, ask(s.user(userA), 300<<20))
	require.Equal(t, 429, ask(s.user(userA), 1))
}

// stream is a queue that refuses what it has no room for, as TRACE does, and is never read.
type stream struct {
	clock       clock.Clock
	left, taken int64
	oldest      time.Time
}

func (q *stream) Publish(_ context.Context, _ string, _ queue.Actor, data any) error {
	b, err := json.Marshal(data)
	if err != nil {
		return err
	}
	if q.left -= int64(len(b)) + envelope; q.left < 0 {
		return errors.New("the stream is full")
	}
	if q.taken += int64(len(b)); q.oldest.IsZero() {
		q.oldest = q.clock.Now()
	}
	return nil
}

// A program at its bound is refused, and so are all of them together, long before Huginn is, also when the writer
// has stopped.
func TestRoom_HuginnIsNotRefused(t *testing.T) {
	at := func(name string) int64 {
		for _, s := range queue.Streams {
			if s.Name == name {
				return s.MaxBytes
			}
		}
		return 0
	}
	require.LessOrEqual(t, int64(3*allBytes), at(Stream)/2)
	require.LessOrEqual(t, waitsAtMost+2*lookEvery, 2*time.Minute)

	// The same in small: a hundredth of the bounds and of the stream.
	const small = 100
	s := serve(t, "content")
	q := &stream{clock: s.clock, left: at(Stream) / small}
	s.h.Queue = q
	s.h.Capture = func() Capture { return Capture{Base: "content", MaxKB: 256} }
	s.h.Room.Caller, s.h.Room.All = callerBytes/small, allBytes/small
	s.h.Room.Waiting = func(context.Context) (queue.Waiting, error) { return queue.Waiting{Oldest: q.oldest}, nil }
	body := obj{"spans": []obj{s.span("a", obj{"input": strings.Repeat("x", 100_000), "media": nil})}}
	seen := map[int]int{}
	for range 15 {
		// Twenty programs, each beyond its bound.
		for range 20 {
			who := s.user(ids.New("usr"))
			taken := 0
			for range 5 {
				status, _ := s.post(who, spansPath, body)
				seen[status]++
				if status == 202 {
					taken++
				}
			}
			require.LessOrEqual(t, taken, 3, "the bound of one caller")
		}
		require.NoError(t, q.Publish(t.Context(), Subject, queue.Actor{}, json.RawMessage(`"a call of Huginn"`)))
		s.clock.Add(20 * time.Second)
	}
	require.NotZero(t, seen[202])
	require.NotZero(t, seen[429])
	require.NotZero(t, seen[503])
	require.Greater(t, q.left, at(Stream)/small/2, "half of the stream is left")
}

func TestRoom_NotKnown_Refused(t *testing.T) {
	s := serve(t, "content")
	asked := 0
	s.h.Room.Waiting = func(context.Context) (queue.Waiting, error) { asked++; return queue.Waiting{}, errors.New("away") }
	body := obj{"spans": []obj{s.span("a", nil)}}
	for range 3 {
		status, _ := s.post(s.user(userA), spansPath, body)
		require.Equal(t, 503, status)
	}
	require.Equal(t, 1, asked, "one answer holds for a while")
	s.h.Room.Waiting = func(ctx context.Context) (queue.Waiting, error) { return queue.Waiting{}, ctx.Err() }
	s.clock.Add(lookEvery)
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, s.h.Room.open(gone), "a caller who left does not close it for the others")
	s.h.Room.Add = func(context.Context, string, int64) (int64, error) { return 0, errors.New("away") }
	status, _ := s.post(s.user(userA), spansPath, body)
	require.GreaterOrEqual(t, status, 500)
	require.Empty(t, s.published())
}

// Who makes many keys gets no more of the room than all keys together have, and a part is left for users.
func TestRoom_ManyKeysOfOneMaker_LeaveAShare(t *testing.T) {
	room := counting(testkit.Clock(time.Now()))
	sent := func(c credential.Caller) (n int64) {
		for room.take(t.Context(), "spans", c, 4<<20) == nil {
			n += 4 << 20
		}
		return n
	}
	var keys int64
	for i := range 40 {
		c := credential.Caller{Kind: credential.Key, Key: fmt.Sprint("key_", i), Scopes: []string{scope}}
		if i%2 == 0 {
			// To name a user makes it no other key.
			c.User, c.Scopes = fmt.Sprint("usr_", i), append(c.Scopes, credential.ActForUser)
		}
		keys += sent(c)
	}
	require.EqualValues(t, 240<<20, keys)
	require.EqualValues(t, callerBytes, sent(credential.Caller{Kind: credential.User, User: "usr_a"}))
	require.EqualValues(t, callerBytes, sent(credential.Caller{Kind: credential.User, User: "usr_b"}))
}

// failing is a queue that takes some messages and then fails.
type failing struct {
	queue.Publisher
	takes int
	tried int64 // the bytes it was asked to take, as the room counts them
}

func (q *failing) Publish(ctx context.Context, subject string, actor queue.Actor, data any) error {
	q.tried += int64(len(data.(json.RawMessage))) + envelope
	if q.takes--; q.takes < 0 {
		return errs.New("queue_unavailable")
	}
	return q.Publisher.Publish(ctx, subject, actor, data)
}

// Whatever ends a batch after it was counted, what was not sent takes no room.
func TestRoom_NotSent_GivenBack(t *testing.T) {
	const spans = 5
	for name, c := range map[string]struct {
		full   string // the count that has no room
		away   string // the count that the cache cannot make
		leaves bool   // the caller, during the last count
		takes  int    // what the queue takes before it fails
		status int
		counts int64 // the spans that stay counted: those sent, and the one of which nobody knows
	}{
		"sent":                    {takes: spans, status: 202, counts: spans},
		"the spans of the caller": {full: "span_count", status: 429},
		"the bytes of the caller": {full: "spans:key", status: 429},
		"the bytes of all keys":   {full: "spans:keys", status: 429},
		"the bytes of all":        {full: "spans:all", status: 429},
		"no cache for the spans":  {away: "span_count", status: 500},
		"no cache for the caller": {away: "spans:key", status: 500},
		"no cache for the keys":   {away: "spans:keys", status: 500},
		"no cache for all":        {away: "spans:all", status: 500},
		"the caller leaves":       {away: "spans:all", leaves: true, status: 500},
		"the queue takes nothing": {takes: 0, status: 503, counts: 1},
		"the queue fails midway":  {takes: 2, status: 503, counts: 3},
	} {
		s := serve(t, "facts")
		key := s.issuer.Key(t, "saga.ingest")
		q := &failing{Publisher: s.queue, takes: c.takes}
		s.h.Queue = q
		// kind is the count of a key: which it is, and whether it is of one caller, of all keys or of all.
		kind := func(k string) string {
			for _, all := range []string{"spans:keys", "spans:all", "span_count"} {
				if strings.Contains(k, ":"+all+":") {
					return all
				}
			}
			return "spans:key"
		}
		ctx, leave := context.WithCancel(t.Context())
		defer leave()
		sums := map[string]int64{}
		s.h.Room.Add = func(ctx context.Context, k string, n int64) (int64, error) {
			if ctx.Err() != nil {
				return 0, ctx.Err()
			}
			if kind(k) == c.away {
				if c.leaves {
					leave()
				}
				return 0, errors.New("away")
			}
			sums[kind(k)] += n
			if kind(k) == c.full {
				return sums[kind(k)] + 1<<40, nil
			}
			return sums[kind(k)], nil
		}
		var list []*trace.Span
		for i := range spans {
			list = append(list, s.chat(i))
		}
		r := httptest.NewRequestWithContext(ctx, "POST", otlpPath, strings.NewReader(encode(t, protobuf, request(list...))))
		r.Header.Set("Authorization", "Bearer "+key)
		r.Header.Set("Content-Type", protobuf)
		w := httptest.NewRecorder()
		s.served.ServeHTTP(w, r)
		if c.status == 500 {
			require.GreaterOrEqual(t, w.Code, 499, name)
		} else {
			require.Equal(t, c.status, w.Code, name)
		}
		require.Equal(t, c.counts, sums["span_count"], name)
		for _, bytes := range []string{"spans:key", "spans:keys", "spans:all"} {
			require.Equal(t, q.tried, sums[bytes], "%s: %s", name, bytes)
		}
	}
}

// A user's own keys name their maker, so they and the user's token are one caller.
func TestRoom_OwnKeysOfAUser_AreOneCaller(t *testing.T) {
	room := counting(testkit.Clock(time.Now()))
	var taken int64
	for i := range 10 {
		c := credential.Caller{Kind: credential.Key, Key: fmt.Sprint("key_", i), User: "usr_a", Scopes: []string{scope}}
		for room.take(t.Context(), "spans", c, 4<<20) == nil {
			taken += 4 << 20
		}
	}
	require.EqualValues(t, callerBytes, taken)
	require.Error(t, room.take(t.Context(), "spans", credential.Caller{Kind: credential.User, User: "usr_a"}, 4<<20))
	require.NoError(t, room.take(t.Context(), "spans", credential.Caller{Kind: credential.User, User: "usr_b"}, 4<<20))
}

// Ten requests meet a queue that hangs. They share one question, and none waits for a second.
func TestRoom_QueueHangs_OneQuestionForAll(t *testing.T) {
	const many = 10
	clk := testkit.Clock(time.Now())
	room := counting(clk)
	var asked atomic.Int64
	var here, done sync.WaitGroup
	here.Add(many)
	room.Waiting = func(ctx context.Context) (queue.Waiting, error) {
		asked.Add(1)
		until, ok := ctx.Deadline()
		require.True(t, ok)
		require.LessOrEqual(t, time.Until(until), lookEvery)
		here.Wait()
		clk.Add(lookEvery)
		return queue.Waiting{}, context.DeadlineExceeded
	}
	waits := make([]time.Duration, many)
	for i := range many {
		done.Go(func() {
			start := clk.Now()
			here.Done()
			require.Error(t, room.open(t.Context()))
			waits[i] = clk.Now().Sub(start)
		})
	}
	done.Wait()
	require.LessOrEqual(t, slices.Max(waits), lookEvery)
	require.EqualValues(t, 1, asked.Load())
	// The answer holds from when it came.
	clk.Add(lookEvery - time.Second)
	require.Error(t, room.open(t.Context()))
	require.EqualValues(t, 1, asked.Load())
	clk.Add(time.Second)
	require.Error(t, room.open(t.Context()))
	require.EqualValues(t, 2, asked.Load())
}

// Who waits for the question of another may leave, and a question that breaks leaves it closed and not stuck.
func TestRoom_WaitingForAnother(t *testing.T) {
	room := counting(testkit.Clock(time.Now()))
	asked, answer := make(chan struct{}), make(chan struct{})
	room.Waiting = func(context.Context) (queue.Waiting, error) { close(asked); <-answer; panic("broken") }
	first := make(chan any, 1)
	go func() {
		defer func() { first <- recover() }()
		_ = room.open(t.Context())
	}()
	<-asked
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, room.open(gone), context.Canceled)
	close(answer)
	require.Equal(t, "broken", <-first)
	require.Error(t, room.open(t.Context()), "not known is no")
}

// Each key keeps a room of its own, and all keys of one maker have half of the room of all keys, so that another
// maker's key still has its room.
func TestRoom_KeysOfOneMaker_HaveHalfOfAllKeys(t *testing.T) {
	room := counting(testkit.Clock(time.Now()))
	fill := func(key, maker string) (taken int64) {
		c := credential.Caller{Kind: credential.Key, Key: key, Maker: maker, Scopes: []string{scope}}
		for room.take(t.Context(), "spans", c, 4<<20) == nil {
			taken += 4 << 20
		}
		return taken
	}
	var together int64
	for i := range 5 {
		got := fill(fmt.Sprint("key_", i), "usr_m")
		if i < 3 {
			require.EqualValues(t, callerBytes, got, "key %d", i)
		}
		together += got
	}
	require.EqualValues(t, keyBytes/2, together)
	require.EqualValues(t, callerBytes, fill("key_9", "usr_n"))
}
