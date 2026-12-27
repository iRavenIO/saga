package query

import (
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/domain"
)

// Live holds the one subscription of this copy to the facts of spans and fans them out to the open streams.
// The bounds are chosen in NewLive.
type Live struct {
	Subscribe       func(subject string, h func(queue.Message)) (func(), error)
	Subject, Tenant string
	Clock           clock.Clock
	// Recheck says whether the credential of an open stream may still read traces.
	Recheck func(*http.Request) error

	// PerCaller and InAll bound the open streams, Rate the events of one stream in a second, Buffer the events
	// that wait for a reader.
	PerCaller, InAll, Rate, Buffer int
	// Ping is the time between two comment lines, Look between two checks of the credential, Count between two
	// events `skipped`. A write that has not ended after WriteFor closes the stream.
	Ping, Look, Count, WriteFor time.Duration

	// Dropped counts the messages of the queue that could not be read or were not of this tenant.
	Dropped atomic.Uint64

	// joining keeps one subscriber at a time. It is apart from mu, which the subscription itself takes.
	joining     sync.Mutex
	unsubscribe func()

	mu      sync.Mutex
	streams map[*stream]struct{}
	closed  bool
}

// NewLive gives a Live with the bounds of the service.
func NewLive(l *Live) *Live {
	l.PerCaller, l.InAll, l.Rate, l.Buffer = 5, 200, 50, 100
	l.Ping, l.Look, l.Count, l.WriteFor = 15*time.Second, 5*time.Second, time.Second, 10*time.Second
	l.streams = map[*stream]struct{}{}
	return l
}

type stream struct {
	caller string
	filter domain.Filter
	events chan []byte
	done   chan struct{}
	// sent holds when the last events were taken, at most Live.Rate of them. Live.mu guards it.
	sent    []time.Time
	skipped atomic.Uint64

	// mu guards the write deadline, which Close moves while the handler writes.
	mu    sync.Mutex
	ended bool
	conn  *http.ResponseController
}

// deadline bounds what is written from now on. After end it moves no more.
func (s *stream) deadline(in time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.ended {
		_ = s.conn.SetWriteDeadline(time.Now().Add(in))
	}
}

// end stops the stream now: also a write that waits for a reader has a second left.
func (s *stream) end() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.ended {
		s.ended = true
		_ = s.conn.SetWriteDeadline(time.Now().Add(time.Second))
		close(s.done)
	}
}

// Open is the number of open streams.
func (l *Live) Open() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.streams)
}

// Close ends every stream and the subscription. No stream opens afterwards.
func (l *Live) Close() {
	l.joining.Lock()
	defer l.joining.Unlock()
	l.mu.Lock()
	l.closed = true
	for s := range l.streams {
		s.end()
	}
	l.mu.Unlock()
	if l.unsubscribe != nil {
		l.unsubscribe()
		l.unsubscribe = nil
	}
}

func (l *Live) join(s *stream) error {
	l.joining.Lock()
	defer l.joining.Unlock()
	l.mu.Lock()
	closed, all, own := l.closed, len(l.streams), 0
	for other := range l.streams {
		if other.caller == s.caller {
			own++
		}
	}
	l.mu.Unlock()
	if closed {
		return errs.New("queue_unavailable")
	}
	if own >= l.PerCaller || all >= l.InAll {
		return errs.New("rate_limited", map[string]any{"retry_after": 10})
	}
	if l.unsubscribe == nil {
		stop, err := l.Subscribe(l.Subject, l.take)
		if err != nil {
			return err
		}
		l.unsubscribe = stop
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.streams[s] = struct{}{}
	return nil
}

func (l *Live) leave(s *stream) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.streams, s)
}

// take gives one message of the queue to the streams whose filter it passes. It never waits for a reader. The
// message is not trusted: only the fields of domain.Facts are read from it, and that type holds no content.
func (l *Live) take(m queue.Message) {
	var f domain.Facts
	if m.Tenant != l.Tenant || json.Unmarshal(m.Data, &f) != nil || f.Tenant != l.Tenant ||
		!domain.ValidID(f.Trace) || !domain.ValidID(f.Span) {
		l.Dropped.Add(1)
		return
	}
	event, err := json.Marshal(f)
	if err != nil {
		l.Dropped.Add(1)
		return
	}
	now := l.Clock.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	for s := range l.streams {
		if !s.filter.Match(f) {
			continue
		}
		if len(s.sent) >= l.Rate && now.Sub(s.sent[0]) < time.Second {
			s.skipped.Add(1)
			continue
		}
		select {
		case s.events <- event:
			if len(s.sent) >= l.Rate {
				s.sent = s.sent[1:]
			}
			s.sent = append(s.sent, now)
		default:
			s.skipped.Add(1)
		}
	}
}

// Recheck looks at the credential of a request again, with the checks of odin/pkg that let it in: the end of a
// token or a key, and what has been revoked.
func Recheck(v *credential.Verifier) func(*http.Request) error {
	return func(r *http.Request) error {
		var caller credential.Caller
		v.Middleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			caller = credential.From(r.Context())
		})).ServeHTTP(nowhere{http.Header{}}, r.Clone(r.Context()))
		// A refused credential does not reach the handler above, so the caller stays empty and may not pass.
		return authz.Rule{Permission: readTraces}.Decide(caller)
	}
}

// nowhere takes the answer the middleware writes about a credential it refuses.
type nowhere struct{ h http.Header }

func (n nowhere) Header() http.Header         { return n.h }
func (n nowhere) Write(b []byte) (int, error) { return len(b), nil }
func (n nowhere) WriteHeader(int)             {}

func (h *Handlers) live(w http.ResponseWriter, r *http.Request) error {
	f, field := domain.ParseFilter(r.URL.Query())
	// A word of the content needs search, and one span has no score.
	switch {
	case field == "" && f.Q != "":
		field = "q"
	case field == "" && f.Score != nil:
		field = "score"
	}
	if field != "" {
		return httpx.Invalid(field)
	}
	l := h.Live
	s := &stream{caller: credential.Info(r.Context()).Subject, filter: f, events: make(chan []byte, l.Buffer),
		done: make(chan struct{}), conn: http.NewResponseController(w)}
	if err := l.join(s); err != nil {
		return err
	}
	defer l.leave(s)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	// The connection carries a write deadline, so it is not used again.
	w.Header().Set("Connection", "close")
	// What the server writes after the handler has returned is bounded too.
	defer s.deadline(l.WriteFor)
	send := func(parts ...string) bool {
		s.deadline(l.WriteFor)
		for _, p := range parts {
			if _, err := io.WriteString(w, p); err != nil {
				return false
			}
		}
		return s.conn.Flush() == nil
	}
	if !send(": open\n\n") {
		return nil
	}
	ping, look, count := time.NewTicker(l.Ping), time.NewTicker(l.Look), time.NewTicker(l.Count)
	defer ping.Stop()
	defer look.Stop()
	defer count.Stop()
	for {
		// An end wins over what waits.
		select {
		case <-s.done:
			return nil
		case <-r.Context().Done():
			return nil
		default:
		}
		ok := true
		select {
		case <-s.done:
			return nil
		case <-r.Context().Done():
			return nil
		case event := <-s.events:
			ok = send("event: span\ndata: ", string(event), "\n\n")
		case <-count.C:
			if n := s.skipped.Swap(0); n > 0 {
				b, _ := json.Marshal(map[string]uint64{"count": n})
				ok = send("event: skipped\ndata: ", string(b), "\n\n")
			}
		case <-ping.C:
			ok = send(": ping\n\n")
		case <-look.C:
			if err := l.Recheck(r); err != nil {
				logx.Event(r.Context(), "live.access_ended")
				return nil
			}
		}
		if !ok {
			return nil
		}
	}
}
