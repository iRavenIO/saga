package query

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// bus stands in for the plain subject of the queue.
type bus struct {
	mu                   sync.Mutex
	h                    func(queue.Message)
	subscribed, released int
}

func (b *bus) subscribe(_ string, h func(queue.Message)) (func(), error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.h, b.subscribed = h, b.subscribed+1
	return func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.h, b.released = nil, b.released+1
	}, nil
}

func (b *bus) send(m queue.Message) {
	b.mu.Lock()
	h := b.h
	b.mu.Unlock()
	if h != nil {
		h(m)
	}
}

type liveStage struct {
	t      *testing.T
	bus    *bus
	clock  *testkit.FakeClock
	store  *testkit.FakeCache
	issuer *testkit.Issuer
	live   *Live
	server *httptest.Server
}

// onStage runs the routes on a server, with bounds of the test.
func onStage(t *testing.T, change func(*Live)) *liveStage {
	t.Helper()
	authz.RegisterRole("reader", readTraces)
	s := &liveStage{t: t, bus: &bus{}, clock: testkit.Clock(time.Now().UTC().Truncate(time.Second))}
	s.store = testkit.Cache(s.clock)
	s.issuer = testkit.NewIssuer(t, s.store, s.clock)
	verifier := s.issuer.Verifier()
	rt := authz.NewRouter(authz.Deps{
		Limits:       httpx.Limits{Product: "saga", Cache: s.store, Clock: s.clock},
		BaseURL:      s.issuer.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil },
		Verifier:     verifier,
	})
	s.live = NewLive(&Live{Subscribe: s.bus.subscribe, Subject: "odin.live.test", Tenant: s.issuer.Tenant,
		Clock: s.clock, Recheck: Recheck(verifier)})
	s.live.Look, s.live.Count = 10*time.Millisecond, 10*time.Millisecond
	if change != nil {
		change(s.live)
	}
	(&Handlers{Live: s.live}).Register(rt)
	s.server = httptest.NewServer(rt.Public())
	t.Cleanup(s.server.Close)
	t.Cleanup(s.live.Close)
	return s
}

func (s *liveStage) token() string { return s.issuer.Token(s.t, map[string]any{"role": "reader"}) }

func (s *liveStage) get(credential, query string) *http.Response {
	s.t.Helper()
	r, err := http.NewRequestWithContext(s.t.Context(), "GET", s.server.URL+"/saga/v1/live?"+query, nil)
	require.NoError(s.t, err)
	if credential != "" {
		r.Header.Set("Authorization", "Bearer "+credential)
	}
	res, err := http.DefaultClient.Do(r)
	require.NoError(s.t, err)
	s.t.Cleanup(func() { _ = res.Body.Close() })
	return res
}

type events struct {
	t *testing.T
	r *bufio.Reader
}

// open opens a stream and reads its first line, so that the stream is known to be subscribed.
func (s *liveStage) open(credential, query string) events {
	s.t.Helper()
	res := s.get(credential, query)
	require.Equal(s.t, http.StatusOK, res.StatusCode)
	require.Equal(s.t, "text/event-stream", res.Header.Get("Content-Type"))
	e := events{s.t, bufio.NewReader(res.Body)}
	name, data, err := e.read()
	require.NoError(s.t, err)
	require.Equal(s.t, []string{":", "open"}, []string{name, data})
	return e
}

// read gives the next event, or ":" and the text of a comment line.
func (e events) read() (name, data string, err error) {
	for {
		line, err := e.r.ReadString('\n')
		if err != nil {
			return "", "", err
		}
		line = strings.TrimSuffix(line, "\n")
		switch {
		case line == "" && name != "":
			return name, data, nil
		case strings.HasPrefix(line, ": "):
			name, data = ":", line[2:]
		case strings.HasPrefix(line, "event: "):
			name = line[7:]
		case strings.HasPrefix(line, "data: "):
			data = line[6:]
		}
	}
}

// span gives the name of the next span.
func (e events) span() string {
	e.t.Helper()
	name, data, err := e.read()
	require.NoError(e.t, err)
	require.Equal(e.t, "span", name)
	var f domain.Facts
	require.NoError(e.t, json.Unmarshal([]byte(data), &f))
	return f.Name
}

// rest reads until the stream ends, and gives how it ended.
func (e events) rest() error {
	_, err := io.Copy(io.Discard, e.r)
	return err
}

func (s *liveStage) message(data any) queue.Message {
	s.t.Helper()
	b, err := json.Marshal(data)
	require.NoError(s.t, err)
	return queue.Message{V: queue.Form, Tenant: s.issuer.Tenant, Data: b}
}

func (s *liveStage) facts(name string) domain.Facts {
	return domain.Facts{Tenant: s.issuer.Tenant, Trace: "t1", Span: "s1", Kind: "call", Name: name, Status: "ok",
		At: s.clock.Now()}
}

func (s *liveStage) send(name string) { s.bus.send(s.message(s.facts(name))) }

func TestLive_NeverCarriesContent(t *testing.T) {
	s := onStage(t, nil)
	authz.RegisterRole("developer", readTraces, readContent)
	e := s.open(s.issuer.Token(t, map[string]any{"role": "developer"}), "")
	s.bus.send(s.message(struct {
		domain.Span
		Content string `json:"content"`
	}{domain.Span{Facts: s.facts("chat"), Input: "SECRET-in", Output: "SECRET-out", Media: domain.Strings{"SECRET-media"},
		Cut: domain.Strings{"input"}}, "SECRET-extra"}))
	name, data, err := e.read()
	require.NoError(t, err)
	require.Equal(t, "span", name)
	assert.NotContains(t, data, "SECRET")
	var got map[string]any
	require.NoError(t, json.Unmarshal([]byte(data), &got))
	for _, field := range []string{"input", "output", "media", "cut", "content"} {
		assert.NotContains(t, got, field)
	}
	assert.Equal(t, "chat", got["name"])
}

func TestLive_FilterApplied(t *testing.T) {
	s := onStage(t, nil)
	e := s.open(s.token(), "name=wanted&status=ok")
	s.send("other")
	s.send("wanted")
	assert.Equal(t, "wanted", e.span())
	for query, field := range map[string]string{"q=" + url.QueryEscape("a word"): "q", "score.quality.below=1": "score",
		"nonsense=1": "query", "status=maybe": "status"} {
		res := s.get(s.token(), query)
		body, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		assert.Equal(t, http.StatusBadRequest, res.StatusCode, query)
		assert.Contains(t, string(body), `"`+field+`"`, query)
	}
	assert.Equal(t, 1, s.live.Open(), "a refused filter opens no stream")
}

func TestLive_RateCap_Skipped(t *testing.T) {
	s := onStage(t, nil)
	e := s.open(s.token(), "")
	// next reads spans and counts until the counts add up to skipped and the spans to spans.
	next := func(spans, skipped int) {
		t.Helper()
		got, lost := 0, 0
		for got < spans || lost < skipped {
			name, data, err := e.read()
			require.NoError(t, err)
			switch name {
			case "span":
				got++
			case "skipped":
				var v struct{ Count int }
				require.NoError(t, json.Unmarshal([]byte(data), &v))
				lost += v.Count
			}
		}
		require.Equal(t, []int{spans, skipped}, []int{got, lost})
	}
	for range 60 {
		s.send("a")
	}
	next(50, 10)
	s.clock.Add(999 * time.Millisecond)
	s.send("a")
	next(0, 1)
	s.clock.Add(time.Millisecond)
	s.send("a")
	next(1, 0)
}

func TestLive_Ping(t *testing.T) {
	s := onStage(t, func(l *Live) { l.Ping = 10 * time.Millisecond })
	name, data, err := s.open(s.token(), "").read()
	require.NoError(t, err)
	assert.Equal(t, []string{":", "ping"}, []string{name, data})
}

// A reader that takes nothing costs the others and the subscription nothing.
func TestLive_SlowReader_HoldsNobodyUp(t *testing.T) {
	s := onStage(t, nil)
	quiet := func() *stream {
		st := &stream{caller: "x", events: make(chan []byte, s.live.Buffer), done: make(chan struct{}),
			conn: http.NewResponseController(httptest.NewRecorder())}
		require.NoError(t, s.live.join(st))
		return st
	}
	slow, fast := quiet(), quiet()
	for range 3 * s.live.Buffer {
		s.clock.Add(time.Second)
		s.send("a")
		<-fast.events
	}
	assert.Len(t, slow.events, s.live.Buffer)
	assert.EqualValues(t, 2*s.live.Buffer, slow.skipped.Load())
	assert.EqualValues(t, 0, fast.skipped.Load())
	assert.Equal(t, 1, s.bus.subscribed, "one subscription for every stream")
}

func TestLive_SilentReader_IsClosed(t *testing.T) {
	// The credential is not looked at here, so that nothing but the write can end the stream.
	s := onStage(t, func(l *Live) { l.WriteFor, l.Look = 200*time.Millisecond, time.Hour })
	silent(t, s)
	big := s.facts("a")
	big.Tags = domain.Pairs{}
	for _, k := range "abcdefghijklmnop" {
		big.Tags[string(k)] = strings.Repeat("v", 256)
	}
	m := s.message(big)
	for s.live.Open() > 0 {
		s.clock.Add(time.Second)
		s.bus.send(m)
		time.Sleep(100 * time.Microsecond)
	}
}

// silent opens a stream from a client that never reads.
func silent(t *testing.T, s *liveStage) {
	t.Helper()
	c, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", s.server.Listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	require.NoError(t, c.(*net.TCPConn).SetReadBuffer(4096))
	_, err = io.WriteString(c, "GET /saga/v1/live HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer "+s.token()+"\r\n\r\n")
	require.NoError(t, err)
	for s.live.Open() == 0 {
		time.Sleep(time.Millisecond)
	}
}

func TestLive_StreamBounds(t *testing.T) {
	s := onStage(t, func(l *Live) { l.PerCaller, l.InAll = 2, 3 })
	one, two := s.token(), s.token()
	s.open(one, "")
	s.open(one, "")
	refused := func(credential string) {
		t.Helper()
		res := s.get(credential, "")
		body, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		assert.Equal(t, http.StatusTooManyRequests, res.StatusCode)
		assert.Contains(t, string(body), "rate_limited")
		assert.NotEmpty(t, res.Header.Get("Retry-After"))
	}
	refused(one)
	s.open(two, "")
	refused(two)
	assert.Equal(t, 3, s.live.Open())
}

func TestLive_NeedsTracesRead(t *testing.T) {
	s := onStage(t, nil)
	assert.Equal(t, http.StatusUnauthorized, s.get("", "").StatusCode)
	assert.Equal(t, http.StatusForbidden, s.get(s.issuer.Key(t, "saga.config.read"), "").StatusCode)
	assert.Equal(t, 0, s.live.Open())
	assert.Equal(t, 0, s.bus.subscribed)
}

func TestLive_EndsWithTheCredential(t *testing.T) {
	ses := ids.New("ses")
	for name, take := range map[string]func(s *liveStage) (string, func()){
		"the token ends": func(s *liveStage) (string, func()) {
			return s.token(), func() { s.clock.Add(11 * time.Minute) }
		},
		"the session is revoked": func(s *liveStage) (string, func()) {
			return s.issuer.Token(t, map[string]any{"role": "reader", "sid": ses}), func() {
				require.NoError(t, s.store.Set(t.Context(), cache.Key("heimdall", "revoked", "ses", ses), "1", 0))
				s.clock.Add(5 * time.Second)
			}
		},
		"the key loses the scope": func(s *liveStage) (string, func()) {
			key := s.issuer.Key(t, readTraces)
			return key, func() {
				record, _, err := s.store.Get(t.Context(), testkit.KeyEntry(key))
				require.NoError(t, err)
				require.NoError(t, s.store.Set(t.Context(), testkit.KeyEntry(key), strings.Replace(record, readTraces,
					"saga.config.read", 1), 0))
				s.clock.Add(31 * time.Second)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := onStage(t, nil)
			credential, away := take(s)
			e := s.open(credential, "")
			away()
			require.NoError(t, e.rest(), "the stream ends, and ends whole")
			assert.Equal(t, 0, s.live.Open())
		})
	}
}

func TestLive_EndsWhenTheServiceStops(t *testing.T) {
	s := onStage(t, nil)
	token := s.token()
	a, b := s.open(token, ""), s.open(s.token(), "")
	s.live.Close()
	require.NoError(t, a.rest())
	require.NoError(t, b.rest())
	// The server waits for every handler.
	require.NoError(t, s.server.Config.Shutdown(t.Context()))
	assert.Equal(t, 0, s.live.Open())
	assert.Equal(t, []int{1, 1}, []int{s.bus.subscribed, s.bus.released})
}

func TestLive_NoStreamAfterStop(t *testing.T) {
	s := onStage(t, nil)
	s.live.Close()
	assert.Equal(t, http.StatusServiceUnavailable, s.get(s.token(), "").StatusCode)
	assert.Equal(t, 0, s.bus.subscribed)
}

// A write that waits for a reader does not hold up the stop of the service.
func TestLive_StopEndsAWaitingWrite(t *testing.T) {
	s := onStage(t, func(l *Live) { l.WriteFor, l.Look = time.Hour, time.Hour })
	silent(t, s)
	big := s.facts("a")
	big.Tags = domain.Pairs{}
	for _, k := range "abcdefghijklmnop" {
		big.Tags[string(k)] = strings.Repeat("v", 256)
	}
	m := s.message(big)
	// A buffer that stays full while nothing more is sent means that the handler is in a write that does not end.
	waiting := func() int {
		s.live.mu.Lock()
		defer s.live.mu.Unlock()
		for st := range s.live.streams {
			return len(st.events)
		}
		return 0
	}
	for full := false; !full; {
		s.clock.Add(time.Second)
		s.bus.send(m)
		if waiting() == s.live.Buffer {
			time.Sleep(200 * time.Millisecond)
			full = waiting() == s.live.Buffer
		}
	}
	s.live.Close()
	require.NoError(t, s.server.Config.Shutdown(t.Context()))
	assert.Equal(t, 0, s.live.Open())
}

func TestLive_UntrustedMessages(t *testing.T) {
	s := onStage(t, nil)
	e := s.open(s.token(), "")
	other := s.facts("other-tenant")
	other.Tenant = "tnt_other"
	bad := s.message(s.facts("x"))
	bad.Data = json.RawMessage(`{"tags":`)
	envelope := s.message(s.facts("other-envelope"))
	envelope.Tenant = "tnt_other"
	for _, m := range []queue.Message{s.message(other), bad, envelope, s.message(map[string]any{"tenant": s.issuer.Tenant})} {
		s.bus.send(m)
	}
	s.send("good")
	assert.Equal(t, "good", e.span())
	assert.EqualValues(t, 4, s.live.Dropped.Load())
}
