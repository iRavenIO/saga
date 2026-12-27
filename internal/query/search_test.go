package query

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/apitest"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/stretchr/testify/require"
)

const (
	allows  = "searcher-of-the-test"
	noLists = "content-only-of-the-test"
	noText  = "facts-only-of-the-test"
)

func init() {
	authz.RegisterRole(allows, readTraces, readContent)
	authz.RegisterRole(noLists, readContent)
	authz.RegisterRole(noText, readTraces)
}

type noRows struct{ driver.Rows }

func (noRows) Next() bool   { return false }
func (noRows) Err() error   { return nil }
func (noRows) Close() error { return nil }

// searching is the route of the search with a trace store that finds nothing and counts what it is asked.
type searching struct {
	*testing.T
	issuer *testkit.Issuer
	clock  *testkit.FakeClock
	cache  *testkit.FakeCache
	events *testkit.FakeQueue
	h      *Handlers
	served http.Handler

	mu    sync.Mutex
	asked int
	// hold, when it is set, runs in every statement.
	hold func()
}

func (s *searching) Query(context.Context, string, ...any) (driver.Rows, error) {
	s.mu.Lock()
	s.asked++
	hold := s.hold
	s.mu.Unlock()
	if hold != nil {
		hold()
	}
	return noRows{}, nil
}

func (s *searching) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.asked
}

func search(t *testing.T) *searching {
	t.Helper()
	clk := testkit.Clock(time.Now().UTC().Truncate(time.Minute))
	store := testkit.Cache(clk)
	s := &searching{T: t, clock: clk, cache: store, issuer: testkit.NewIssuer(t, store, clk), events: testkit.Queue("tnt_x", clk)}
	s.h = &Handlers{Clock: clk, Searches: store, Events: s.events, Traces: &chq.Reader{Tenant: "tnt_x", Clock: clk,
		Limits: chq.ReadLimits, Conn: func(context.Context) (chq.Querier, error) { return s, nil }}}
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: "saga", Cache: store, Clock: clk}, BaseURL: s.issuer.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil }, Verifier: s.issuer.Verifier()})
	s.h.Register(rt)
	s.served = rt.Public()
	return s
}

func (s *searching) member(role, id string) string {
	return s.issuer.Token(s.T, map[string]any{"role": role, "sub": id})
}

func (s *searching) post(credential, body string) *httptest.ResponseRecorder {
	s.Helper()
	r := httptest.NewRequestWithContext(s.Context(), "POST", "/saga/v1/search", strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+credential)
	w := httptest.NewRecorder()
	s.served.ServeHTTP(w, r)
	apitest.Answer(s, "POST", "/saga/v1/search", w.Code, w.Body.Bytes())
	return w
}

const (
	userA = "usr_01j00000000000000000000000"
	userB = "usr_01j00000000000000000000001"
	ask   = `{"q":"hushword"}`
)

// The answer holds the facts of traces and pieces of their content, so it needs the rights of both reading routes.
func TestSearch_NeedsContentRead(t *testing.T) {
	s := search(t)
	for name, c := range map[string]struct {
		who  string
		want int
	}{
		"a member with both":        {s.member(allows, userA), http.StatusOK},
		"a reader of facts":         {s.member(noText, userA), http.StatusForbidden},
		"a reader without lists":    {s.member(noLists, userA), http.StatusForbidden},
		"a user without a role":     {s.issuer.Token(t, map[string]any{"role": nil, "sub": userA}), http.StatusForbidden},
		"a key with both":           {s.issuer.Key(t, readTraces, readContent), http.StatusOK},
		"a key for facts":           {s.issuer.Key(t, readTraces), http.StatusForbidden},
		"a key for content alone":   {s.issuer.Key(t, readContent), http.StatusForbidden},
		"another application, both": {s.issuer.AppToken(t, map[string]any{"role": allows, "sub": userA}, readTraces, readContent), http.StatusForbidden},
	} {
		asked, sent := s.count(), len(s.events.Sent(""))
		w := s.post(c.who, ask)
		require.Equal(t, c.want, w.Code, name)
		if c.want != http.StatusOK {
			require.Equal(t, asked, s.count(), "%s: something was read", name)
			require.Len(t, s.events.Sent(""), sent, "%s: a look that was not one", name)
		}
	}
}

func TestSearch_AtFacts_409(t *testing.T) {
	s := search(t)
	s.h.Kept = func() bool { return false }
	w := s.post(s.member(allows, userA), ask)
	require.Equal(t, http.StatusConflict, w.Code)
	require.Contains(t, w.Body.String(), "content_not_kept")
	require.Zero(t, s.count())
	require.Empty(t, s.events.Sent(""))
}

// A search reads what other people said. So it is on record before anything is read, and not made without it.
func TestSearch_IsARecordedLook(t *testing.T) {
	s := search(t)
	s.hold = func() { require.NotEmpty(t, s.events.Sent(looked), "read before it was recorded") }
	w := s.post(s.member(allows, userA), `{"q":"hushword other","user":"usr_hushuser","tags":{"hushtag":"hushvalue"},"min_ms":0,
		"score":{"name":"hushscore","op":"above","value":1}}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	sent := s.events.Sent("")
	require.Len(t, sent, 1, "one search is one look")
	require.Equal(t, "odin.saga.content.searched", sent[0].Subject)
	require.Equal(t, "user", sent[0].Actor.Kind)
	require.Equal(t, userA, sent[0].Actor.ID)
	require.JSONEq(t, `{"filters":["min_ms","score","tags","user"]}`, string(sent[0].Data))

	key := s.issuer.Key(t, readTraces, readContent)
	require.Equal(t, http.StatusOK, s.post(key, ask).Code)
	last := s.events.Sent("")[1]
	require.Equal(t, "key", last.Actor.Kind)
	require.True(t, strings.HasPrefix(last.Actor.ID, "key_"), last.Actor.ID)
	require.JSONEq(t, `{"filters":[]}`, string(last.Data))

	asked := s.count()
	s.events.SetDown(true)
	w = s.post(s.member(allows, userA), ask)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.Contains(t, w.Body.String(), "queue_unavailable")
	require.Equal(t, asked, s.count(), "a search that is not on record was made")
}

// One caller has a few searches at once, over all copies of the service. Another caller is not held up by them.
func TestSearch_ManyAtOnce_429(t *testing.T) {
	s := search(t)
	// The first statements wait at the gate, one of each search; any later one goes through.
	gate, first, inside := make(chan struct{}), make(chan struct{}, searchesAtOnce), make(chan struct{}, searchesAtOnce)
	s.hold = func() {
		select {
		case first <- struct{}{}:
			inside <- struct{}{}
			<-gate
		default:
		}
	}
	open := sync.OnceFunc(func() { close(gate) })
	defer open()
	a, b := s.member(allows, userA), s.member(allows, userB)
	var running sync.WaitGroup
	codes := make(chan int, searchesAtOnce)
	for range searchesAtOnce {
		running.Go(func() { codes <- s.post(a, ask).Code })
		<-inside
	}
	asked := s.count()
	// A user's own keys are the user.
	for _, who := range []string{a, s.issuer.KeyWith(t, map[string]any{"user": userA}, readTraces, readContent)} {
		w := s.post(who, ask)
		require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), "rate_limited")
		require.NotEmpty(t, w.Header().Get("Retry-After"))
	}
	require.Equal(t, asked, s.count())
	require.Len(t, s.events.Sent(""), searchesAtOnce, "a refused search looked at nothing")
	require.Equal(t, http.StatusOK, s.post(b, ask).Code)
	open()
	running.Wait()
	for range searchesAtOnce {
		require.Equal(t, http.StatusOK, <-codes)
	}
	// Each gave its place back.
	for range 2 * searchesAtOnce {
		require.Equal(t, http.StatusOK, s.post(a, ask).Code)
	}
}

// A copy that ended without giving its places back holds them for a while and not for ever.
func TestSearch_PlaceOfALostCopy_Ends(t *testing.T) {
	s := search(t)
	a := s.member(allows, userA)
	for range searchesAtOnce {
		_, err := s.h.place(t.Context(), userA)
		require.NoError(t, err)
	}
	require.Equal(t, http.StatusTooManyRequests, s.post(a, ask).Code)
	s.clock.Add(placeLife)
	require.Equal(t, http.StatusOK, s.post(s.member(allows, userA), ask).Code)
}

func TestSearch_ManyAMinute_429(t *testing.T) {
	s := search(t)
	a := s.member(allows, userA)
	for range searchesAMinute {
		require.Equal(t, http.StatusOK, s.post(a, ask).Code)
	}
	require.Equal(t, http.StatusTooManyRequests, s.post(a, ask).Code)
}

// When it cannot be known how many searches run, the answer is no.
func TestSearch_CacheDown_NothingRead(t *testing.T) {
	s := search(t)
	a := s.member(allows, userA)
	s.cache.SetDown(true)
	w := s.post(a, ask)
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
	require.Zero(t, s.count())
	_, err := s.h.place(t.Context(), userA)
	require.Error(t, err)
}

func TestSearch_Bounds(t *testing.T) {
	s := search(t)
	a := s.member(allows, userA)
	for _, c := range [][2]string{
		{`{}`, "q"},
		{`{"q":" , "}`, "q"},
		{`{"q":"a b c d e f g h i j k"}`, "q"},
		{`{"q":"` + strings.Repeat("x", 1001) + `"}`, "q"},
		{`{"q":"hushword","moon":1}`, "body"},
		{`{"q":"hushword","limit":0}`, "limit"},
		{`{"q":"hushword","limit":201}`, "limit"},
		{`{"q":"hushword","cursor":"hushword"}`, "cursor"},
		{`{"q":"hushword","from":"2020-01-01T00:00:00Z"}`, "from"},
		{`{"q":"hushword","session":"` + strings.Repeat("x", 20<<10) + `"}`, "body"},
	} {
		body, field := c[0], c[1]
		w := s.post(a, body)
		require.Equal(t, http.StatusBadRequest, w.Code, field)
		require.Contains(t, w.Body.String(), `"field":"`+field+`"`)
		require.NotContains(t, w.Body.String(), "hushword")
	}
	require.Zero(t, s.count())
	require.Empty(t, s.events.Sent(""))
	require.Equal(t, http.StatusOK, s.post(a, `{"q":"a b c d e f g h i j, J"}`).Code)
}

// The words of a search can be a secret. They are in no line of the log.
func TestSearch_WordsNotLogged(t *testing.T) {
	var logs strings.Builder
	logx.Setup(&logs, "query", true)
	t.Cleanup(func() { logx.Setup(&strings.Builder{}, "", false) })
	s := search(t)
	a := s.member(allows, userA)
	require.Equal(t, http.StatusOK, s.post(a, ask).Code)
	s.post(a, `{"q":"hushword"`)
	require.NotEmpty(t, logs.String())
	require.NotContains(t, logs.String(), "hushword")
	b, err := json.Marshal(s.events.Sent(""))
	require.NoError(t, err)
	require.NotContains(t, string(b), "hushword")
}

// The statements of all callers together are fewer than the connections to the trace store (10), so a list always finds
// one. Who is refused is told when to come again, and no caller can take all places.
func TestSearch_ManyCallers_LeaveRoomForLists(t *testing.T) {
	s := search(t)
	gate, inside := make(chan struct{}), make(chan struct{}, 100)
	s.hold = func() {
		select {
		case <-gate:
		case inside <- struct{}{}:
			<-gate
		}
	}
	open := sync.OnceFunc(func() { close(gate) })
	defer open()
	var running sync.WaitGroup
	answers := make(chan *httptest.ResponseRecorder, 100)
	runs, refused := 0, 0
	try := func(id string) bool {
		token := s.member(allows, id)
		running.Go(func() { answers <- s.post(token, ask) })
		select {
		case <-inside:
			runs++
			return true
		case w := <-answers:
			require.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
			require.Contains(t, w.Body.String(), "rate_limited")
			require.NotEmpty(t, w.Header().Get("Retry-After"))
			refused++
			return false
		}
	}
	for try(userA) {
	}
	require.True(t, try(userB), "one caller took every place")
	for i := range 10 {
		try("usr_01j0000000000000000000001" + string(rune('0'+i)))
	}
	require.LessOrEqual(t, runs, 5, "searches can take the connections of the lists")
	require.Len(t, s.events.Sent(""), runs, "a refused search looked at nothing")
	open()
	running.Wait()
	// Every place is given back.
	for range 20 {
		require.Equal(t, http.StatusOK, s.post(s.member(allows, userB), ask).Code)
	}
}

// A word is letters, marks and digits of any script. Everything else ends it. What only joins letters is not of it.
func TestSearch_Words(t *testing.T) {
	for _, c := range [][]string{
		{"Raven, HALL raven", "raven", "hall"},
		{"a_b-c.d", "a", "b", "c", "d"},
		{"100% (sure)' OR 1=1", "100", "sure", "or", "1"},
		{"“quoted” … Ünder ÜNDER", "quoted", "ünder"},
		{"می\u200cخواهم کتاب", "میخواهم", "کتاب"},
		{"«سلام»، \u200fدنیا؟", "سلام", "دنیا"},
		{"हिन्दी में", "हिन्दी", "में"},
		{"cafe\u0301", "cafe\u0301"},
		{"❤\ufe0fraven x² 1\ufe0f\u20e3", "raven", "x", "1"},
		{"\u200c \u0301"},
		{"%_\\ .* {p1:String} ", "p1", "string"},
	} {
		require.Equal(t, append([]string{}, c[1:]...), append([]string{}, words(c[0])...), c[0])
	}
}
