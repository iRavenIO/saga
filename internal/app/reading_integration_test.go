//go:build integration

package app

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/apitest"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/query"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/stretchr/testify/require"
)

// recorder passes statements to the trace store and keeps their text.
type recorder struct {
	to chq.Querier
	mu sync.Mutex
	q  []string
	// before, when a test sets it, runs ahead of each statement.
	before func(ctx context.Context, q string, args []any)
}

func (r *recorder) Query(ctx context.Context, q string, args ...any) (driver.Rows, error) {
	r.mu.Lock()
	r.q = append(r.q, q)
	r.mu.Unlock()
	if r.before != nil {
		r.before(ctx, q, args)
	}
	return r.to.Query(ctx, q, args...)
}

// said gives the statements since the last call.
func (r *recorder) said() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := strings.Join(r.q, "\n")
	r.q = nil
	return out
}

// reading is the query service on the development stores with spans of the test.
type reading struct {
	*api
	s        *setup
	sent     *recorder
	reader   *chq.Reader
	queries  *query.Handlers
	now      time.Time
	dev, see string // a developer, who may read content, and a reader, who may not
}

func queryService(t *testing.T) *reading {
	t.Helper()
	s := prepare(t)
	s.migrate(t)
	return queriesOn(t, s)
}

// queriesOn is the query service on the stores of a test that made its tables.
func queriesOn(t *testing.T, s *setup) *reading {
	t.Helper()
	i := testkit.NewIssuer(t, s.store, clock.System{})
	rt := authz.NewRouter(authz.Deps{
		Limits:       httpx.Limits{Product: "saga", Cache: s.store, Clock: clock.System{}},
		BaseURL:      i.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil },
		Verifier:     i.Verifier(),
	})
	sent := &recorder{to: s.trace}
	reader := &chq.Reader{In: here, Conn: func(context.Context) (chq.Querier, error) { return sent, nil }, Tenant: s.stack.Tenant,
		Limits: chq.ReadLimits, Clock: clock.System{}}
	looks := testkit.Queue(s.stack.Tenant, testkit.Clock(time.Now()))
	h := &query.Handlers{Traces: reader, Views: &store.Views{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}},
		Clock: clock.System{}, Searches: s.store, Events: looks, Days: func() int64 { return 40 }}
	h.Register(rt)
	a := &api{issuer: i, h: rt.Public()}
	return &reading{api: a, s: s, sent: sent, reader: reader, queries: h, now: time.Now().UTC().Truncate(time.Millisecond),
		dev: a.token(t, "developer"), see: a.token(t, "reader")}
}

// odd is a name with every character that could end or change a value.
const odd = "o'brien \\' \\ \"x\"\ty\nz {p1:String} ?"

// span makes a span of a call, some time ago.
func (r *reading) span(trace, id string, ago time.Duration, change func(*domain.Span)) chq.Row {
	sp := &domain.Span{Facts: domain.Facts{Tenant: r.s.stack.Tenant, Trace: trace, Span: id, Kind: "call", Name: "chat",
		Source: "huginn", At: r.now.Add(-ago), Status: "ok"}}
	if change != nil {
		change(sp)
	}
	return chq.Row{Span: sp, Level: "content", WrittenAt: r.now, ContentUntil: r.now.Add(24 * time.Hour),
		RowUntil: r.now.Add(48 * time.Hour)}
}

// write stores spans as the writer does: the spans, then the row of each trace.
func (r *reading) write(t *testing.T, rows ...chq.Row) {
	t.Helper()
	spans := chq.Spans{Conn: r.s.trace.Conn, In: here}
	require.NoError(t, spans.Insert(t.Context(), rows))
	by := map[string][]string{}
	for _, row := range rows {
		by[row.Tenant] = append(by[row.Tenant], row.Trace)
	}
	for tenant, traces := range by {
		require.NoError(t, spans.Traces(t.Context(), tenant, traces))
	}
}

func (r *reading) score(t *testing.T, tenant, trace, name string, value float64, text string, removed uint8) {
	t.Helper()
	require.NoError(t, r.s.trace.Insert(t.Context(), "{saga}.score", [][]any{{tenant, "scr_" + trace + name + fmt.Sprint(removed, value),
		trace, "", "", name, value, text, "api", "usr_author", "", "a comment", r.now, removed, r.now.Add(time.Hour), r.now.Add(time.Hour), ""}}))
}

// seed writes three traces of the tenant and one of another: "one" an hour ago, "two" two hours ago, "old"
// thirty hours ago, which the default range does not reach.
func (r *reading) seed(t *testing.T) {
	t.Helper()
	r.write(t,
		r.span("one", "a", time.Hour, func(s *domain.Span) {
			s.User, s.Session, s.Model, s.Provider, s.Ms, s.Credits = "usr_a", "s1", "m1", "p1", 100, 10
			s.Tags = domain.Pairs{"env": "prod"}
			s.Input, s.Output, s.Media, s.Cut = "hushinput", "hushoutput", domain.Strings{"hushmedia"}, domain.Strings{"input"}
		}),
		r.span("two", "a", 2*time.Hour, func(s *domain.Span) {
			s.User, s.Session, s.Model, s.Provider, s.Ms, s.Credits = "usr_b", "s2", "m2", "p2", 500, 50
			s.Kind, s.Name, s.Status, s.Tags = "tool", odd, "error", domain.Pairs{"env": odd}
		}),
		r.span("old", "a", 30*time.Hour, func(s *domain.Span) { s.User, s.Session, s.Ms, s.Credits = "usr_a", "s1", 300, 30 }),
		r.span("foreign", "a", time.Hour, func(s *domain.Span) {
			s.Tenant, s.User, s.Session, s.Model, s.Credits = "other", "usr_a", "s1", "m1", 10
			s.Input = "hushforeign"
		}))
	r.score(t, r.s.stack.Tenant, "one", "quality", 0.9, "", 0)
	r.score(t, r.s.stack.Tenant, "two", "quality", 0.2, "", 0)
	r.score(t, r.s.stack.Tenant, "one", "gone", 0.1, "", 1)
	r.score(t, r.s.stack.Tenant, "one", "mood", 0, "glad", 0)
	r.score(t, "other", "one", "foreign", 0.1, "", 0)
}

func (r *reading) get(t *testing.T, who, path string) (int, string) {
	t.Helper()
	status, body := r.do(t, who, "GET", path, "")
	apitest.Answer(t, "GET", path, status, []byte(body))
	return status, body
}

// ids reads the given field of every entry of a list of an answer.
func column(t *testing.T, body, list, field string) []string {
	t.Helper()
	var out map[string]any
	require.NoError(t, json.Unmarshal([]byte(body), &out), body)
	got := []string{}
	for _, e := range out[list].([]any) {
		got = append(got, e.(map[string]any)[field].(string))
	}
	return got
}

func cursorOf(t *testing.T, body string) string {
	t.Helper()
	var out struct {
		Next *string `json:"next_cursor"`
	}
	require.NoError(t, json.Unmarshal([]byte(body), &out))
	if out.Next == nil {
		return ""
	}
	return *out.Next
}

// filtered asks for the list of traces and wants these, newest first.
func (r *reading) filtered(t *testing.T, q url.Values, want ...string) {
	t.Helper()
	status, body := r.get(t, r.see, "/saga/v1/traces?"+q.Encode())
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, append([]string{}, want...), column(t, body, "traces", "trace"), q.Encode())
}

func withData(t *testing.T) *reading {
	t.Helper()
	r := queryService(t)
	r.seed(t)
	return r
}

func (r *reading) ago(d time.Duration) string { return r.now.Add(-d).Format(time.RFC3339Nano) }

func TestFilter_From(t *testing.T) {
	r := withData(t)
	r.filtered(t, url.Values{}, "one", "two")
	r.filtered(t, url.Values{"from": {r.ago(90 * time.Minute)}}, "one")
	r.filtered(t, url.Values{"from": {r.ago(31 * time.Hour)}}, "one", "two", "old")
	// The longest range is the days that facts are kept, 40 here.
	status, body := r.get(t, r.see, "/saga/v1/traces?"+url.Values{"from": {r.ago(41 * 24 * time.Hour)}}.Encode())
	require.Equal(t, http.StatusBadRequest, status, body)
}

func TestFilter_To(t *testing.T) {
	r := withData(t)
	r.filtered(t, url.Values{"to": {r.ago(90 * time.Minute)}}, "two")
	// Without from, the range is the day before to.
	r.filtered(t, url.Values{"to": {r.ago(10 * time.Hour)}}, "old")
}

func TestFilter_User(t *testing.T) { withData(t).filtered(t, url.Values{"user": {"usr_a"}}, "one") }

func TestFilter_Session(t *testing.T) { withData(t).filtered(t, url.Values{"session": {"s2"}}, "two") }

func TestFilter_Name(t *testing.T) {
	r := withData(t)
	r.filtered(t, url.Values{"name": {odd}}, "two")
	r.filtered(t, url.Values{"name": {"chat", odd}}, "one", "two")
}

func TestFilter_Model(t *testing.T) { withData(t).filtered(t, url.Values{"model": {"m2"}}, "two") }

func TestFilter_Provider(t *testing.T) {
	withData(t).filtered(t, url.Values{"provider": {"p1"}}, "one")
}

func TestFilter_Status(t *testing.T) {
	r := withData(t)
	r.filtered(t, url.Values{"status": {"ok"}}, "one")
	r.filtered(t, url.Values{"status": {"error"}}, "two")
}

func TestFilter_Kind(t *testing.T) { withData(t).filtered(t, url.Values{"kind": {"tool"}}, "two") }

func TestFilter_Tags(t *testing.T) {
	r := withData(t)
	r.filtered(t, url.Values{"tag.env": {"prod"}}, "one")
	r.filtered(t, url.Values{"tag.env": {odd}}, "two")
	// A tag that is not there is not an empty tag.
	r.filtered(t, url.Values{"tag.team": {""}})
}

// spend adds a call of 50 credits to the trace two. The 50 that its tool has are not a cost, since Huginn did not
// measure them.
func (r *reading) spend(t *testing.T) {
	t.Helper()
	r.write(t, r.span("two", "b", 2*time.Hour, func(s *domain.Span) { s.Parent, s.Credits = "a", 50 }))
}

func TestFilter_MinCredits(t *testing.T) {
	r := withData(t)
	r.filtered(t, url.Values{"min_credits": {"11"}})
	r.spend(t)
	r.filtered(t, url.Values{"min_credits": {"11"}}, "two")
}

func TestFilter_MaxCredits(t *testing.T) {
	r := withData(t)
	r.filtered(t, url.Values{"max_credits": {"10"}}, "one", "two")
	r.spend(t)
	r.filtered(t, url.Values{"max_credits": {"10"}}, "one")
}

func TestFilter_MinMs(t *testing.T) { withData(t).filtered(t, url.Values{"min_ms": {"101"}}, "two") }

func TestFilter_MaxMs(t *testing.T) { withData(t).filtered(t, url.Values{"max_ms": {"100"}}, "one") }

func TestFilter_Score(t *testing.T) {
	r := withData(t)
	r.filtered(t, url.Values{"score.quality.below": {"0.5"}}, "two")
	r.filtered(t, url.Values{"score.quality.above": {"0.5"}}, "one")
	// Neither a removed score, nor another tenant's, nor a category counts.
	r.filtered(t, url.Values{"score.gone.below": {"1"}})
	r.filtered(t, url.Values{"score.foreign.below": {"1"}})
	r.filtered(t, url.Values{"score.mood.below": {"1"}})
}

// A word of the content is for search, which needs saga.content.read.
func TestFilter_Q(t *testing.T) {
	r := withData(t)
	for _, path := range []string{"traces", "sessions", "users"} {
		for _, who := range []string{r.see, r.dev} {
			status, body := r.get(t, who, "/saga/v1/"+path+"?q=hushinput")
			require.Equal(t, http.StatusBadRequest, status, body)
			require.Contains(t, body, `"field":"q"`)
		}
	}
}

func TestFilter_OnlyBoundValues(t *testing.T) {
	r := withData(t)
	r.sent.said()
	every := func(v string) string {
		q := url.Values{"user": {v}, "session": {v}, "name": {v}, "model": {v}, "provider": {v}, "kind": {v}, "tag.env": {v},
			"score." + v + ".below": {"1"}}
		status, body := r.get(t, r.see, "/saga/v1/traces?"+q.Encode())
		require.Equal(t, http.StatusOK, status, body)
		require.Equal(t, []string{}, column(t, body, "traces", "trace"))
		return r.sent.said()
	}
	plain := every("plain")
	for _, hostile := range []string{odd, "' OR 1=1 --", "x\\", "') UNION ALL SELECT * FROM {saga}.span --"} {
		require.Equal(t, plain, every(hostile), "a value changed the statement")
	}
	require.NotContains(t, plain, "plain")
	require.NotContains(t, plain, r.s.stack.Tenant)
	// The ids in a path and in a cursor are values too.
	for _, path := range []string{"sessions/", "users/"} {
		status, body := r.get(t, r.see, "/saga/v1/"+path+url.PathEscape("' OR 1=1 --"))
		require.Equal(t, http.StatusNotFound, status, body)
	}
	for _, id := range []string{"' OR 1=1 --", "x\\"} {
		status, body := r.get(t, r.see, "/saga/v1/traces?cursor="+httpx.EncodeCursor(map[string]any{"t": 0, "i": id}))
		require.Equal(t, http.StatusOK, status, body)
		require.Equal(t, []string{}, column(t, body, "traces", "trace"))
	}
}

func TestList_PagesAndCursor(t *testing.T) {
	r := withData(t)
	for _, c := range []struct {
		list, field string
		want        []string
	}{{"traces", "trace", []string{"one", "two"}}, {"sessions", "session", []string{"s1", "s2"}},
		{"users", "user", []string{"usr_a", "usr_b"}}} {
		status, body := r.get(t, r.see, "/saga/v1/"+c.list+"?limit=1")
		require.Equal(t, http.StatusOK, status, body)
		require.Equal(t, c.want[:1], column(t, body, c.list, c.field))
		status, body = r.get(t, r.see, "/saga/v1/"+c.list+"?limit=1&cursor="+cursorOf(t, body))
		require.Equal(t, http.StatusOK, status, body)
		require.Equal(t, c.want[1:], column(t, body, c.list, c.field))
		require.Empty(t, cursorOf(t, body))
	}
	for _, bad := range []string{"cursor=!!", "limit=0", "limit=201", "tenant=other", "cursor=" + httpx.EncodeCursor(map[string]any{"t": -1, "i": "x"}),
		"cursor=" + httpx.EncodeCursor(map[string]any{"t": 1, "i": "x", "by": "user"})} {
		status, body := r.get(t, r.see, "/saga/v1/traces?"+bad)
		require.Equal(t, http.StatusBadRequest, status, bad+body)
	}
}

func TestRead_PermissionAndTenant(t *testing.T) {
	r := withData(t)
	for _, path := range []string{"traces", "traces/one", "sessions", "sessions/s1", "users", "users/usr_a", "views"} {
		status, _ := r.get(t, "", "/saga/v1/"+path)
		require.Equal(t, http.StatusUnauthorized, status, path)
		status, _ = r.get(t, r.issuer.Key(t, "saga.ingest", "saga.content.read"), "/saga/v1/"+path)
		require.Equal(t, http.StatusForbidden, status, path)
		status, body := r.get(t, r.issuer.Key(t, "saga.traces.read"), "/saga/v1/"+path)
		require.Equal(t, http.StatusOK, status, body)
		require.NotContains(t, body, "foreign", path)
	}
	status, body := r.get(t, r.dev, "/saga/v1/traces/foreign")
	require.Equal(t, http.StatusNotFound, status, body)
	require.Contains(t, body, "trace_not_found")
	_, none := r.get(t, r.dev, "/saga/v1/traces/nothing")
	require.Contains(t, none, "trace_not_found")
}

func TestTrace_WithoutContentRead_FieldsAbsent(t *testing.T) {
	r := withData(t)
	span := func(who string) (map[string]any, map[string]any, string) {
		r.sent.said()
		status, body := r.get(t, who, "/saga/v1/traces/one")
		require.Equal(t, http.StatusOK, status, body)
		var out map[string]any
		require.NoError(t, json.Unmarshal([]byte(body), &out))
		return out, out["spans"].([]any)[0].(map[string]any), r.sent.said()
	}
	// As a whole word: input_token is a fact.
	content := `\b(input|output|media|cut|comment)\b`
	for _, who := range []string{r.see, r.issuer.Key(t, "saga.traces.read")} {
		tree, s, sent := span(who)
		require.Equal(t, false, tree["content"])
		for _, field := range []string{"input", "output", "media", "cut"} {
			require.NotContains(t, s, field)
		}
		require.Equal(t, "usr_a", s["user"])
		require.NotRegexp(t, content, sent, "content was selected for a caller who may not read it")
		require.NotContains(t, fmt.Sprint(tree), "hush")
	}
	for _, who := range []string{r.dev, r.issuer.Key(t, "saga.traces.read", "saga.content.read")} {
		tree, s, sent := span(who)
		require.Equal(t, true, tree["content"])
		require.Equal(t, "hushinput", s["input"])
		require.Equal(t, "hushoutput", s["output"])
		require.Equal(t, []any{"hushmedia"}, s["media"])
		require.Equal(t, []any{"input"}, s["cut"])
		require.Regexp(t, content, sent)
		require.Len(t, tree["scores"], 2)
	}
}

func TestTrace_Tree_2000Limit(t *testing.T) {
	r := queryService(t)
	rows := make([]chq.Row, 0, 2001)
	for i := range 2000 {
		rows = append(rows, r.span("big", fmt.Sprintf("s%04d", i), time.Hour-time.Duration(i)*time.Millisecond, func(s *domain.Span) {
			if i > 0 {
				s.Parent = "s0000"
			}
		}))
	}
	r.write(t, rows...)
	tree := func() (out struct {
		Spans     []struct{ Span, Parent string }
		Truncated bool
	}) {
		status, body := r.get(t, r.see, "/saga/v1/traces/big")
		require.Equal(t, http.StatusOK, status)
		require.NoError(t, json.Unmarshal([]byte(body), &out))
		return out
	}
	all := tree()
	require.Len(t, all.Spans, 2000)
	require.False(t, all.Truncated)
	require.Equal(t, "s0000", all.Spans[1].Parent)
	r.write(t, r.span("big", "s2000", time.Minute, nil))
	cut := tree()
	require.Len(t, cut.Spans, 2000)
	require.True(t, cut.Truncated)
	require.Equal(t, "s1999", cut.Spans[1999].Span)
}

func TestSessions(t *testing.T) {
	r := withData(t)
	status, body := r.get(t, r.see, "/saga/v1/sessions?from="+url.QueryEscape(r.ago(31*time.Hour)))
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, []string{"s1", "s2"}, column(t, body, "sessions", "session"))
	require.Contains(t, body, `"traces":2,"credits":40`)
	status, body = r.get(t, r.see, "/saga/v1/sessions?model=m2")
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, []string{"s2"}, column(t, body, "sessions", "session"))
	// One session is whole, in order of time.
	status, body = r.get(t, r.see, "/saga/v1/sessions/s1")
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, []string{"old", "one"}, column(t, body, "traces", "trace"))
	require.Contains(t, body, `"user":"usr_a"`)
	require.NotContains(t, body, "hush")
}

func TestUsers(t *testing.T) {
	r := withData(t)
	status, body := r.get(t, r.see, "/saga/v1/users")
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, []string{"usr_a", "usr_b"}, column(t, body, "users", "user"))
	require.Contains(t, body, `"scores":[{"name":"quality","average":0.2,"count":1}]`)
	status, body = r.get(t, r.see, "/saga/v1/users/usr_a")
	require.Equal(t, http.StatusOK, status, body)
	require.Contains(t, body, `"traces":2,"credits":40`)
	require.Contains(t, body, `"scores":[{"name":"quality","average":0.9,"count":1}]`)
}

func TestViews_OwnAndShared(t *testing.T) {
	r := queryService(t)
	ada := r.issuer.Token(t, map[string]any{"role": "reader"})
	bob := r.issuer.Token(t, map[string]any{"role": "owner"})
	save := func(who, name string, shared bool) string {
		body := fmt.Sprintf(`{"name":%q,"page":"traces","filter":{"status":"error","name":["a'b"]},"shared":%t}`, name, shared)
		status, out := r.do(t, who, "POST", "/saga/v1/views", body)
		apitest.Answer(t, "POST", "/saga/v1/views", status, []byte(out))
		require.Equal(t, http.StatusCreated, status, out)
		return made(t, out).ID
	}
	remove := func(who, id string) (int, string) {
		status, out := r.do(t, who, "DELETE", "/saga/v1/views/"+id, "")
		apitest.Answer(t, "DELETE", "/saga/v1/views/"+id, status, []byte(out))
		return status, out
	}
	private, shared := save(ada, "mine", false), save(ada, "ours", true)

	// The list may be a few milliseconds behind the writes.
	var body string
	require.Eventually(t, func() bool {
		_, body = r.get(t, ada, "/saga/v1/views?limit=1")
		return slices.Equal([]string{shared}, column(t, body, "views", "id"))
	}, 5*time.Second, 50*time.Millisecond)
	_, body = r.get(t, ada, "/saga/v1/views?limit=1&cursor="+cursorOf(t, body))
	require.Equal(t, []string{private}, column(t, body, "views", "id"))
	_, body = r.get(t, bob, "/saga/v1/views")
	require.Equal(t, []string{shared}, column(t, body, "views", "id"))
	status, body := r.get(t, bob, "/saga/v1/views/"+shared)
	require.Equal(t, http.StatusOK, status, body)

	// Another's private view is answered as one that does not exist.
	gone := "viw_01JZZZZZZZZZZZZZZZZZZZZZZZ"
	for _, ask := range []func(string) (int, string){
		func(id string) (int, string) { return r.get(t, bob, "/saga/v1/views/"+id) },
		func(id string) (int, string) { return remove(bob, id) },
	} {
		hidden, hiddenBody := ask(private)
		missing, missingBody := ask(gone)
		require.Equal(t, http.StatusNotFound, hidden)
		require.Equal(t, missing, hidden)
		require.Equal(t, withoutRequest(t, missingBody), withoutRequest(t, hiddenBody))
	}
	status, body = remove(bob, shared)
	require.Equal(t, http.StatusForbidden, status, body)
	status, body = r.get(t, ada, "/saga/v1/views/"+shared)
	require.Equal(t, http.StatusOK, status, body)
	// The store itself removes only its maker's.
	views := &store.Views{DB: r.s.db, Tenant: r.s.stack.Tenant}
	require.NoError(t, views.Delete(t.Context(), "usr_other", private))
	status, _ = r.get(t, ada, "/saga/v1/views/"+private)
	require.Equal(t, http.StatusOK, status)

	for body, field := range map[string]string{`{"page":"traces","filter":{}}`: "name", `{"name":"a","page":"X","filter":{}}`: "page",
		`{"name":"a","page":"traces","filter":{"hush":1}}`: "filter", `{"name":"a","page":"traces","filter":{"status":"hush"}}`: "filter",
		`{"name":"a","page":"traces","filter":{},"owner":"usr_other"}`: ""} {
		status, out := r.do(t, ada, "POST", "/saga/v1/views", body)
		require.Equal(t, http.StatusBadRequest, status, out)
		require.Contains(t, out, field)
		require.NotContains(t, out, "hush")
	}
	status, _ = remove(ada, private)
	require.Equal(t, http.StatusNoContent, status)
	status, _ = r.get(t, ada, "/saga/v1/views/"+private)
	require.Equal(t, http.StatusNotFound, status)
}

func withoutRequest(t *testing.T, body string) string {
	t.Helper()
	var out map[string]map[string]any
	require.NoError(t, json.Unmarshal([]byte(body), &out), body)
	delete(out["error"], "request_id")
	return fmt.Sprint(out)
}

// Each limit ends a statement, and neither the caller nor the log hears what ClickHouse said.
func TestRead_Limits(t *testing.T) {
	r := withData(t)
	// Enough rows that reading them takes memory that ClickHouse counts.
	r.many(t, 200_000)
	logs := &safeBuffer{}
	logx.Setup(logs, "query", true)
	t.Cleanup(func() { logx.Setup(logs, "", false) })
	for name, limits := range map[string]chq.Limits{
		"time":   {Time: time.Microsecond, Rows: 1e9, Memory: 1 << 30},
		"rows":   {Time: time.Minute, Rows: 1, Memory: 1 << 30},
		"memory": {Time: time.Minute, Rows: 1e9, Memory: 1 << 20},
	} {
		r.reader.Limits = limits
		status, body := r.get(t, r.see, "/saga/v1/traces?user=hushvalue")
		require.Equal(t, http.StatusServiceUnavailable, status, name+body)
		require.Contains(t, body, `"store":"trace"`)
		require.NotContains(t, body, "Code:")
		require.NotContains(t, body, "hushvalue")
	}
	require.Contains(t, logs.String(), "trace_store.read_failed")
	require.NotContains(t, logs.String(), "hushvalue")
	require.NotContains(t, logs.String(), "DB::")
}

// many adds rows of saga.trace that ClickHouse makes itself. Row i began i times 2.5 seconds ago.
func (r *reading) many(t *testing.T, n int) {
	t.Helper()
	const batch = 100_000
	for from := 0; from < n; from += batch {
		require.NoError(t, r.s.trace.Exec(t.Context(), fmt.Sprintf(`INSERT INTO {saga}.trace (tenant, trace, first_at, last_at, root_name, root_kind, user, session, spans, calls,
			errors, ms, input_token, output_token, credits, names, models, providers, tags, written_at, row_until) SELECT ?, concat('t', leftPad(toString(number), 7, '0')),
			fromUnixTimestamp64Milli(toInt64(? - number * 2500)), fromUnixTimestamp64Milli(toInt64(? - number * 2500 + 100)),
			'chat', 'call', concat('usr_', toString(number %% 1000)), concat('s', toString(number %% 100000)), 2, 1,
			toUInt32(number %% 100 = 7), toUInt32(number %% 1000), 10, 20, number %% 100,
			[concat('name', toString(number %% 20))], [concat('m', toString(number %% 10))], [concat('p', toString(number %% 5))],
			map('env', if(number %% 4 = 0, 'prod', 'test')), now64(3), now() + INTERVAL 2 DAY
			FROM numbers(%d, %d)`, from, min(batch, n-from)), r.s.stack.Tenant, r.now.UnixMilli(), r.now.UnixMilli()))
	}
}

// The program itself, started as the query service, reads the trace store that its settings name.
func TestQuery_ProgramReadsTheStoreOfTheSettings(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	i := testkit.NewIssuer(t, s.store, clock.System{})
	r := &reading{s: s, now: time.Now().UTC().Truncate(time.Millisecond)}
	r.seed(t)
	public, internal := freeAddress(t), freeAddress(t)
	cmd := exec.CommandContext(t.Context(), s.program, "query")
	// The last value of a name wins.
	cmd.Env = append(s.env, "ODIN_BASE_URL="+i.Base, "ODIN_HTTP_ADDR="+public, "ODIN_INTERNAL_ADDR="+internal)
	pipe, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	var log strings.Builder
	for lines := bufio.NewScanner(pipe); !strings.Contains(log.String(), `"service.ready"`); {
		require.True(t, lines.Scan(), "the service ended:\n%s", log.String())
		log.WriteString(lines.Text() + "\n")
	}
	request, err := http.NewRequestWithContext(t.Context(), "GET", "http://"+public+"/saga/v1/traces/one", nil)
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+i.Token(t, map[string]any{"role": "reader", "tid": s.stack.Tenant}))
	answer, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	defer func() { _ = answer.Body.Close() }()
	body, err := io.ReadAll(answer.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, answer.StatusCode, string(body))
	require.Contains(t, string(body), `"trace":"one"`)
	require.NotContains(t, string(body), "hush")
}

// moved is a clock that says one time.
type moved time.Time

func (m moved) Now() time.Time { return time.Time(m) }

// read gives an answer of one trace as it stands in JSON.
func (r *reading) tree(t *testing.T, who, path string) (out struct {
	Spans, Scores []map[string]any
}) {
	t.Helper()
	status, body := r.get(t, who, "/saga/v1/traces/"+path)
	require.Equal(t, http.StatusOK, status, "%.300s", body)
	require.NoError(t, json.Unmarshal([]byte(body), &out))
	return out
}

// ClickHouse removes what has ended only when it merges, so the rows are still there to be read. The service's
// clock is moved past their times; the server's own is not, so no merge takes them away.
func TestRead_Ended_NotShown(t *testing.T) {
	r := withData(t)
	short := r.span("one", "short", time.Minute, func(s *domain.Span) { s.Input = "hushshort" })
	short.RowUntil = r.now.Add(time.Hour)
	r.write(t, short)
	require.Len(t, r.tree(t, r.dev, "one").Spans, 2)

	r.reader.Clock = moved(r.now.Add(2 * time.Hour))
	spans := r.tree(t, r.dev, "one").Spans
	require.Len(t, spans, 1)
	require.Equal(t, "a", spans[0]["span"])
	require.Equal(t, "hushinput", spans[0]["input"])
	status, body := r.get(t, r.dev, "/saga/v1/traces/one?span=short")
	require.Equal(t, http.StatusNotFound, status, body)

	r.reader.Clock = moved(r.now.Add(25 * time.Hour))
	for _, path := range []string{"one", "one?span=a"} {
		s := r.tree(t, r.dev, path).Spans[0]
		require.Equal(t, "", s["input"], path)
		require.Equal(t, "", s["output"], path)
		require.Equal(t, []any{}, s["media"], path)
		require.Equal(t, "usr_a", s["user"], path)
	}

	r.reader.Clock = moved(r.now.Add(49 * time.Hour))
	for _, path := range []string{"traces", "sessions", "users"} {
		status, body := r.get(t, r.see, "/saga/v1/"+path)
		require.Equal(t, http.StatusOK, status, body)
		require.Equal(t, []string{}, column(t, body, path, strings.TrimSuffix(path, "s")), path)
	}
	for _, path := range []string{"traces/one", "sessions/s1", "users/usr_a"} {
		status, body := r.get(t, r.see, "/saga/v1/"+path)
		require.Equal(t, http.StatusNotFound, status, path+body)
	}
}

// sized is a span of trace "big" with content of this many bytes, half of it input.
func (r *reading) sized(id string, place, bytes int) chq.Row {
	return r.span("big", id, time.Hour-time.Duration(place)*time.Second, func(s *domain.Span) {
		s.Input, s.Output = strings.Repeat("i", bytes/2), strings.Repeat("o", bytes-bytes/2)
		s.Media, s.Cut = domain.Strings{"m"}, domain.Strings{"input"}
	})
}

// held checks which spans of an answer carry their content, and that the others say that they do not.
func held(t *testing.T, spans []map[string]any, with ...bool) {
	t.Helper()
	require.Len(t, spans, len(with))
	for i, s := range spans {
		for _, field := range []string{"input", "output", "media", "cut"} {
			_, there := s[field]
			require.Equal(t, with[i], there, "span %v, %s", s["span"], field)
		}
		require.Equal(t, !with[i], s["content_left_out"] == true, "span %v", s["span"])
	}
}

func TestTrace_ContentBound(t *testing.T) {
	const most = 32 << 20
	r := queryService(t)
	// Exactly the bound, then one byte that has no room.
	r.write(t, r.sized("a", 0, most/2), r.sized("b", 1, most/2), r.sized("c", 2, 1))
	spans := r.tree(t, r.dev, "big").Spans
	held(t, spans, true, true, false)
	require.Len(t, spans[1]["output"], most/4)
	// A span by itself brings the content that the whole trace had no room for.
	one := r.tree(t, r.dev, "big?span=c").Spans
	held(t, one, true)
	require.Equal(t, "o", one[0]["output"])
	// Without the permission nothing was left out, as nothing was to be given.
	r.sent.said()
	for _, path := range []string{"big", "big?span=c"} {
		for _, s := range r.tree(t, r.see, path).Spans {
			require.NotContains(t, s, "input")
			require.NotContains(t, s, "content_left_out")
		}
	}
	require.NotRegexp(t, `\b(input|output|media|cut|comment)\b`, r.sent.said())

	// One byte over: the second has no room, and a later one that fits is given.
	r.write(t, r.span("over", "a", time.Hour, func(s *domain.Span) { s.Input = strings.Repeat("i", most/2) }),
		r.span("over", "b", time.Minute, func(s *domain.Span) { s.Input = strings.Repeat("i", most/2+1) }),
		r.span("over", "c", time.Second, func(s *domain.Span) { s.Input = "i" }))
	held(t, r.tree(t, r.dev, "over").Spans, true, false, true)
}

func TestTrace_OneSpan(t *testing.T) {
	r := withData(t)
	r.write(t, r.span("one", "b", time.Minute, nil))
	spans := r.tree(t, r.dev, "one?span=b").Spans
	require.Len(t, spans, 1)
	require.Equal(t, "b", spans[0]["span"])
	// A span of another trace, or of another tenant, is not of this one.
	for _, path := range []string{"one?span=none", "one?span=", "two?span=b", "foreign?span=a", "one?span=%27"} {
		status, body := r.get(t, r.dev, "/saga/v1/traces/"+path)
		require.Equal(t, http.StatusNotFound, status, path+body)
		require.Contains(t, body, "trace_not_found", path)
	}
	for _, path := range []string{"one?tenant=other", "one?span=a&span=b", "one?span=a&q=x"} {
		status, body := r.get(t, r.dev, "/saga/v1/traces/"+path)
		require.Equal(t, http.StatusBadRequest, status, path+body)
	}
}

// A comment can quote the conversation.
func TestTrace_ScoreComment_NeedsContentRead(t *testing.T) {
	r := withData(t)
	r.sent.said()
	scores := r.tree(t, r.see, "one").Scores
	require.Len(t, scores, 2)
	for _, s := range scores {
		require.NotContains(t, s, "comment")
	}
	require.NotRegexp(t, `\bcomment\b`, r.sent.said())
	require.Equal(t, "glad", scores[0]["value_text"].(string)+scores[1]["value_text"].(string))
	for _, s := range r.tree(t, r.dev, "one").Scores {
		require.Equal(t, "a comment", s["comment"])
	}
}

// The words of a saved search are words of the content.
func TestViews_Q_NeedsContentRead(t *testing.T) {
	r := queryService(t)
	ada := r.issuer.Token(t, map[string]any{"role": "reader"})
	save := func(shared bool) string {
		status, out := r.do(t, ada, "POST", "/saga/v1/views",
			fmt.Sprintf(`{"name":"n","page":"search","filter":{"q":"hushword","status":"ok"},"shared":%t}`, shared))
		require.Equal(t, http.StatusCreated, status, out)
		require.Contains(t, out, "hushword")
		return made(t, out).ID
	}
	shared := save(true)
	save(false)
	for _, path := range []string{"/saga/v1/views", "/saga/v1/views/" + shared} {
		// The maker, though a reader, sees their own.
		_, own := r.get(t, ada, path)
		require.Contains(t, own, "hushword")
		require.NotContains(t, own, "q_left_out")
		for _, who := range []string{r.see, r.issuer.Key(t, "saga.traces.read")} {
			_, body := r.get(t, who, path)
			require.NotContains(t, body, "hushword")
			require.Contains(t, body, `"filter":{"status":"ok"}`)
			require.Contains(t, body, `"q_left_out":true`)
		}
		for _, who := range []string{r.dev, r.issuer.Key(t, "saga.traces.read", "saga.content.read")} {
			_, body := r.get(t, who, path)
			require.Contains(t, body, "hushword")
			require.NotContains(t, body, "q_left_out")
		}
	}
}
