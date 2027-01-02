//go:build integration

package app

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/content"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/evals"
	"github.com/iRavenIO/saga/internal/ingest"
	"github.com/iRavenIO/saga/internal/store"
)

// Two halves of the right to review. Neither opens a queue.
const (
	scoresOnly  = "scores-only-of-the-test"
	contentOnly = "content-only-of-the-test"
	evalsOnly   = "evals-only-of-the-test"
	// Each of these lacks one half of the right to read a trace with its content.
	evalsTraces  = "evals-and-traces-of-the-test"
	evalsContent = "evals-and-content-of-the-test"
	// Who runs experiments and changes nothing else.
	runsOnly = "runs-only-of-the-test"
	// Who reads items and rows, and no trace.
	rowsOnly = "rows-only-of-the-test"
)

func init() {
	authz.RegisterRole(scoresOnly, "saga.scores.write", "saga.config.read", "saga.traces.read")
	authz.RegisterRole(contentOnly, "saga.content.read", "saga.config.read", "saga.traces.read")
	authz.RegisterRole(evalsOnly, "saga.evals.write", "saga.config.read")
	authz.RegisterRole(evalsTraces, "saga.evals.write", "saga.config.read", "saga.traces.read")
	authz.RegisterRole(runsOnly, "saga.experiments.run", "saga.config.read")
	authz.RegisterRole(rowsOnly, "saga.evals.content")
	authz.RegisterRole(evalsContent, "saga.evals.write", "saga.config.read", "saga.content.read")
}

// judging is the evals service on the development stores, with a Huginn of the test.
type judging struct {
	*reading
	h *evals.Handlers
	a *api
	// outside is saga.evals.outside_tag.
	outside string
	clock   *testkit.FakeClock
	events  *testkit.FakeQueue
	// answer is what Huginn says to a call, and calls how often it was asked.
	answer atomic.Pointer[http.HandlerFunc]
	calls  atomic.Int64
	keyOff atomic.Bool
}

func evalsOn(t *testing.T) *judging {
	t.Helper()
	r := queryService(t)
	clk := testkit.Clock(time.Now())
	i := r.issuer
	rt := authz.NewRouter(authz.Deps{Limits: r.s.limits(t), BaseURL: i.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil }, Verifier: i.Verifier()})
	e := &judging{reading: r, clock: clk, events: testkit.Queue(r.s.stack.Tenant, clk)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		e.calls.Add(1)
		(*e.answer.Load())(w, q)
	}))
	t.Cleanup(server.Close)
	e.say(func(int64, string) string { return `{"value": 1, "reason": "it is good"}` })
	spans := chq.Spans{Conn: r.s.trace.Conn, In: here}
	db, tenant := r.s.db, r.s.stack.Tenant
	masks, err := content.Compile(nil)
	require.NoError(t, err)
	taker := &ingest.Handlers{Tenant: tenant, Clock: clk, Scores: spans, Configs: &store.ScoreConfigs{DB: db, Tenant: tenant, Clock: clk},
		Capture:     func() ingest.Capture { return ingest.Capture{Base: "content", MaxKB: 256} },
		ContentDays: func() int { return 90 }, FactsDays: func() int { return 400 },
		Masks: func(context.Context) (ingest.Masker, string, error) { return masks, "1", nil }}
	e.h = &evals.Handlers{Tenant: tenant, Clock: clk, Configs: &store.ScoreConfigs{DB: db, Tenant: tenant, Clock: clk},
		Reviews: &store.Reviews{DB: db, Tenant: tenant, Clock: clk}, Prompts: &store.Prompts{DB: db, Tenant: tenant, Clock: clk},
		Datasets: &store.Datasets{DB: db, Tenant: tenant, Clock: clk}, Judges: &store.Judges{DB: db, Tenant: tenant, Clock: clk},
		Experiments: &store.Experiments{DB: db, Tenant: tenant, Clock: clk}, Traces: r.reader,
		Write: func(context.Context) (chq.Spans, error) { return spans, nil }, Give: taker.Give, Cache: r.s.store, Events: e.events,
		On: func(context.Context) (bool, error) { return true, nil }, Kept: func() bool { return true }, Parallel: func() int { return 4 },
		OutsideTag: func() string { return e.outside },
		Huginn: evals.NewHuginn(server.URL, func(context.Context) ([]byte, error) {
			if e.keyOff.Load() {
				return nil, nil
			}
			return []byte("odk_test"), nil
		})}
	forget := func() { _ = r.s.store.Del(context.Background(), cache.Key("saga", "evals", "budget")) }
	forget()
	t.Cleanup(forget)
	e.h.Register(rt)
	e.a = &api{issuer: i, h: rt.Public()}
	r.queries.Prompts, r.queries.Published = e.h.Prompts, r.s.store
	return e
}

// say makes Huginn answer with a text made of the number of the call and what the last message said.
func (e *judging) say(text func(n int64, last string) string) {
	h := http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		b, _ := io.ReadAll(q.Body)
		var in struct{ Messages []domain.Message }
		_ = json.Unmarshal(b, &in)
		w.Header().Set("odin-call-id", ids.New("cal"))
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": map[string]any{
			"content": text(e.calls.Load(), in.Messages[len(in.Messages)-1].Content)}}}})
	})
	e.answer.Store(&h)
}

func (e *judging) refuse(status int, code string, details map[string]any) {
	h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": code, "message": "x", "details": details}})
	})
	e.answer.Store(&h)
}

// ceilingAfter lets some calls through and refuses the rest. It gives what answered before.
func (e *judging) ceilingAfter(calls int64, until time.Time) *http.HandlerFunc {
	good := e.answer.Load()
	var n atomic.Int64
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) <= calls {
			(*good)(w, r)
			return
		}
		w.WriteHeader(429)
		_ = json.NewEncoder(w).Encode(m{"error": m{"code": "ceiling_reached", "message": "x", "details": m{"resets_at": until}}})
	})
	e.answer.Store(&h)
	return good
}

// ask sends a request, wants this status and reads the answer.
func (e *judging) ask(t *testing.T, who, method, path, body string, want int) (out map[string]any) {
	t.Helper()
	status, text := e.a.do(t, who, method, path, body)
	require.Equal(t, want, status, "%s %s: %s", method, path, text)
	if text != "" && strings.HasPrefix(text, "{") {
		_ = json.Unmarshal([]byte(text), &out)
	}
	return out
}

func (e *judging) make(t *testing.T, path, body string) string {
	t.Helper()
	return e.ask(t, e.dev, "POST", path, body, 201)["id"].(string)
}

func (e *judging) config(t *testing.T, name string) string {
	t.Helper()
	return e.make(t, "/saga/v1/score-configs", `{"name":"`+name+`","type":"number","min":0,"max":1}`)
}

// chats writes calls with content, each in a trace of its own, that were written ten minutes from now: after what the
// test makes, and settled when the clock is moved on by an hour.
func (e *judging) chats(t *testing.T, n int, change func(i int, s *domain.Span)) {
	t.Helper()
	rows := make([]chq.Row, n)
	for i := range rows {
		rows[i] = e.span(fmt.Sprintf("c%03d", i), "a", time.Minute, func(s *domain.Span) {
			s.Input, s.Output = `{"messages":[{"role":"user","content":"question `+fmt.Sprint(i)+`"}]}`, "the answer"
			if change != nil {
				change(i, s)
			}
		})
		rows[i].WrittenAt = e.now.Add(10 * time.Minute)
	}
	e.write(t, rows...)
}

func (e *judging) scores(t *testing.T) [][2]string {
	t.Helper()
	return e.s.rows(t, "SELECT trace, concat(source, ':', author, ':', judge, ':', toString(value_number)) FROM {saga}.score FINAL WHERE removed = 0 AND tenant = '"+
		e.s.stack.Tenant+"' ORDER BY trace")
}

func TestConfig_Routes(t *testing.T) {
	e := evalsOn(t)
	id := e.config(t, "quality")
	at := "/saga/v1/score-configs"
	e.ask(t, e.dev, "POST", at, `{"name":"quality","type":"number"}`, 400)
	e.ask(t, e.dev, "POST", at, `{"name":"mood","type":"category"}`, 400)
	e.ask(t, e.dev, "POST", at, `{"name":"range","type":"number","min":2,"max":1}`, 400)
	e.ask(t, e.see, "POST", at, `{"name":"other","type":"number"}`, 403)
	require.Len(t, e.ask(t, e.see, "GET", at, "", 200)["score_configs"], 1)
	require.EqualValues(t, 2, e.ask(t, e.dev, "PATCH", at+"/"+id, `{"version":1,"description":"how good"}`, 200)["version"])
	e.ask(t, e.dev, "PATCH", at+"/"+id, `{"version":1,"description":"late"}`, 409)
	queue := e.make(t, "/saga/v1/review-queues", `{"name":"q","configs":["`+id+`"]}`)
	e.ask(t, e.dev, "DELETE", at+"/"+id, "", 409)
	e.ask(t, e.dev, "DELETE", "/saga/v1/review-queues/"+queue, "", 204)
	e.ask(t, e.dev, "DELETE", at+"/"+id, "", 204)
	e.ask(t, e.dev, "GET", at+"/"+id, "", 404)
}

// A queue shows content and takes scores, so it opens only to a person who holds both rights.
func TestQueue_WhoMayReview(t *testing.T) {
	e := evalsOn(t)
	e.chats(t, 1, nil)
	config := e.config(t, "quality")
	queue := "/saga/v1/review-queues/" + e.make(t, "/saga/v1/review-queues", `{"name":"q","configs":["`+config+`"],"sample_percent":0}`)
	e.ask(t, e.dev, "POST", queue+"/items", `{"trace":"none"}`, 404)
	item := e.ask(t, e.dev, "POST", queue+"/items", `{"trace":"c000"}`, 201)["id"].(string)
	require.Equal(t, item, e.ask(t, e.dev, "POST", queue+"/items", `{"trace":"c000"}`, 201)["id"], "twice is one item")
	// The developer holds the item, so what is refused below is refused for the right alone.
	e.ask(t, e.dev, "POST", queue+"/next", "", 200)

	done := `{"scores":[{"config":"` + config + `","value":1}]}`
	i := e.a.issuer
	for name, who := range map[string]string{
		"a reader":               e.a.token(t, "reader"),
		"scores without content": e.a.token(t, scoresOnly),
		"content without scores": e.a.token(t, contentOnly),
		"a member of no team":    i.Token(t, m{"sub": ids.New("usr")}),
		"an application":         i.AppToken(t, m{"role": "owner"}, "openid", "saga.ingest", "saga.scores.write", "saga.content.read"),
		"a key with both":        i.Key(t, "saga.scores.write", "saga.content.read"),
		"a user's own key":       i.KeyWith(t, m{"user": ids.New("usr")}, "saga.ingest"),
	} {
		for path, body := range map[string]string{"/items": `{"trace":"c000"}`, "/next": "", "/items/" + item + "/done": done, "/items/" + item + "/skip": ""} {
			status, text := e.a.do(t, who, "POST", queue+path, body)
			require.Equal(t, 403, status, "%s %s", name, path)
			require.NotContains(t, text, "question", name)
		}
	}
	require.Empty(t, e.scores(t))
	// Another person with both rights cannot close an item that is not theirs.
	other := i.Token(t, m{"role": "developer", "sub": ids.New("usr")})
	e.ask(t, other, "POST", queue+"/items/"+item+"/done", done, 409)
	e.ask(t, other, "POST", queue+"/items/"+item+"/skip", "", 409)
	require.Empty(t, e.scores(t))
}

func TestQueue_Next_OneReviewerPerItem(t *testing.T) {
	e := evalsOn(t)
	const items, people = 10, 20
	e.chats(t, items, nil)
	config, second := e.config(t, "quality"), e.config(t, "tone")
	id := e.make(t, "/saga/v1/review-queues", `{"name":"q","configs":["`+config+`"],"sample_percent":0}`)
	queue := "/saga/v1/review-queues/" + id
	for n := range items {
		e.ask(t, e.dev, "POST", queue+"/items", fmt.Sprintf(`{"trace":"c%03d"}`, n), 201)
	}
	who, got := make([]string, people), make([]string, people)
	for n := range who {
		who[n] = e.a.issuer.Token(t, m{"role": "developer", "sub": ids.New("usr")})
	}
	var all sync.WaitGroup
	for n := range who {
		all.Go(func() {
			status, body := e.a.do(t, who[n], "POST", queue+"/next", "")
			if status == 200 {
				var out struct{ Item struct{ ID, Trace string } }
				_ = json.Unmarshal([]byte(body), &out)
				got[n] = out.Item.ID
			}
		})
	}
	all.Wait()
	seen, holder := map[string]bool{}, -1
	for n, item := range got {
		if item == "" {
			continue
		}
		require.False(t, seen[item], "one item went to two")
		seen[item], holder = true, n
	}
	require.Len(t, seen, items)
	again := e.ask(t, who[holder], "POST", queue+"/next", "", 200)
	require.Equal(t, got[holder], again["item"].(map[string]any)["id"], "the same person keeps the item")
	require.Contains(t, fmt.Sprint(again["body"]), "question")

	done := queue + "/items/" + got[holder] + "/done"
	e.ask(t, who[holder], "POST", done, `{"scores":[{"config":"`+second+`","value":1}]}`, 400)
	e.ask(t, who[holder], "POST", done, `{"scores":[{"config":"`+config+`","value":2}]}`, 400)
	e.ask(t, who[holder], "POST", done, `{"scores":[]}`, 400)
	require.Empty(t, e.scores(t))
	e.ask(t, who[holder], "POST", done, `{"scores":[{"config":"`+config+`","value":1,"comment":"well said"}]}`, 200)
	require.Len(t, e.scores(t), 1)
	require.Contains(t, e.scores(t)[0][1], "review:usr_")
	e.ask(t, who[holder], "POST", done, `{"scores":[{"config":"`+config+`","value":0}]}`, 409)
	require.EqualValues(t, m{"open": 9.0, "done": 1.0, "skipped": 0.0}, e.ask(t, e.see, "GET", queue, "", 200)["items"])

	// After 15 minutes an item is free again, and its first reviewer can no longer close it.
	free := ""
	for n, item := range got {
		if item == "" {
			free = who[n]
		}
	}
	e.ask(t, free, "POST", queue+"/next", "", 204)
	e.clock.Add(store.ClaimLife + time.Second)
	taken := e.ask(t, free, "POST", queue+"/next", "", 200)["item"].(map[string]any)["id"].(string)
	for n, item := range got {
		if item == taken {
			e.ask(t, who[n], "POST", queue+"/items/"+taken+"/skip", "", 409)
		}
	}
	e.ask(t, free, "POST", queue+"/items/"+taken+"/skip", "", 204)
}

func TestQueue_Fill_SampleAndFilter(t *testing.T) {
	e := evalsOn(t)
	config := e.config(t, "quality")
	e.ask(t, e.dev, "POST", "/saga/v1/review-queues", `{"name":"bad","configs":["`+config+`"],"filter":{"q":"words"}}`, 400)
	all := e.make(t, "/saga/v1/review-queues", `{"name":"all","configs":["`+config+`"]}`)
	some := e.make(t, "/saga/v1/review-queues", `{"name":"some","configs":["`+config+`"],"filter":{"model":["m1"]}}`)
	part := e.make(t, "/saga/v1/review-queues", `{"name":"part","configs":["`+config+`"],"sample_percent":30}`)
	none := e.make(t, "/saga/v1/review-queues", `{"name":"none","configs":["`+config+`"],"sample_percent":0}`)
	e.chats(t, 200, func(i int, s *domain.Span) {
		if i < 5 {
			s.Model = "m1"
		}
	})
	e.clock.Add(time.Hour)
	for range 2 { // the second round adds nothing
		require.NoError(t, e.h.FillQueues(t.Context()))
	}
	counts, err := e.h.Reviews.Counts(t.Context(), "")
	require.NoError(t, err)
	require.EqualValues(t, 200, counts[all].Open)
	require.EqualValues(t, 5, counts[some].Open)
	require.Zero(t, counts[none].Open)
	// The ids of the traces are fixed, so the share of them is too.
	require.EqualValues(t, 63, counts[part].Open)
}

func TestPrompt_Routes(t *testing.T) {
	e := evalsOn(t)
	at := "/saga/v1/admin/prompts"
	program, person := e.reading.issuer.Key(t, "saga.prompts.read"), e.reading.issuer.Token(t, m{"sub": ids.New("usr")})
	serves := func(who, query string) (int, string) { return e.do(t, who, "GET", "/saga/v1/prompts/greet"+query, "") }
	version := func(query string) float64 {
		t.Helper()
		status, body := serves(program, query)
		require.Equal(t, 200, status, body)
		var out map[string]any
		require.NoError(t, json.Unmarshal([]byte(body), &out))
		return out["version"].(float64)
	}
	e.ask(t, e.dev, "POST", at, `{"name":"greet","kind":"text"}`, 201)
	e.ask(t, e.dev, "POST", at, `{"name":"greet","kind":"text"}`, 400)
	status, _ := serves(program, "")
	require.Equal(t, 404, status)
	first := e.ask(t, e.dev, "POST", at+"/greet/versions", `{"body":"Hello {{who}} of {{city}}, {{who}}","config":{"temperature":0}}`, 201)
	require.Equal(t, []any{"who", "city"}, first["variables"])

	// Many at once each get a number of their own.
	var all sync.WaitGroup
	for range 10 {
		all.Go(func() { e.a.do(t, e.dev, "POST", at+"/greet/versions", `{"body":"another"}`) })
	}
	all.Wait()
	page := e.ask(t, e.see, "GET", at+"/greet", "", 200)
	numbers := map[float64]bool{}
	for _, v := range page["versions"].([]any) {
		numbers[v.(map[string]any)["version"].(float64)] = true
	}
	require.Len(t, numbers, 11)
	require.Equal(t, 11.0, version("?label=latest"))
	require.Equal(t, 1.0, version("?version=1"))

	e.ask(t, e.dev, "PUT", at+"/greet/labels/production", `{"version":1}`, 200)
	require.Equal(t, 1.0, version(""))
	e.ask(t, e.dev, "PUT", at+"/greet/labels/production", `{"version":2}`, 200)
	require.Equal(t, 2.0, version(""), "a moved label is served at once")
	// What the cache lost, or a late write put there, the next minute mends.
	require.NoError(t, e.s.store.Set(t.Context(), domain.PromptKey("greet", "production"), `{"name":"greet","kind":"text","version":1,"label":"production","body":"x","variables":[],"config":{}}`, time.Minute))
	require.Equal(t, 1.0, version(""))
	require.NoError(t, e.h.PublishPrompts(t.Context()))
	require.Equal(t, 2.0, version(""))

	e.ask(t, e.dev, "PUT", at+"/greet/labels/latest", `{"version":1}`, 400)
	e.ask(t, e.dev, "DELETE", at+"/greet/labels/latest", "", 400)
	e.ask(t, e.dev, "PUT", at+"/greet/labels/v1", `{"version":2}`, 400)
	e.ask(t, e.dev, "PUT", at+"/greet/labels/test", `{"version":99}`, 404)
	e.ask(t, e.dev, "DELETE", at+"/greet/labels/production", "", 204)
	// A read a few milliseconds behind may put the old entry back for its three minutes, so each try clears the cache.
	require.Eventually(t, func() bool {
		if e.s.store.Del(t.Context(), domain.PromptKey("greet", "production")) != nil {
			return false
		}
		status, _ = serves(program, "")
		return status == 404
	}, 5*time.Second, 50*time.Millisecond)

	// Any signed-in user reads a prompt. A program without the scope and another application do not.
	status, _ = serves(person, "?version=1")
	require.Equal(t, 200, status)
	status, _ = serves(e.reading.issuer.Key(t, "saga.ingest"), "?version=1")
	require.Equal(t, 403, status)
	status, _ = serves(e.reading.issuer.AppToken(t, m{"role": "owner"}, "openid", "saga.prompts.read"), "?version=1")
	require.Equal(t, 403, status)

	for n, score := range []float64{0.25, 0.75} {
		trace := fmt.Sprintf("p%d", n+1)
		e.write(t, e.span(trace, "a", time.Minute, func(s *domain.Span) { s.PromptName, s.PromptVersion = "greet", uint32(n+1) }))
		e.score(t, e.s.stack.Tenant, trace, "quality", score, "", 0)
	}
	both := e.ask(t, e.dev, "GET", at+"/greet/compare?a=1&b=2", "", 200)
	require.Equal(t, []any{m{"name": "quality", "average": 0.25, "count": 1.0}}, both["a"].(map[string]any)["scores"])
	require.Equal(t, []any{m{"name": "quality", "average": 0.75, "count": 1.0}}, both["b"].(map[string]any)["scores"])
	e.ask(t, e.a.token(t, evalsOnly), "GET", at+"/greet/compare?a=1&b=2", "", 403)
}

func TestDataset_Routes(t *testing.T) {
	e := evalsOn(t)
	id := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	at := "/saga/v1/datasets/" + id
	made := e.ask(t, e.dev, "POST", at+"/items", `{"items":[{"input":"one","expected":"1"},{"input":{"q": 2},"meta":{"k":"v"}}]}`, 201)
	require.Equal(t, 1.0, made["version"])
	gone := made["ids"].([]any)[0].(string)
	e.ask(t, e.dev, "POST", at+"/items", `{"items":[{"input":"three"}]}`, 201)
	e.ask(t, e.dev, "DELETE", at+"/items/"+gone, "", 204)
	e.ask(t, e.dev, "DELETE", at+"/items/"+gone, "", 404)
	inputs := func(version int) (out []any) {
		for _, v := range e.ask(t, e.dev, "GET", fmt.Sprintf("%s/items?version=%d", at, version), "", 200)["items"].([]any) {
			out = append(out, v.(map[string]any)["input"])
		}
		return out
	}
	// Each version shows what it was, also after the store has put its parts together.
	for range 2 {
		require.ElementsMatch(t, []any{"one", m{"q": 2.0}}, inputs(1))
		require.ElementsMatch(t, []any{"one", m{"q": 2.0}, "three"}, inputs(2))
		require.ElementsMatch(t, []any{m{"q": 2.0}, "three"}, inputs(3))
		require.NoError(t, e.s.trace.Exec(t.Context(), "OPTIMIZE TABLE {saga}.dataset_item FINAL"))
	}
	require.Equal(t, 2.0, e.ask(t, e.see, "GET", at, "", 200)["items"])

	e.chats(t, 6, func(i int, s *domain.Span) {
		if i == 5 {
			s.Input = ""
		}
	})
	from := `{"filter":{},"limit":100}`
	for _, role := range []string{evalsOnly, evalsTraces, evalsContent} {
		e.ask(t, e.a.token(t, role), "POST", at+"/items/from-traces", from, 403)
	}
	e.ask(t, e.see, "GET", at+"/items", "", 403)
	e.ask(t, e.see, "GET", at+"/export", "", 403)
	require.Equal(t, 5.0, e.ask(t, e.dev, "POST", at+"/items/from-traces", from, 201)["added"])
	require.Equal(t, 0.0, e.ask(t, e.dev, "POST", at+"/items/from-traces", from, 201)["added"], "a call is one item")

	for _, v := range e.ask(t, e.dev, "GET", at+"/items", "", 200)["items"].([]any) {
		i := v.(map[string]any)
		require.Equal(t, i["from_trace"] != "", i["from_span"] == "a", "an item says which call it came from")
	}

	// Content leaves in bulk only with saga.export, and only when that is recorded.
	e.ask(t, e.dev, "GET", at+"/export", "", 403)
	admin := e.a.token(t, "admin")
	e.events.SetDown(true)
	status, lines := e.a.do(t, admin, "GET", at+"/export", "")
	require.Equal(t, 503, status)
	require.NotContains(t, lines, "question")
	e.events.SetDown(false)
	require.Empty(t, e.events.Sent("odin.saga.export.made"))
	status, lines = e.a.do(t, admin, "GET", at+"/export", "")
	require.Equal(t, 200, status)
	require.Len(t, strings.Split(strings.TrimSpace(lines), "\n"), 7)
	status, lines = e.a.do(t, admin, "GET", at+"/export?format=finetune", "")
	require.Equal(t, 200, status)
	require.Len(t, strings.Split(strings.TrimSpace(lines), "\n"), 5)
	require.Contains(t, lines, `{"role":"assistant","content":"the answer"}`)
	sent := e.events.Sent("odin.saga.export.made")
	require.Len(t, sent, 2)
	version := fmt.Sprint(e.ask(t, e.dev, "GET", at, "", 200)["version"])
	for i, want := range []string{`"format":"jsonl","items":7}`, `"format":"finetune","items":5}`} {
		want = `{"dataset":"` + id + `","version":` + version + `,` + want
		require.JSONEq(t, want, string(sent[i].Message.Data))
		require.Equal(t, "user", sent[i].Message.Actor.Kind)
		require.NotEmpty(t, sent[i].Message.Actor.ID)
	}
	e.ask(t, e.dev, "DELETE", at, "", 204)
	require.Empty(t, e.s.rows(t, "SELECT item, '' FROM {saga}.dataset_item WHERE dataset = '"+id+"'"))
}

func (e *judging) judge(t *testing.T, config, more string) string {
	t.Helper()
	return e.make(t, "/saga/v1/judges", `{"name":"`+ids.New("n")+`","model_name":"fast","instruction":"Is it good?","config":"`+config+`"`+more+`}`)
}

func (e *judging) round(t *testing.T, id string) {
	t.Helper()
	j, err := e.h.Judges.Get(t.Context(), id)
	require.NoError(t, err)
	require.NoError(t, e.h.JudgeRound(t.Context(), j))
}

func TestJudge_ScoresOnceAndGoesOnAfterTheCeiling(t *testing.T) {
	e := evalsOn(t)
	config := e.config(t, "quality")
	id := e.judge(t, config, `,"enabled":true`)
	e.chats(t, 12, func(i int, s *domain.Span) {
		if i >= 10 {
			s.Tags = domain.Pairs{"saga": "judge"} // calls of Saga itself
		}
	})
	e.clock.Add(time.Hour)
	until := e.clock.Now().Add(2 * time.Hour).UTC().Truncate(time.Second)
	good := e.ceilingAfter(5, until)
	e.round(t, id)
	require.Len(t, e.scores(t), 5)
	seen := e.ask(t, e.see, "GET", "/saga/v1/judges/"+id, "", 200)
	require.Equal(t, until.Format(time.RFC3339), seen["paused_until"])
	raised := func(what string) int { return len(e.events.Sent("odin.saga.alert." + what)) }
	require.Equal(t, 1, raised("raised"))
	asked := e.calls.Load()
	e.round(t, id)
	require.Equal(t, asked, e.calls.Load(), "a judge that waits asks nothing")

	e.clock.Add(3 * time.Hour)
	e.answer.Store(good)
	e.round(t, id)
	scores := e.scores(t)
	require.Len(t, scores, 10, "every call has one score, and those of Saga none")
	require.Contains(t, scores[0][1], "judge::"+id)
	asked = e.calls.Load()
	e.round(t, id)
	require.Equal(t, asked, e.calls.Load(), "no call is judged again")
	e.h.Minute(t.Context())
	require.Eventually(t, func() bool { return raised("cleared") == 1 }, 10*time.Second, 50*time.Millisecond)
}

func TestJudge_TryAndRights(t *testing.T) {
	e := evalsOn(t)
	e.chats(t, 1, nil)
	config := e.config(t, "quality")
	id := e.judge(t, config, "")
	try := "/saga/v1/judges/" + id + "/try"
	span := `{"trace":"c000","span":"a"}`
	e.ask(t, e.a.token(t, evalsOnly), "POST", try, span, 403)
	e.ask(t, e.see, "POST", try, span, 403)
	require.Zero(t, e.calls.Load())
	out := e.ask(t, e.dev, "POST", try, span, 200)
	require.Equal(t, 1.0, out["value"])
	require.Empty(t, e.scores(t))
	e.ask(t, e.dev, "POST", try, `{"trace":"none","span":"a"}`, 404)
	e.say(func(int64, string) string { return `{"value": 7}` })
	e.ask(t, e.dev, "POST", try, span, 502)
	e.say(func(int64, string) string { return `Well: {"value": 1}` })
	told := e.ask(t, e.dev, "POST", try, span, 502)["error"].(map[string]any)["details"].(map[string]any)
	require.Equal(t, "unreadable", told["reason"])
	require.Contains(t, told["help"], "not one complete JSON object")
	e.refuse(429, "ceiling_reached", m{"resets_at": time.Now().Add(time.Hour)})
	e.ask(t, e.dev, "POST", try, span, 429)

	on := `{"version":1,"enabled":true}`
	e.keyOff.Store(true)
	e.ask(t, e.dev, "PATCH", "/saga/v1/judges/"+id, on, 409)
	e.keyOff.Store(false)
	e.h.Kept = func() bool { return false }
	e.ask(t, e.dev, "PATCH", "/saga/v1/judges/"+id, on, 409)
}

// Who reads only items and rows learns whose an item is as a hash, and never finds the trace.
func TestContent_OfItemsAndRowsAlone(t *testing.T) {
	e := evalsOn(t)
	e.outside = "delivery"
	e.chats(t, 4, func(i int, s *domain.Span) {
		s.User = []string{"usr_ann", "usr_ann", "usr_bob", ""}[i]
		if i == 1 {
			s.Tags = domain.Pairs{"delivery": "d1"}
		}
	})
	e.clock.Add(time.Hour)
	who := e.a.token(t, rowsOnly)
	fill := func(name string) string {
		set := e.make(t, "/saga/v1/datasets", `{"name":"`+name+`"}`)
		items := "/saga/v1/datasets/" + set + "/items"
		e.ask(t, e.dev, "POST", items+"/from-traces", `{"filter":{}}`, 201)
		e.ask(t, e.dev, "POST", items, `{"items":[{"input":"by hand","person":"usr_ann"},{"input":"of nobody"}]}`, 201)
		return set
	}
	list := func(token, set string) map[string]map[string]any {
		out := map[string]map[string]any{}
		for _, v := range e.ask(t, token, "GET", "/saga/v1/datasets/"+set+"/items", "", 200)["items"].([]any) {
			item := v.(map[string]any)
			text, err := json.Marshal(item["input"])
			require.NoError(t, err)
			out[regexp.MustCompile(`question \d|by hand|of nobody`).FindString(string(text))] = item
		}
		require.Len(t, out, 6)
		return out
	}
	one, two := fill("one"), fill("two")
	items := list(who, one)
	for name, item := range items {
		require.NotContains(t, item, "from_trace", name)
		require.NotContains(t, item, "from_span", name)
	}
	ann := items["question 0"]["person"]
	require.Len(t, ann, 32)
	require.Equal(t, ann, items["question 1"]["person"])
	require.Equal(t, ann, items["by hand"]["person"], "a person who is given is hashed as the user of a trace is")
	require.NotEqual(t, ann, items["question 2"]["person"])
	require.NotContains(t, items["question 3"], "person")
	require.NotContains(t, items["of nobody"], "person")
	require.NotEqual(t, ann, list(who, two)["question 0"]["person"], "each dataset has its own secret")
	for name, outside := range map[string]bool{"question 0": false, "question 1": true, "by hand": false} {
		require.Equal(t, outside, items[name]["outside"], name)
	}
	require.Equal(t, "c000", list(e.dev, one)["question 0"]["from_trace"])
	require.NotContains(t, e.s.rows(t, "SELECT item, person FROM {saga}.dataset_item WHERE tenant = '"+e.s.stack.Tenant+"'"), "usr_ann")
	e.outside = ""
	items = list(who, one)
	require.NotContains(t, items["question 1"], "outside", "without the setting nobody knows")
	require.Equal(t, false, items["by hand"]["outside"])
	long := `{"items":[{"input":"x","person":"` + strings.Repeat("p", 65) + `"}]}`
	e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+one+"/items", long, 400)

	at := "/saga/v1/experiments/" + e.make(t, "/saga/v1/experiments", `{"name":"x","dataset":"`+one+`","target":{"name":"fast","system":{"text":"be short"}}}`)
	e.say(func(int64, string) string { return "an answer" })
	require.NoError(t, e.h.RunExperiment(t.Context(), strings.TrimPrefix(at, "/saga/v1/experiments/")))
	got := e.ask(t, who, "GET", at+"?rows=1", "", 200)
	rows := got["rows"].([]any)
	require.NotEmpty(t, rows)
	for _, v := range rows {
		require.Equal(t, "an answer", v.(map[string]any)["output"])
		require.NotContains(t, v, "trace")
	}
	text, err := json.Marshal(got)
	require.NoError(t, err)
	require.NotContains(t, string(text), "be short")
	require.Contains(t, e.ask(t, e.dev, "GET", at+"?rows=1", "", 200)["rows"].([]any)[0], "trace")
	e.ask(t, e.a.token(t, runsOnly), "GET", at+"?rows=1", "", 403)
	for _, path := range []string{"/saga/v1/datasets", "/saga/v1/datasets/" + one, "/saga/v1/datasets/" + one + "/export", "/saga/v1/experiments", "/saga/v1/judges"} {
		e.ask(t, who, "GET", path, "", 403)
	}
	e.ask(t, who, "POST", "/saga/v1/datasets/"+one+"/items", `{"items":[{"input":"x"}]}`, 403)
}

// Who may run experiments changes no prompt and no judge, and removes nothing.
func TestExperiment_ByWhoOnlyRunsThem(t *testing.T) {
	e := evalsOn(t)
	who := e.a.token(t, runsOnly)
	e.ask(t, e.dev, "POST", "/saga/v1/admin/prompts", `{"name":"p","kind":"text"}`, 201)
	e.ask(t, e.dev, "POST", "/saga/v1/admin/prompts/p/versions", `{"body":"hello"}`, 201)
	judge := e.judge(t, e.config(t, "quality"), "")
	set := e.ask(t, who, "POST", "/saga/v1/datasets", `{"name":"d"}`, 201)["id"].(string)
	items := "/saga/v1/datasets/" + set + "/items"
	item := e.ask(t, who, "POST", items, `{"items":[{"input":"one"}]}`, 201)["ids"].([]any)[0].(string)
	at := "/saga/v1/experiments"
	id := e.ask(t, who, "POST", at, `{"name":"x","dataset":"`+set+`","target":{"name":"fast"},"judges":["`+judge+`"]}`, 201)["id"].(string)
	e.ask(t, who, "POST", at+"/"+id+"/stop", "", 200)
	e.ask(t, who, "POST", at+"/"+id+"/continue", "", 200)
	e.ask(t, who, "GET", at+"/"+id, "", 200)
	for _, c := range [][3]string{
		{"POST", "/saga/v1/admin/prompts/p/versions", `{"body":"other"}`}, {"PUT", "/saga/v1/admin/prompts/p/labels/live", `{"version":1}`},
		{"PATCH", "/saga/v1/judges/" + judge, `{"version":1,"name":"n"}`}, {"PATCH", "/saga/v1/datasets/" + set, `{"version":1,"name":"n"}`},
		{"DELETE", "/saga/v1/judges/" + judge, ""}, {"DELETE", "/saga/v1/datasets/" + set, ""}, {"DELETE", items + "/" + item, ""},
		{"DELETE", at + "/" + id, ""}, {"GET", items, ""},
	} {
		e.ask(t, who, c[0], c[1], c[2], 403)
	}
}

func TestExperiment_RunStopContinueCompare(t *testing.T) {
	e := evalsOn(t)
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	list := make([]string, 12)
	for i := range list {
		list[i] = fmt.Sprintf(`{"input":"item %d"}`, i)
	}
	e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[`+strings.Join(list, ",")+`]}`, 201)
	judge := e.judge(t, e.config(t, "quality"), "")
	at := "/saga/v1/experiments"
	start := func(name string) string {
		return e.make(t, at, `{"name":"`+name+`","dataset":"`+set+`","target":{"name":"fast"},"judges":["`+judge+`"]}`)
	}
	e.ask(t, e.dev, "POST", at, `{"name":"x","dataset":"`+set+`","target":{"name":"fast","model":"m","provider":"p"}}`, 400)
	state := func(id string) map[string]any { return e.ask(t, e.see, "GET", at+"/"+id, "", 200) }

	// The ceiling comes after some of the calls. The rest is done when it goes on, and nothing that is done again.
	first := start("first")
	var asked sync.Map
	reply := func(n int64, last string) string {
		if strings.HasPrefix(last, "BEGIN INPUT ") {
			return `{"value": 1}`
		}
		v, _ := asked.LoadOrStore(last, new(atomic.Int64))
		v.(*atomic.Int64).Add(1)
		return "answer to " + last
	}
	e.say(reply)
	good := e.ceilingAfter(9, time.Now().Add(time.Hour))
	require.NoError(t, e.h.RunExperiment(t.Context(), first))
	require.Equal(t, "stopped", state(first)["state"])
	before, err := e.reader.ItemsBegun(t.Context(), first)
	require.NoError(t, err)
	maps.DeleteFunc(before, func(_ string, row chq.ExperimentRow) bool { return row.Error != "" })
	require.NotEmpty(t, before)
	require.Less(t, len(before), 12)
	calls := e.calls.Load()
	require.NoError(t, e.h.RunExperiment(t.Context(), first), "a stopped one does not run")
	require.Equal(t, calls, e.calls.Load())

	e.answer.Store(good)
	e.ask(t, e.dev, "POST", at+"/"+first+"/continue", "", 200)
	require.NoError(t, e.h.RunExperiment(t.Context(), first))
	end := state(first)
	require.Equal(t, []any{"finished", 12.0, 12.0, 0.0}, []any{end["state"], end["total"], end["done"], end["failed"]})
	require.Len(t, e.events.Sent("odin.saga.experiment.finished"), 1)
	require.Equal(t, calls+2*int64(12-len(before)), e.calls.Load(), "only what had no row was called")

	// Output is content.
	rows := func(who string) map[string]any {
		return e.ask(t, who, "GET", at+"/"+first+"?rows=1", "", 200)["rows"].([]any)[0].(map[string]any)
	}
	require.Contains(t, rows(e.dev)["output"], "answer to item")
	require.NotContains(t, rows(e.see), "output")
	e.ask(t, e.a.token(t, evalsOnly), "GET", at+"/"+first+"?rows=1", "", 403)

	// Failed calls make rows with an error, and are done again on continue.
	second := start("second")
	e.refuse(400, "invalid_request", nil)
	require.NoError(t, e.h.RunExperiment(t.Context(), second))
	require.Equal(t, 12.0, state(second)["failed"])
	e.say(func(_ int64, last string) string {
		if strings.HasPrefix(last, "BEGIN INPUT ") {
			if strings.Contains(last, "item 3\n") {
				return `{"value": 0}`
			}
			return `{"value": 1}`
		}
		return "other"
	})
	e.ask(t, e.dev, "POST", at+"/"+second+"/continue", "", 200)
	require.NoError(t, e.h.RunExperiment(t.Context(), second))
	require.Equal(t, 0.0, state(second)["failed"])
	both := e.ask(t, e.dev, "GET", at+"/compare?ids="+first+","+second, "", 200)
	require.Len(t, both["differ"], 1)
	require.Len(t, both["experiments"], 2)

	e.ask(t, e.dev, "DELETE", "/saga/v1/datasets/"+set, "", 409)
	e.ask(t, e.dev, "DELETE", at+"/"+first, "", 204)
	e.ask(t, e.dev, "GET", at+"/"+first, "", 404)
}

// An answer of a judge that is not of its form costs the experiment that score alone, and the judge says so.
func TestExperiment_JudgeNotOfTheForm_JudgeShowsIt(t *testing.T) {
	e := evalsOn(t)
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[{"input":"a"},{"input":"b"}]}`, 201)
	id := e.judge(t, e.config(t, "quality"), "")
	problem := func() any { return e.ask(t, e.see, "GET", "/saga/v1/judges/"+id, "", 200)["problem"] }
	require.Nil(t, problem())
	e.say(func(_ int64, last string) string {
		if strings.HasPrefix(last, "BEGIN INPUT ") {
			return `Well: {"value": 1}`
		}
		return "fine"
	})
	at := "/saga/v1/experiments"
	run := e.make(t, at, `{"name":"x","dataset":"`+set+`","target":{"name":"fast"},"judges":["`+id+`"]}`)
	require.NoError(t, e.h.RunExperiment(t.Context(), run))
	end := e.ask(t, e.see, "GET", at+"/"+run, "", 200)
	require.Equal(t, []any{"finished", 2.0, 0.0}, []any{end["state"], end["done"], end["failed"]})
	require.Empty(t, e.scores(t))
	require.Contains(t, problem(), "not one complete JSON object")

	e.ask(t, e.dev, "PATCH", "/saga/v1/judges/"+id, `{"version":1,"instruction":"Is it good? Answer without an introduction."}`, 200)
	require.Nil(t, problem())
}

// Two copies that look at the same moment run an experiment once.
func TestExperiment_OneCopyRunsIt(t *testing.T) {
	e := evalsOn(t)
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[{"input":"a"},{"input":"b"}]}`, 201)
	id := e.make(t, "/saga/v1/experiments", `{"name":"x","dataset":"`+set+`","target":{"name":"fast"}}`)
	e.say(func(int64, string) string { time.Sleep(300 * time.Millisecond); return "fine" })
	for range 3 {
		require.NoError(t, e.h.Look(t.Context()))
	}
	require.Eventually(t, func() bool {
		x, err := e.h.Experiments.Get(t.Context(), id)
		return err == nil && x.State == store.Finished
	}, 20*time.Second, 50*time.Millisecond)
	require.EqualValues(t, 2, e.calls.Load())
}

// A trace store that takes no rows costs nothing: the row comes before the call, and no copy makes a call again that may be
// paid for. Only a person who continues the experiment does.
func TestExperiment_RowRefused_NoCallIsPaidTwice(t *testing.T) {
	e := evalsOn(t)
	e.h.RowWait = time.Millisecond
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	list := make([]string, 12)
	for i := range list {
		list[i] = fmt.Sprintf(`{"input":"item %d"}`, i)
	}
	e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[`+strings.Join(list, ",")+`]}`, 201)
	at := "/saga/v1/experiments"
	start := func(name string) string {
		return e.make(t, at, `{"name":"`+name+`","dataset":"`+set+`","target":{"name":"fast"}}`)
	}
	good := e.h.Write
	// refused runs an experiment twice and wants that it failed at the first.
	refused := func(id string) {
		t.Helper()
		for range 2 {
			require.NoError(t, e.h.RunExperiment(t.Context(), id))
			x := e.ask(t, e.see, "GET", at+"/"+id, "", 200)
			require.Equal(t, []any{"failed", "row_not_written"}, []any{x["state"], x["reason"]})
		}
		left, err := e.h.Experiments.ToRun(t.Context())
		require.NoError(t, err)
		require.Empty(t, left)
	}
	opened := func() *ch.Conn {
		c, err := ch.Open(ch.Config{Address: e.s.stack.Var("DEV_TRACE_STORE_NATIVE"), User: e.s.stack.Var("DEV_TRACE_STORE_USER"),
			Password: e.s.stack.Var("DEV_TRACE_STORE_PASSWORD")})
		require.NoError(t, err)
		return c
	}

	// The store takes nothing from the beginning.
	closed := opened()
	require.NoError(t, closed.Close())
	e.h.Write = func(context.Context) (chq.Spans, error) { return chq.Spans{Conn: closed, In: here}, nil }
	refused(start("first"))
	require.Zero(t, e.calls.Load())

	// It stops taking rows while the first calls are out.
	var asked sync.Map
	var once sync.Once
	own := opened()
	e.say(func(_ int64, last string) string {
		once.Do(func() { _ = own.Close() })
		_, again := asked.LoadOrStore(last, true)
		if again {
			t.Errorf("%s was asked twice", last)
		}
		return "fine"
	})
	e.h.Write = func(context.Context) (chq.Spans, error) { return chq.Spans{Conn: own, In: here}, nil }
	second := start("second")
	refused(second)
	paid := e.calls.Load()
	require.Positive(t, paid)
	require.LessOrEqual(t, paid, int64(e.h.Parallel()))

	// As if the copy had died there. The next one makes the calls that nobody began, and no other.
	ok, err := e.h.Experiments.Turn(t.Context(), second, store.Running, store.Failed)
	require.NoError(t, err)
	require.True(t, ok)
	e.h.Write = good
	require.NoError(t, e.h.RunExperiment(t.Context(), second))
	x := e.ask(t, e.see, "GET", at+"/"+second, "", 200)
	require.Equal(t, []any{"finished", "", 12.0}, []any{x["state"], x["reason"], x["done"]})
	lost := int64(x["failed"].(float64))
	require.GreaterOrEqual(t, lost, paid)
	require.Equal(t, paid+12-lost, e.calls.Load())

	asked.Clear()
	e.ask(t, e.dev, "POST", at+"/"+second+"/continue", "", 200)
	require.NoError(t, e.h.RunExperiment(t.Context(), second))
	x = e.ask(t, e.see, "GET", at+"/"+second, "", 200)
	require.Equal(t, []any{"finished", 12.0, 0.0}, []any{x["state"], x["done"], x["failed"]})
	require.Equal(t, paid+12, e.calls.Load(), "only the unfinished ones are called again")
}

// scored puts a trace with one score of an application in the store.
func scored(t *testing.T) (*reading, chq.Spans, time.Time) {
	t.Helper()
	r := queryService(t)
	r.write(t, r.span("tr", "a", time.Minute, nil))
	spans, at := chq.Spans{Conn: r.s.trace.Conn, In: here}, r.now.UTC().Truncate(time.Millisecond)
	require.NoError(t, spans.Scores(t.Context(), r.s.stack.Tenant, []chq.NewScore{{ID: "scr_a", Trace: "tr", Name: "quality", Number: 1, Source: "api",
		Author: "usr_1", App: "app_1", Comment: "words", At: at, CommentUntil: at.Add(90 * 24 * time.Hour), CommentMost: at.Add(90 * 24 * time.Hour)}}))
	return r, spans, at
}

func TestScore_App_KeptWhenCommentsEnd(t *testing.T) {
	r, spans, _ := scored(t)
	require.NoError(t, spans.EndComments(t.Context(), r.s.stack.Tenant, []string{"tr"}))
	require.Equal(t, []string{"app_1 1"}, r.s.one(t, "SELECT concat(app, ' ', toString(toUnixTimestamp(comment_until) = "+
		fmt.Sprint(r.now.Add(24*time.Hour).Unix())+")) FROM {saga}.score FINAL WHERE tenant = '"+r.s.stack.Tenant+"'"), "the comment ends with the content now")
	tree, err := r.reader.Trace(t.Context(), "tr", "", true)
	require.NoError(t, err)
	require.Len(t, tree.Scores, 1)
	require.Equal(t, "app_1", tree.Scores[0].App)
}

func TestRemoveScore_AlsoWithAClockBehind(t *testing.T) {
	r, spans, at := scored(t)
	remove := func(tenant, trace, id string) bool {
		t.Helper()
		gone, err := spans.RemoveScore(t.Context(), tenant, trace, id, at.Add(-time.Hour))
		require.NoError(t, err)
		return gone
	}
	require.False(t, remove("tnt_other", "tr", "scr_a"))
	require.False(t, remove(r.s.stack.Tenant, "other", "scr_a"))
	require.True(t, remove(r.s.stack.Tenant, "tr", "scr_a"))
	require.False(t, remove(r.s.stack.Tenant, "tr", "scr_a"))
	require.Equal(t, []string{"1 app_1 usr_1 "}, r.s.one(t, "SELECT concat(toString(removed), ' ', app, ' ', author, ' ', comment) FROM {saga}.score FINAL WHERE tenant = '"+r.s.stack.Tenant+"'"))
	tree, err := r.reader.Trace(t.Context(), "tr", "", true)
	require.NoError(t, err)
	require.Empty(t, tree.Scores)
}
