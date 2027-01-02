package ingest

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/apitest"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/content"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/stretchr/testify/require"
)

const reviewer = "reviewer-of-the-test"

func init() { authz.RegisterRole(reviewer, "saga.scores.write") }

// scoreStore is the trace store of the routes: whose each trace is, and the scores that were written.
type scoreStore struct {
	owners map[string]chq.Owned
	scores []chq.NewScore
	err    error
	// steps are the questions and writes in their order, without what was in them.
	steps []string
	// ended has the traces whose comments were held to the end of their content after a write.
	ended []string
}

func (s *scoreStore) step(format string, args ...any) {
	s.steps = append(s.steps, fmt.Sprintf(format, args...))
}

func (s *scoreStore) EndComments(_ context.Context, _ string, traces []string) error {
	s.step("end comments")
	s.ended = append(s.ended, traces...)
	return s.err
}

// stored are the scores that a reader can find.
func (s *scoreStore) stored() []chq.NewScore {
	return slices.DeleteFunc(slices.Clone(s.scores), func(v chq.NewScore) bool { return v.Trace == "" })
}

func (s *scoreStore) Owners(_ context.Context, _ string, traces []string) (map[string]chq.Owned, error) {
	s.step("owners %d", len(traces))
	return maps.Clone(s.owners), s.err
}

// of is a trace of this user, or of a key, that has its content for another day.
func of(user, key string) chq.Owned {
	return chq.Owned{Owner: chq.OwnerOf(user, key), ContentUntil: time.Now().Add(24 * time.Hour), RowUntil: time.Now().Add(48 * time.Hour)}
}

func (s *scoreStore) Scores(_ context.Context, _ string, l []chq.NewScore) error {
	s.step("scores %d", len(l))
	s.scores = append(s.scores, l...)
	return s.err
}

// RemoveScore finds a score by its trace and id, as the store does.
func (s *scoreStore) RemoveScore(_ context.Context, _, trace, id string, _ time.Time) (bool, error) {
	s.step("remove")
	n := len(s.scores)
	s.scores = slices.DeleteFunc(s.scores, func(v chq.NewScore) bool { return v.Trace == trace && v.ID == id })
	return len(s.scores) < n, s.err
}

// configs is the table of score configs. before runs ahead of every hold, as another request would.
type configs struct {
	list   []store.ScoreConfig
	before func()
}

func (c *configs) Find(_ context.Context, ids, names []string) ([]store.ScoreConfig, error) {
	var out []store.ScoreConfig
	for _, v := range c.list {
		if slices.Contains(ids, v.ID) || slices.Contains(names, v.Name) {
			out = append(out, v)
		}
	}
	return out, nil
}

func (c *configs) Hold(_ context.Context, v store.ScoreConfig) (bool, error) {
	if c.before != nil {
		c.before()
	}
	for i := range c.list {
		if c.list[i].ID == v.ID && c.list[i].Version == v.Version {
			c.list[i].Scored = true
			return true, nil
		}
	}
	return false, nil
}

type uploads struct {
	files
	key     string
	headers http.Header
	life    time.Duration
}

func (u *uploads) PresignPut(_ context.Context, key string, h http.Header, life time.Duration) (string, error) {
	u.key, u.headers, u.life = key, h, life
	return "https://store.test/signed", nil
}

type service struct {
	*testing.T
	issuer  *testkit.Issuer
	clock   *testkit.FakeClock
	queue   *testkit.FakeQueue
	h       *Handlers
	served  http.Handler
	store   *scoreStore
	configs *configs
	uploads *uploads
}

func serve(t *testing.T, level string) *service {
	t.Helper()
	clk := testkit.Clock(time.Now())
	cache := testkit.Cache(clk)
	s := &service{T: t, issuer: testkit.NewIssuer(t, cache, clk), clock: clk, queue: testkit.Queue("tnt_x", clk),
		store: &scoreStore{owners: map[string]chq.Owned{}}, configs: &configs{}, uploads: &uploads{files: files{sha: 7}}}
	masks, err := content.Compile([]content.Mask{{Detector: "email"}})
	require.NoError(t, err)
	s.h = &Handlers{Tenant: "tnt_x", Queue: s.queue, Clock: clk, Scores: s.store, Configs: s.configs, Uploads: s.uploads,
		Capture:     func() Capture { return Capture{Base: level, MaxKB: 16} },
		ContentDays: func() int { return 90 }, FactsDays: func() int { return 400 }, MaxMedia: func() int64 { return 1 << 20 },
		Masks: func(context.Context) (Masker, string, error) { return masks, "1", nil }, Room: counting(clk)}
	rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: "saga", Cache: cache, Clock: clk}, BaseURL: s.issuer.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil }, Verifier: s.issuer.Verifier()})
	s.h.Register(rt)
	s.served = rt.Public()
	return s
}

func (s *service) post(credential, path string, body any, header ...string) (int, string) {
	s.Helper()
	b, ok := body.(string)
	if !ok {
		v, err := json.Marshal(body)
		require.NoError(s, err)
		b = string(v)
	}
	return s.send(credential, path, strings.NewReader(b), header...)
}

func (s *service) send(credential, path string, body io.Reader, header ...string) (int, string) {
	s.Helper()
	r := httptest.NewRequestWithContext(s.Context(), "POST", path, body)
	if credential != "" {
		r.Header.Set("Authorization", "Bearer "+credential)
	}
	for i := 0; i+1 < len(header); i += 2 {
		r.Header.Set(header[i], header[i+1])
	}
	w := httptest.NewRecorder()
	s.served.ServeHTTP(w, r)
	apitest.Answer(s, "POST", path, w.Code, w.Body.Bytes())
	return w.Code, w.Body.String()
}

func (s *service) user(id string) string { return s.issuer.Token(s.T, map[string]any{"sub": id}) }

// published gives the records that were put into the queue.
func (s *service) published() []*domain.Span {
	s.Helper()
	var out []*domain.Span
	for _, m := range s.queue.Sent(Subject) {
		v, err := domain.Decode(m.Data)
		require.NoError(s, err)
		out = append(out, v)
	}
	return out
}

type obj = map[string]any

func (s *service) span(id string, more obj) obj {
	out := obj{"trace": "tr", "span": id, "kind": "tool", "name": "look up", "at": s.clock.Now().UTC().Format(time.RFC3339Nano),
		"ms": 5, "status": "ok", "input": "in " + mail, "output": "out", "media": []string{"odin-media://" + sha + "/image/png"}}
	for k, v := range more {
		out[k] = v
	}
	return out
}

func details(t *testing.T, body string) (code string, d obj) {
	t.Helper()
	var out struct {
		Error struct {
			Code    string
			Details obj
		}
	}
	require.NoError(t, json.Unmarshal([]byte(body), &out), body)
	return out.Error.Code, out.Error.Details
}

var userA, userB = ids.New("usr"), ids.New("usr")

const (
	spansPath  = "/saga/v1/spans"
	scoresPath = "/saga/v1/scores"
	mediaPath  = "/saga/v1/media"
)

func TestSpans_UserSetFromCaller(t *testing.T) {
	s := serve(t, "content")
	s.issuer.User(t, userB, nil)
	key := s.issuer.Key(t, "saga.ingest")
	acting := s.issuer.Key(t, "saga.ingest", "act_for_user")
	for i, c := range []struct {
		credential   string
		header       []string
		user, caller string
	}{
		{s.user(userA), nil, userA, "user"},
		{key, nil, "", "key"},
		{acting, []string{"odin-user", userB}, userB, "key"},
	} {
		status, body := s.post(c.credential, spansPath, obj{"spans": []obj{s.span(fmt.Sprint(i), nil)}}, c.header...)
		require.Equal(t, 202, status, body)
		require.JSONEq(t, `{"accepted":1}`, body)
		got := s.published()[i]
		require.Equal(t, c.user, got.User)
		require.Equal(t, c.caller, got.Caller)
		require.Equal(t, "api", got.Source)
		require.Equal(t, c.caller == "key", strings.HasPrefix(got.Key, "key_"))
	}
	// Nothing that says who or what served it is taken from a body.
	for _, field := range []string{"user", "User", "key", "groups", "client", "caller", "source", "tenant", "credits", "usage", "cut", "model"} {
		status, body := s.post(key, spansPath, obj{"spans": []obj{s.span("x", nil), s.span("y", obj{field: "usr_other"})}})
		code, d := details(t, body)
		require.Equal(t, 400, status)
		require.Equal(t, "span_invalid", code)
		require.Equal(t, 1.0, d["index"])
		require.Equal(t, "unknown", d["rule"])
		require.NotContains(t, body, "usr_other")
	}
	require.Len(t, s.published(), 3)
}

func TestRoutes_WhoMayCall(t *testing.T) {
	s := serve(t, "content")
	bodies := map[string]obj{spansPath: {"spans": []obj{s.span("a", nil)}},
		scoresPath: {"scores": []obj{{"trace": "tr", "name": "n", "value": 1}}},
		mediaPath:  {"sha256": sha, "type": "image/png", "bytes": 1}, otlpPath: {"resourceSpans": []obj{}}}
	for path, body := range bodies {
		for name, c := range map[string]struct {
			credential string
			status     int
		}{
			"nobody":        {"", 401},
			"another scope": {s.issuer.Key(t, "saga.content.read", "huginn.call"), 403},
			// Heimdall gives a user's own key and another application no scope of Saga yet.
			"a user's own key": {s.issuer.KeyWith(t, obj{"user": userA}, "huginn.call", "muninn.user"), 403},
			"another application": {s.issuer.AppToken(t, obj{"sub": userA, "role": "owner"}, "openid", "huginn.call",
				"muninn.user"), 403},
		} {
			status, _ := s.post(c.credential, path, body)
			require.Equal(t, c.status, status, "%s %s", path, name)
		}
	}
	require.Empty(t, s.published())
	require.Empty(t, s.store.scores)
	require.Empty(t, s.uploads.key)
}

func TestSpans_AtFacts_ContentDropped(t *testing.T) {
	for _, level := range []string{"facts", "", "unknown", "off"} {
		s := serve(t, level)
		status, body := s.post(s.user(userA), spansPath, obj{"spans": []obj{s.span("a", nil)}})
		require.Equal(t, 202, status, body)
		sent := s.queue.Sent("")
		require.Len(t, sent, 1)
		require.NotContains(t, string(sent[0].Data), mail)
		require.NotContains(t, string(sent[0].Data), "odin-media")
		got := s.published()[0]
		require.Empty(t, got.Input+got.Output)
		require.Empty(t, got.Media)
		require.Equal(t, "look up", got.Name)
	}
}

// counted tells how much of a body was read.
type counted struct {
	r io.Reader
	n int
}

func (c *counted) Read(p []byte) (int, error) { n, err := c.r.Read(p); c.n += n; return n, err }

type forever struct{ text string }

func (f forever) Read(p []byte) (int, error) {
	return copy(p, strings.Repeat(f.text, len(p)/len(f.text)+1)), nil
}

func TestSpans_Limits(t *testing.T) {
	s := serve(t, "content")
	who := s.user(userA)
	many := func(n int) []obj {
		var out []obj
		for i := range n {
			out = append(out, s.span(fmt.Sprint(i), nil))
		}
		return out
	}
	// The hundredth reference is taken, the next is not.
	over := append(many(99), s.span("last", obj{"media": slices.Repeat([]string{"odin-media://" + sha + "/image/png"}, 2)}))
	status, body := s.post(who, spansPath, obj{"spans": over})
	require.Equal(t, 400, status)
	_, d := details(t, body)
	require.Equal(t, obj{"index": 99.0, "field": "media", "rule": "count"}, d)
	require.Empty(t, s.published())
	status, body = s.post(who, spansPath, obj{"spans": many(100)})
	require.Equal(t, 202, status, body)
	require.Len(t, s.published(), 100)
	refused := func(body io.Reader, atMost int, limit string, value float64) {
		t.Helper()
		c := &counted{r: body}
		status, said := s.send(who, spansPath, c)
		require.Equal(t, 400, status, said)
		_, d := details(t, said)
		require.Equal(t, value, d[limit], said)
		require.LessOrEqual(t, c.n, atMost)
		require.Len(t, s.published(), 100)
	}
	// The hundred and first ends the reading, however much follows.
	hundred, err := json.Marshal(many(100))
	require.NoError(t, err)
	one, err := json.Marshal(s.span("more", nil))
	require.NoError(t, err)
	refused(io.MultiReader(strings.NewReader(`{"spans":`), bytes.NewReader(hundred[:len(hundred)-1]), strings.NewReader(","),
		forever{string(one) + ","}), len(hundred)*3, "max", 100)
	// So does a byte too many, in a text, in spaces and after the list.
	const most = 4<<20 + 64<<10
	refused(io.MultiReader(strings.NewReader(`{"spans":[{"input":"`), forever{"x"}), most, "max_bytes", 4<<20)
	refused(io.MultiReader(strings.NewReader(`{"spans":[`), forever{" "}), most, "max_bytes", 4<<20)
	refused(io.MultiReader(strings.NewReader(`{"spans":[`+string(one)+`]}`), forever{" "}), most, "max_bytes", 4<<20)

	// 4 MB exactly are taken, and a side is cut to what the queue takes, with its name in cut.
	long := s.span("long", nil)
	long["input"] = ""
	b, err := json.Marshal(obj{"spans": []obj{long}})
	require.NoError(t, err)
	long["input"] = strings.Repeat("<", (4<<20)-len(b))
	raw := strings.Replace(string(b), `"input":""`, `"input":"`+long["input"].(string)+`"`, 1)
	require.Len(t, raw, 4<<20)
	status, body = s.post(who, spansPath, raw)
	require.Equal(t, 202, status, body)
	last := s.queue.Sent("")[100]
	require.LessOrEqual(t, len(last.Data), 1<<20-16<<10)
	require.Equal(t, []string{"input"}, []string(s.published()[100].Cut))
	require.Len(t, s.published()[100].Input, 16<<10+content.Margin)

	for _, bad := range []string{``, `[]`, `{}`, `{"spans":[]}`, `{"spans":null}`, `{"spans":{}}`, `{"other":[]}`, `{"spans":[1]}`,
		`{"spans":[` + string(one) + `]`, `{"spans":[` + string(one) + `]}{}`, `{"spans":[` + string(one) + `],"more":1}`,
		`{"spans":[` + string(one) + `],"spans":[]}`, `{"spans":[` + strings.Replace(string(one), "look up", "\xff", 1) + `]}`} {
		status, _ := s.post(who, spansPath, bad)
		require.Equal(t, 400, status, bad)
	}
	require.Len(t, s.published(), 101)
}

func TestSpans_WholeOrNotAtAll(t *testing.T) {
	s := serve(t, "content")
	who := s.user(userA)
	for name, c := range map[string]struct {
		more        obj
		field, rule string
	}{
		"kind call": {obj{"kind": "call"}, "kind", "value"},
		"no trace":  {obj{"trace": ""}, "trace", "id"},
		"future":    {obj{"at": s.clock.Now().Add(6 * time.Minute).Format(time.RFC3339)}, "at", "future"},
		"old":       {obj{"at": s.clock.Now().AddDate(0, 0, -401).Format(time.RFC3339)}, "at", "old"},
		"tags":      {obj{"tags": obj{"A B": "x"}}, "tags", "form"},
		"type":      {obj{"input": obj{"a": mail}}, "input", "type"},
		"page":      {obj{"media": []string{"odin-media://" + sha + "/text/html"}}, "media", "form"},
		"address":   {obj{"media": []string{"https://example.test/" + mail}}, "media", "form"},
		"seventeen": {obj{"media": slices.Repeat([]string{"odin-media://" + sha + "/image/png"}, 17)}, "media", "count"},
		"twice":     {obj{"span": "a"}, "span", "twice"},
		"a call":    {obj{"span": "cal_01"}, "span", "reserved"},
		"own trace": {obj{"trace": "own_01"}, "trace", "reserved"},
	} {
		status, body := s.post(who, spansPath, obj{"spans": []obj{s.span("a", nil), s.span("b", c.more), s.span("c", nil)}})
		code, d := details(t, body)
		require.Equal(t, 400, status, name)
		require.Equal(t, "span_invalid", code, name)
		require.Equal(t, obj{"index": 1.0, "field": c.field, "rule": c.rule}, d, name)
		require.NotContains(t, body, mail, name)
	}
	require.Empty(t, s.published())

	s.queue.SetDown(true)
	status, body := s.post(who, spansPath, obj{"spans": []obj{s.span("a", nil)}})
	code, _ := details(t, body)
	require.Equal(t, 503, status)
	require.Equal(t, "queue_unavailable", code)
	// Without the settings nobody knows what may be kept or for how long.
	s.queue.SetDown(false)
	s.h.FactsDays = func() int { return 0 }
	status, _ = s.post(who, spansPath, obj{"spans": []obj{s.span("a", nil)}})
	require.Equal(t, 503, status)
	require.Empty(t, s.published())
}

// heads are files with their first bytes.
type heads map[string]string

func (h heads) Size(_ context.Context, sha string) (int64, bool, error) {
	v, ok := h[sha]
	return int64(len(v)), ok, nil
}
func (h heads) Head(_ context.Context, sha string) ([]byte, error) { return []byte(h[sha]), nil }

func TestSpans_FileThatIsNotThereOrNotItsType_NoteInCut(t *testing.T) {
	w, mem := writer(t, "content")
	id := func(c string) string { return strings.Repeat(c, 64) }
	w.Media = heads{id("a"): "\x89PNG\r\n\x1a\nrest", id("b"): "<html><script>", id("c"): ""}
	ref := func(c string) string { return "odin-media://" + id(c) + "/image/png" }
	d := delivery(t, "s", obj{"source": "api", "kind": "tool", "cut": []string{},
		"media": []string{ref("a"), ref("b"), ref("c"), ref("d")}})
	require.NoError(t, w.Write(t.Context(), []*queue.Delivery{d}))
	require.Len(t, mem.rows, 1)
	require.Equal(t, []string{ref("a")}, []string(mem.rows[0].Media))
	require.Equal(t, []string{"media:type", "media:missing"}, []string(mem.rows[0].Cut))
	require.Len(t, mem.files, 1)
}

func number(v float64) *float64 { return &v }

func TestScores_FitConfig(t *testing.T) {
	s := serve(t, "content")
	key := s.issuer.Key(t, "saga.ingest")
	list := []store.ScoreConfig{
		{ID: "scc_n", Name: "quality", Type: "number", Min: number(1), Max: number(5), Version: 1},
		{ID: "scc_c", Name: "tone", Type: "category", Categories: []string{"kind", "rude"}, Version: 1},
		{ID: "scc_b", Name: "right", Type: "boolean", Version: 1},
	}
	s.configs.list = slices.Clone(list)
	send := func(more obj) (int, string) {
		o := obj{"trace": "tr"}
		for k, v := range more {
			o[k] = v
		}
		return s.post(key, scoresPath, obj{"scores": []obj{{"trace": "ok", "name": "free", "value": 1}, o}})
	}
	for _, c := range []struct {
		more        obj
		field, rule string
	}{
		{obj{"config": "scc_n", "value": 0.5}, "value", "range"}, {obj{"config": "scc_n", "value": 5.1}, "value", "range"},
		{obj{"config": "scc_n", "value": "4"}, "value", "type"}, {obj{"config": "scc_n", "value": true}, "value", "type"},
		{obj{"config": "scc_c", "value": "angry"}, "value", "category"}, {obj{"config": "scc_c", "value": 1}, "value", "type"},
		{obj{"config": "scc_b", "value": 1}, "value", "type"}, {obj{"config": "scc_n"}, "value", "type"},
		{obj{"config": "scc_x", "value": 1}, "config", "unknown"},
		{obj{"config": "scc_n", "name": "quality", "value": 2}, "name", "config"},
		{obj{"value": 1}, "name", "length"}, {obj{"name": strings.Repeat("n", 61), "value": 1}, "name", "length"},
		{obj{"name": "by " + mail, "value": 1}, "name", "address"},
		{obj{"name": "free", "value": "text"}, "value", "type"}, {obj{"name": "free", "value": nil}, "value", "type"},
		// A free score cannot go round the config that has its name.
		{obj{"name": "quality", "value": 9}, "value", "range"},
		{obj{"trace": "a b", "name": "x", "value": 1}, "trace", "id"}, {obj{"span": "a b", "name": "x", "value": 1}, "span", "id"},
		{obj{"name": "x", "value": 1, "comment": strings.Repeat("c", 2001)}, "comment", "length"},
		{obj{"trace": "ok", "name": "free", "value": 2}, "name", "twice"},
		{obj{"name": "x", "value": 1, "author": "usr_x"}, "author", "unknown"},
	} {
		status, body := send(c.more)
		code, d := details(t, body)
		require.Equal(t, 400, status, c.more)
		require.Equal(t, "invalid_request", code)
		require.Equal(t, obj{"index": 1.0, "field": c.field, "rule": c.rule}, d, c.more)
	}
	require.Empty(t, s.store.scores)
	for _, more := range []obj{{"config": "scc_n", "value": 1}, {"config": "scc_n", "value": 5}, {"config": "scc_c", "value": "kind"},
		{"config": "scc_b", "value": true}, {"name": "quality", "value": 3}} {
		status, body := send(more)
		require.Equal(t, 201, status, body)
	}
	var got []string
	for i, v := range s.store.scores {
		if i%2 == 1 {
			got = append(got, fmt.Sprint(v.Config, " ", v.Name, " ", v.Number, " ", v.Text))
		}
	}
	require.Equal(t, []string{"scc_n quality 1 ", "scc_n quality 5 ", "scc_c tone 0 kind", "scc_b right 1 ", "scc_n quality 3 "}, got)
	require.True(t, s.configs.list[0].Scored)

	status, _ := s.post(key, scoresPath, obj{"scores": []obj{}})
	require.Equal(t, 400, status)
	for _, source := range []string{"check", "judge"} {
		status, _ = s.post(key, scoresPath, obj{"scores": []obj{{"trace": "t", "name": "n", "value": 1, "source": source}}})
		require.Equal(t, 400, status, "no caller says where a score comes from")
	}
	status, _ = s.post(key, scoresPath, obj{"scores": slices.Repeat([]obj{{"trace": "t", "name": "n", "value": 1}}, 51)})
	require.Equal(t, 400, status)
}

func TestScores_FitConfig_ThatChangesMeanwhile(t *testing.T) {
	s := serve(t, "content")
	key := s.issuer.Key(t, "saga.ingest")
	body := obj{"scores": []obj{{"trace": "tr", "config": "scc_n", "value": 4}}}
	first := []store.ScoreConfig{{ID: "scc_n", Name: "quality", Type: "number", Min: number(1), Max: number(5), Version: 1}}
	change := func(f func(*store.ScoreConfig)) {
		s.configs.list = slices.Clone(first)
		s.configs.before = func() { s.configs.before = nil; f(&s.configs.list[0]) }
	}
	change(func(c *store.ScoreConfig) { c.Version, c.Max = 2, number(3) })
	status, _ := s.post(key, scoresPath, body)
	require.Equal(t, 400, status)
	change(func(c *store.ScoreConfig) { c.Version, c.Type = 2, "boolean" })
	status, _ = s.post(key, scoresPath, body)
	require.Equal(t, 400, status)
	require.Empty(t, s.store.scores)
	change(func(c *store.ScoreConfig) { c.Version, c.Max = 2, number(9) })
	status, _ = s.post(key, scoresPath, body)
	require.Equal(t, 201, status)
	// One that changes every time is not waited for.
	s.configs.before = func() { s.configs.list[0].Version++ }
	status, answer := s.post(key, scoresPath, body)
	code, _ := details(t, answer)
	require.Equal(t, 409, status)
	require.Equal(t, "version_conflict", code)
	require.Len(t, s.store.scores, 1)
}

func TestScores_UserOnlyOwnTrace(t *testing.T) {
	s := serve(t, "content")
	over := of(userA, "")
	over.RowUntil = s.clock.Now().Add(-time.Minute)
	s.store.owners = map[string]chq.Owned{"mine": of(userA, ""), "theirs": of(userB, ""), "a-server": of("", "key_s"), "over": over}
	give := func(credential, trace string, header ...string) (int, string) {
		return s.post(credential, scoresPath, obj{"scores": []obj{{"trace": trace, "name": "liked", "value": 1}}}, header...)
	}
	for _, trace := range []string{"not-there", "theirs", "a-server", "over"} {
		status, body := give(s.user(userA), trace)
		require.Equal(t, 202, status, "%s %s", trace, body)
	}
	require.Empty(t, s.store.stored())
	status, _ := give(s.user(userA), "mine")
	require.Equal(t, 202, status)
	s.issuer.User(t, userA, nil)
	acting := s.issuer.Key(t, "saga.ingest", "act_for_user")
	status, _ = give(acting, "theirs", "odin-user", userA)
	require.Equal(t, 202, status)
	require.Len(t, s.store.stored(), 1)
	status, _ = give(acting, "mine", "odin-user", userA)
	require.Equal(t, 202, status)
	status, _ = give(s.issuer.Key(t, "saga.ingest"), "theirs")
	require.Equal(t, 201, status)
	status, _ = give(s.issuer.Token(t, obj{"sub": userA, "role": reviewer}), "theirs")
	require.Equal(t, 201, status)
	stored := s.store.stored()
	var sources []string
	for _, v := range stored {
		sources = append(sources, v.Source)
		require.NotEmpty(t, v.Author)
	}
	require.Equal(t, []string{"user", "user", "api", "review"}, sources)
	require.Equal(t, stored[0].ID, stored[1].ID, "the same user, trace and name are one score")

	// A list with one that is not theirs keeps the others.
	before := len(stored)
	status, _ = s.post(s.user(userA), scoresPath, obj{"scores": []obj{{"trace": "theirs", "name": "a", "value": 1}, {"trace": "mine", "name": "b", "value": 1}}})
	require.Equal(t, 202, status)
	require.Len(t, s.store.stored(), before+1)

	s.store.err = errors.New("away")
	for _, trace := range []string{"mine", "theirs", "not-there"} {
		status, body := give(s.user(userA), trace)
		require.Equal(t, 503, status)
		require.NotContains(t, body, "away")
	}
}

// A user who named a trace on a call learns nothing by scoring it: the answer, and the work behind it, are the same
// whosever the trace is, whether it is there, and when its content ended.
func TestScores_AnswerDoesNotTellWhoseTheTraceIs(t *testing.T) {
	s := serve(t, "content")
	s.configs.list = []store.ScoreConfig{{ID: "scc_n", Name: "quality", Type: "number", Version: 1}}
	masks := s.h.Masks
	s.h.Masks = func(ctx context.Context) (Masker, string, error) { s.store.step("masks"); return masks(ctx) }
	ended, theirs := of(userA, ""), of(userB, "")
	ended.ContentUntil, theirs.ContentUntil = s.clock.Now().Add(-time.Minute), s.clock.Now().Add(-time.Minute)
	s.store.owners = map[string]chq.Owned{"mine": of(userA, ""), "mine-ended": ended, "theirs": of(userB, ""), "theirs-ended": theirs, "a-server": of("", "key_s")}
	give := func(trace string) (string, []string) {
		s.store.steps = nil
		status, body := s.post(s.user(userA), scoresPath, obj{"scores": []obj{{"trace": trace, "config": "scc_n", "value": 1, "comment": "good"}}})
		return fmt.Sprint(status, " ", regexp.MustCompile(`scr_[0-9a-z]{26}`).ReplaceAllString(body, "scr")), s.store.steps
	}
	answer, steps := give("not-yet")
	require.Equal(t, `202 {"ids":["scr"]}`, strings.TrimSpace(answer))
	require.Contains(t, steps, "scores 1", "a write that keeps nothing takes the time of one that does")
	require.Contains(t, steps, "end comments", "the trace of a user can change between the question and the write too")
	for _, trace := range []string{"mine", "mine-ended", "theirs", "theirs-ended", "a-server", "not-there"} {
		said, did := give(trace)
		require.Equal(t, answer, said, trace)
		require.Equal(t, steps, did, trace)
	}
	// Of what is dropped nothing is written: no trace, no author, no value, no comment.
	for _, v := range s.store.scores {
		if v.Trace == "" {
			require.Equal(t, chq.NewScore{At: v.At, CommentUntil: v.CommentUntil, CommentMost: v.CommentMost, Removed: true}, v)
		} else {
			require.False(t, v.Removed)
		}
	}
	require.EqualValues(t, 5, s.h.Dropped.Load())
	// One for a trace that comes later is dropped too, and is taken when it is sent again.
	require.Len(t, s.store.stored(), 2)
	s.store.owners["not-yet"] = of(userA, "")
	said, _ := give("not-yet")
	require.Equal(t, answer, said)
	require.Len(t, s.store.stored(), 3)
}

func TestScores_RepeatIsOneScore_CommentIsContent(t *testing.T) {
	ids := map[string]bool{}
	for level, want := range map[string]string{"content": "write to [email]", "facts": "", "": ""} {
		s := serve(t, level)
		s.store.owners = map[string]chq.Owned{"tr": of(userA, "")}
		body := obj{"scores": []obj{{"trace": "tr", "span": "a", "name": "liked", "value": 1, "comment": "write to " + mail}}}
		for range 2 {
			status, _ := s.post(s.user(userA), scoresPath, body)
			require.Equal(t, 202, status)
			require.Equal(t, want, s.store.scores[len(s.store.scores)-1].Comment)
		}
		ids[s.store.scores[0].ID], ids[s.store.scores[1].ID] = true, true
	}
	require.Len(t, ids, 1)
	for id := range ids {
		require.Regexp(t, `^scr_[0-7][0-9a-hjkmnp-tv-z]{25}$`, id)
	}
	// A comment that cannot be masked is not written, and neither is its score.
	s := serve(t, "content")
	s.h.Masks = func(context.Context) (Masker, string, error) { return nil, "", errors.New("away") }
	status, _ := s.post(s.issuer.Key(t, "saga.ingest"), scoresPath,
		obj{"scores": []obj{{"trace": "tr", "name": "n", "value": 1, "comment": mail}}})
	require.Equal(t, 503, status)
	require.Empty(t, s.store.scores)
}

func TestMediaUpload_SignedForItsBytes(t *testing.T) {
	s := serve(t, "content")
	other := strings.Repeat("ab", 32)
	ask := func(credential, sha string) (out struct {
		Reference string
		Upload    *struct {
			URL, Method string
			Headers     map[string]string
			ExpiresAt   time.Time `json:"expires_at"`
		}
	}) {
		status, body := s.post(credential, mediaPath, obj{"sha256": sha, "type": "image/png", "bytes": 9})
		require.Equal(t, 200, status, body)
		require.NoError(t, json.Unmarshal([]byte(body), &out))
		require.Equal(t, "odin-media://"+sha+"/image/png", out.Reference)
		return out
	}
	raw, _ := hex.DecodeString(other)
	sum := base64.StdEncoding.EncodeToString(raw)
	got := ask(s.user(userA), other)
	require.Equal(t, "PUT", got.Upload.Method)
	require.Equal(t, map[string]string{"content-type": "image/png", "x-amz-checksum-sha256": sum}, got.Upload.Headers)
	require.WithinDuration(t, s.clock.Now().Add(10*time.Minute), got.Upload.ExpiresAt, time.Second)
	require.Equal(t, "media/"+other, s.uploads.key)
	require.Equal(t, 10*time.Minute, s.uploads.life)
	require.Equal(t, http.Header{"Content-Type": {"image/png"}, "Content-Length": {"9"}, "X-Amz-Checksum-Sha256": {sum}}, s.uploads.headers)
	// A key of the installation is told that the file is there. A user is not: it can be another's.
	require.Nil(t, ask(s.issuer.Key(t, "saga.ingest"), sha).Upload)
	require.NotNil(t, ask(s.user(userA), sha).Upload)
}

func TestMedia_TypeRefused(t *testing.T) {
	s := serve(t, "content")
	for _, typ := range []string{"text/html", "image/svg+xml", "application/javascript", "", "IMAGE/PNG", "image/png; charset=x"} {
		status, body := s.post(s.user(userA), mediaPath, obj{"sha256": sha, "type": typ, "bytes": 1})
		code, _ := details(t, body)
		require.Equal(t, 415, status, typ)
		require.Equal(t, "media_type_refused", code)
	}
	for _, bad := range []obj{{"sha256": "abc", "type": "image/png", "bytes": 1}, {"sha256": strings.ToUpper(sha), "type": "image/png", "bytes": 1},
		{"sha256": "../" + sha[3:], "type": "image/png", "bytes": 1}, {"sha256": sha, "type": "image/png", "bytes": 0},
		{"sha256": sha, "type": "image/png", "bytes": -1}, {"sha256": sha, "type": "image/png", "bytes": 1, "key": "x"}} {
		status, _ := s.post(s.user(userA), mediaPath, bad)
		require.Equal(t, 400, status, bad)
	}
	require.Empty(t, s.uploads.key)
	// At facts no file is kept, so none is taken.
	facts := serve(t, "facts")
	status, body := facts.post(facts.user(userA), mediaPath, obj{"sha256": sha, "type": "image/png", "bytes": 1})
	code, _ := details(t, body)
	require.Equal(t, 409, status)
	require.Equal(t, "content_not_kept", code)
	require.Empty(t, facts.uploads.key)
}

func TestMedia_TooLarge(t *testing.T) {
	s := serve(t, "content")
	status, _ := s.post(s.user(userA), mediaPath, obj{"sha256": sha, "type": "image/png", "bytes": 1 << 20})
	require.Equal(t, 200, status)
	s.uploads.key = ""
	status, body := s.post(s.user(userA), mediaPath, obj{"sha256": sha, "type": "image/png", "bytes": 1<<20 + 1})
	code, _ := details(t, body)
	require.Equal(t, 413, status)
	require.Equal(t, "media_too_large", code)
	require.Empty(t, s.uploads.key)
}

// A comment ends with the content of its trace.
func TestScores_CommentEndsWithTheContentOfItsTrace(t *testing.T) {
	s := serve(t, "content")
	over := of("", "")
	over.ContentUntil = s.clock.Now().Add(-time.Second)
	s.store.owners = map[string]chq.Owned{"tr": of("", ""), "over": over}
	var list []obj
	for _, trace := range []string{"tr", "over", "not-yet"} {
		list = append(list, obj{"trace": trace, "name": "n", "value": 1, "comment": "good"})
	}
	key := s.issuer.Key(t, "saga.ingest")
	status, body := s.post(key, scoresPath, obj{"scores": list})
	require.Equal(t, 201, status, body)
	got := s.store.scores
	require.Equal(t, "good", got[0].Comment)
	require.Equal(t, s.store.owners["tr"].ContentUntil, got[0].CommentUntil)
	// It is not shown, and is there again when newer content comes.
	require.Equal(t, "good", got[1].Comment)
	require.Equal(t, over.ContentUntil, got[1].CommentUntil)
	require.Equal(t, "good", got[2].Comment)
	require.WithinDuration(t, s.clock.Now().AddDate(0, 0, 90), got[2].CommentUntil, time.Second)
	s.h.ContentDays = func() int { return 0 }
	status, _ = s.post(key, scoresPath, obj{"scores": list})
	require.Equal(t, 503, status)
	require.Len(t, s.store.scores, 3)
}

// The content of a trace can end before a comment of today would: when its spans are dated earlier, or the setting
// was lowered. The earlier end holds.
func TestScores_CommentEndsAtTheEarlierEnd(t *testing.T) {
	s := serve(t, "content")
	long, over := of("", ""), of("", "")
	long.ContentUntil = s.clock.Now().AddDate(0, 0, 200)
	over.ContentUntil, over.RowUntil = s.clock.Now().Add(-time.Hour), s.clock.Now().Add(-time.Minute)
	s.store.owners = map[string]chq.Owned{"soon": of("", ""), "long": long, "over": over}
	give := func(trace, comment string) chq.NewScore {
		status, body := s.post(s.issuer.Key(t, "saga.ingest"), scoresPath, obj{"scores": []obj{{"trace": trace, "name": "n", "value": 1, "comment": comment}}})
		require.Equal(t, 201, status, body)
		return s.store.scores[len(s.store.scores)-1]
	}
	require.Equal(t, s.store.owners["soon"].ContentUntil, give("soon", "good").CommentUntil)
	require.WithinDuration(t, s.clock.Now().AddDate(0, 0, 90), give("long", "good").CommentUntil, time.Second)
	require.Equal(t, over.ContentUntil, give("over", "good").CommentUntil, "its rows are over, and the store has not removed them yet")
	// The trace may have been written since it was asked for. The writer looks too, after each batch.
	give("not-yet", "good")
	give("not-yet", "")
	require.Equal(t, []string{"soon", "long", "over", "not-yet"}, s.store.ended)
	w, _ := writer(t, "content")
	kept := newShelf()
	w.Store = kept
	write(t, w, by(t, "alice", "api", "tr", "a", nil), by(t, "alice", "api", "tr", "b", nil))
	require.Equal(t, []string{"tr"}, kept.ended)
}
