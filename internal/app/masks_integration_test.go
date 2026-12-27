//go:build integration

package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/apitest"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/ingest"
	"github.com/iRavenIO/saga/internal/query"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/stretchr/testify/require"
)

type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// api is the routes of the query service on the development stores, with tokens of an issuer of the test.
type api struct {
	issuer *testkit.Issuer
	h      http.Handler
	masks  *store.Masks
}

func routes(t *testing.T, s *setup) *api {
	t.Helper()
	i := testkit.NewIssuer(t, s.store, clock.System{})
	rt := authz.NewRouter(authz.Deps{
		Limits:       httpx.Limits{Product: "saga", Cache: s.store, Clock: clock.System{}},
		BaseURL:      i.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil },
		Verifier:     i.Verifier(),
	})
	masks := &store.Masks{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}
	(&query.Handlers{Masks: masks, Views: &store.Views{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}}).Register(rt)
	return &api{i, rt.Public(), masks}
}

func (a *api) do(t *testing.T, credential, method, path, body string, header ...string) (int, string) {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
	if credential != "" {
		r.Header.Set("Authorization", "Bearer "+credential)
	}
	for i := 0; i+1 < len(header); i += 2 {
		r.Header.Set(header[i], header[i+1])
	}
	w := httptest.NewRecorder()
	a.h.ServeHTTP(w, r)
	apitest.Answer(t, method, path, w.Code, w.Body.Bytes())
	return w.Code, w.Body.String()
}

func (a *api) token(t *testing.T, role string) string {
	return a.issuer.Token(t, map[string]any{"role": role})
}

func made(t *testing.T, body string) (out struct {
	ID       string
	Position int
	Version  int64
}) {
	t.Helper()
	require.NoError(t, json.Unmarshal([]byte(body), &out))
	return out
}

func (a *api) order(t *testing.T) string {
	t.Helper()
	list, err := a.masks.List(t.Context())
	require.NoError(t, err)
	var out []string
	for i, m := range list {
		require.Equal(t, i+1, m.Position)
		out = append(out, m.Detector)
	}
	return strings.Join(out, " ")
}

func TestMasks_Routes(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	a := routes(t, s)
	admin, reader := a.token(t, "admin"), a.token(t, "reader")

	// Permissions are decided on the server.
	for _, c := range [][3]string{{"POST", "/saga/v1/masks", `{"detector":"email"}`},
		{"PATCH", "/saga/v1/masks/msk_x", `{"version":1}`}, {"DELETE", "/saga/v1/masks/msk_x", ""},
		{"POST", "/saga/v1/masks/try", `{"text":"x"}`}} {
		for _, who := range []string{reader, a.token(t, "developer"), a.issuer.Key(t, "saga.ingest", "saga.content.read")} {
			status, _ := a.do(t, who, c[0], c[1], c[2])
			require.Equal(t, http.StatusForbidden, status, "%s %s", c[0], c[1])
		}
		status, _ := a.do(t, "", c[0], c[1], c[2])
		require.Equal(t, http.StatusUnauthorized, status, "%s %s", c[0], c[1])
	}
	status, _ := a.do(t, "", "GET", "/saga/v1/masks", "")
	require.Equal(t, http.StatusUnauthorized, status)
	require.Empty(t, a.order(t))

	status, body := a.do(t, admin, "POST", "/saga/v1/masks", `{"detector":"email"}`)
	require.Equal(t, http.StatusCreated, status, body)
	first := made(t, body)
	status, body = a.do(t, admin, "POST", "/saga/v1/masks", `{"detector":"words","config":{"words":["zanzibar"]},"position":1}`)
	require.Equal(t, http.StatusCreated, status, body)
	second := made(t, body)
	a.do(t, admin, "POST", "/saga/v1/masks", `{"detector":"card","enabled":false}`)
	require.Equal(t, "words email card", a.order(t))

	for _, c := range [][2]string{{`{"detector":"nose"}`, "detector"}, {`{"detector":"regex","config":{"patterns":["hush("]}}`, "config"},
		{`{"detector":"email","config":{"hush":1}}`, "config"}, {`{"detector":"email","position":9}`, "position"}} {
		status, body = a.do(t, admin, "POST", "/saga/v1/masks", c[0])
		require.Equal(t, http.StatusBadRequest, status, body)
		require.Contains(t, body, `"field":"`+c[1]+`"`)
		require.NotContains(t, body, "hush")
	}
	status, body = a.do(t, admin, "POST", "/saga/v1/masks", `{"detector":"email","hush-hush":1}`)
	require.Equal(t, http.StatusBadRequest, status)
	require.NotContains(t, body, "hush")

	status, body = a.do(t, admin, "PATCH", "/saga/v1/masks/"+first.ID, `{"version":1,"position":1}`)
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, int64(2), made(t, body).Version)
	require.Equal(t, "email words card", a.order(t))
	status, body = a.do(t, admin, "PATCH", "/saga/v1/masks/"+first.ID, `{"version":1,"enabled":false}`)
	require.Equal(t, http.StatusConflict, status)
	require.Contains(t, body, "version_conflict")
	status, _ = a.do(t, reader, "GET", "/saga/v1/masks", "")
	require.Equal(t, http.StatusOK, status)
	status, _ = a.do(t, reader, "GET", "/saga/v1/masks/"+first.ID, "")
	require.Equal(t, http.StatusOK, status)

	// A changed mask holds from the next read on.
	try := func() string {
		status, body := a.do(t, admin, "POST", "/saga/v1/masks/try", `{"text":"Zanzibar grace@example.test"}`)
		require.Equal(t, http.StatusOK, status, body)
		return body
	}
	require.JSONEq(t, `{"text":"[words] [email]"}`, try())
	a.do(t, admin, "PATCH", "/saga/v1/masks/"+second.ID, `{"version":1,"config":{"words":["nothing"]}}`)
	require.JSONEq(t, `{"text":"Zanzibar [email]"}`, try())

	status, _ = a.do(t, admin, "DELETE", "/saga/v1/masks/"+second.ID, "")
	require.Equal(t, http.StatusNoContent, status)
	status, _ = a.do(t, admin, "DELETE", "/saga/v1/masks/"+second.ID, "")
	require.Equal(t, http.StatusNotFound, status)
	require.Equal(t, "email card", a.order(t))

	for n := 2; n < store.MostMasks; n++ {
		_, err := a.masks.Create(t.Context(), store.Mask{Detector: "email", Config: "{}"})
		require.NoError(t, err)
	}
	status, _ = a.do(t, admin, "POST", "/saga/v1/masks", `{"detector":"email"}`)
	require.Equal(t, http.StatusBadRequest, status)
}

// dump is every value of every key of Saga in the cache.
func dump(t *testing.T, store cache.Client) string {
	t.Helper()
	v, err := store.Run(context.Background(), cache.NewScript(`local out = {}
		for _, k in ipairs(redis.call('KEYS', 'saga:*')) do
			out[#out+1] = k
			if redis.call('TYPE', k).ok == 'string' then out[#out+1] = redis.call('GET', k) end
		end
		return table.concat(out, '\n')`), nil)
	require.NoError(t, err)
	return v.(string)
}

// small is every column of every table of Saga in rqlite.
func small(t *testing.T, db *rq.DB) string {
	t.Helper()
	var all strings.Builder
	for _, table := range read(t, db, `SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'saga\_%' ESCAPE '\'`) {
		rows, err := db.Query(t.Context(), rq.Strong, rq.Stmt{SQL: "SELECT * FROM " + table})
		require.NoError(t, err)
		for rows.Next() {
			values := make([]any, len(rows.Columns()))
			for i := range values {
				values[i] = new(any)
			}
			require.NoError(t, rows.Scan(values...))
			b, err := json.Marshal(values)
			require.NoError(t, err)
			all.Write(b)
		}
	}
	return all.String()
}

func TestMasksTry_NotStored(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	logs := &safeBuffer{}
	logx.Setup(logs, "query", true)
	a := routes(t, s)
	admin := a.token(t, "admin")
	status, _ := a.do(t, admin, "POST", "/saga/v1/masks", `{"detector":"regex","config":{"patterns":["PRIVATE-PATTERN-[0-9]+"]}}`)
	require.Equal(t, http.StatusCreated, status)

	const text = "the-tried-text"
	status, body := a.do(t, admin, "POST", "/saga/v1/masks/try", `{"text":"`+text+`"}`, "Idempotency-Key", "try-"+s.stack.Tenant)
	require.Equal(t, http.StatusOK, status, body)
	require.Contains(t, body, text)
	for _, bad := range []string{`{"text":1,"x":"` + text + `"}`, `{"` + text + `":1}`, `{"text":"` + text} {
		status, body = a.do(t, admin, "POST", "/saga/v1/masks/try", bad, "Idempotency-Key", "bad-"+s.stack.Tenant)
		require.Equal(t, http.StatusBadRequest, status)
		require.NotContains(t, body, text)
	}
	require.NotContains(t, dump(t, s.store), text, "the idempotency store or another key holds it")
	require.NotContains(t, small(t, s.db), text)
	require.NotContains(t, logs.String(), text)
	require.NotContains(t, logs.String(), "PRIVATE-PATTERN")
	require.NotEmpty(t, logs.String())
}

func TestMaskedValue_InNoTableNoLog(t *testing.T) {
	p := ingesting(t)
	logs := &safeBuffer{}
	logx.Setup(logs, "ingest", true)
	a := routes(t, p.setup)
	admin := a.token(t, "admin")
	for _, detector := range []string{"card", "email"} {
		status, body := a.do(t, admin, "POST", "/saga/v1/masks", `{"detector":"`+detector+`"}`)
		require.Equal(t, http.StatusCreated, status, body)
	}
	const card, mail = "4111 1111 1111 1111", "grace.hopper@example.test"

	blob := p.stack.Blob("saga")
	file := []byte("made up picture " + p.stack.Tenant)
	sum := sha256.Sum256(file)
	sha := hex.EncodeToString(sum[:])
	require.NoError(t, blob.Put(t.Context(), "media/"+sha, bytes.NewReader(file), int64(len(file))))
	t.Cleanup(func() { require.NoError(t, blob.Delete(context.Background(), "media/"+sha)) })

	live := p.listen(t)
	w := p.writer(chq.Spans{Conn: p.trace.Conn, In: here})
	w.Capture = func() ingest.Capture { return ingest.Capture{Base: "content"} }
	w.Masks = func(ctx context.Context) (ingest.Masker, string, error) { return a.masks.Compiled(ctx) }
	w.Media = stored(func(ctx context.Context, sha string) (int64, bool, error) { return sizeOf(ctx, blob, sha) })
	p.start(t, w, nil, 0)
	p.publish(t, record("masked", "s1", m{"input": "card " + card + " of " + mail, "output": "sent to " + mail,
		"media": []string{"odin-media://" + sha + "/image/png"}, "cut": []string{card}}))
	// A record of Huginn with a reference to a file that is not there is kept without it. A bad record is dropped.
	p.publish(t, record("masked", "s2", m{"source": "huginn", "input": mail, "media": []string{"odin-media://" + strings.Repeat("0", 64) + "/image/png"}}))
	p.publish(t, record("masked", "s3", m{"input": mail, "ms": mail}))
	p.drained(t)

	require.Equal(t, []string{"card [card] of [email]|sent to [email]|content"},
		p.one(t, "SELECT concat(input, '|', output, '|', level) FROM {saga}.span FINAL WHERE span = 's1'"))
	require.Equal(t, []string{"[email]||[]|1"},
		p.one(t, "SELECT concat(input, '|', output, '|', toString(media), '|', toString(has(cut, 'media:missing'))) FROM {saga}.span FINAL WHERE span = 's2'"))
	require.Equal(t, []string{sha + " image/png"}, p.one(t, "SELECT concat(sha, ' ', type) FROM {saga}.media FINAL"))
	var seen strings.Builder
	for _, table := range []string{"{saga}.span", "{saga}.trace", "{saga}.media", "{saga}.score"} {
		for _, row := range p.rows(t, "SELECT '', toJSONString(tuple(*)) FROM "+table) {
			seen.WriteString(row[1])
		}
	}
	require.Contains(t, seen.String(), "[email]")
	for _, message := range live(t, 1) {
		seen.Write(message)
	}
	seen.WriteString(small(t, p.db))
	seen.WriteString(dump(t, p.store))
	seen.WriteString(logs.String())
	for _, value := range []string{card, "4111", mail, "grace.hopper"} {
		require.NotContains(t, seen.String(), value)
	}
	require.Contains(t, logs.String(), "ingest.record_refused")
}

type stored func(context.Context, string) (int64, bool, error)

func (stored) Head(context.Context, string) ([]byte, error) { return []byte("\x89PNG\r\n\x1a\n"), nil }

func (f stored) Size(ctx context.Context, sha string) (int64, bool, error) { return f(ctx, sha) }

// listen collects the live facts. The returned function waits for n of them.
func (p *pipeline) listen(t *testing.T) func(*testing.T, int) [][]byte {
	t.Helper()
	got := make(chan []byte, 100)
	stop, err := p.q.SubscribePlain(p.live, func(msg queue.Message) { got <- bytes.Clone(msg.Data) })
	require.NoError(t, err)
	t.Cleanup(stop)
	return func(t *testing.T, n int) (out [][]byte) {
		for len(out) < n {
			out = append(out, <-got)
		}
		return out
	}
}
