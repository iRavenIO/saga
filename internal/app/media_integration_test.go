//go:build integration

package app

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/apitest"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/query"
	"github.com/stretchr/testify/require"
)

// media is the media routes on the development stores, with a file of made-up bytes.
type media struct {
	*api
	s        *setup
	h        *query.Handlers
	metrics  *httpx.Metrics
	served   http.Handler
	objects  *blob.Store
	dev, see string
	data     []byte
	sha      string
}

func developmentObjects(t *testing.T, s *setup, endpoint, secret string) *blob.Store {
	t.Helper()
	o, err := blob.Open(blob.Config{Endpoint: endpoint, Region: s.stack.Var("DEV_OBJECT_STORE_REGION"),
		Bucket: s.stack.Var("DEV_OBJECT_STORE_BUCKET"), AccessKey: s.stack.Var("DEV_OBJECT_STORE_ACCESS_KEY"),
		SecretKey: secret, Tenant: s.stack.Tenant, Product: "saga"})
	require.NoError(t, err)
	return o
}

func serving(t *testing.T) *media {
	t.Helper()
	s := prepare(t)
	s.migrate(t)
	i := testkit.NewIssuer(t, s.store, clock.System{})
	rt := authz.NewRouter(authz.Deps{
		Limits:       httpx.Limits{Product: "saga", Cache: s.store, Clock: clock.System{}},
		BaseURL:      i.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil },
		Verifier:     i.Verifier(),
	})
	objects := developmentObjects(t, s, s.stack.Var("DEV_OBJECT_STORE_ENDPOINT"), s.stack.Var("DEV_OBJECT_STORE_SECRET_KEY"))
	h := &query.Handlers{
		Traces: &chq.Reader{In: here, Conn: func(context.Context) (chq.Querier, error) { return s.trace, nil }, Tenant: s.stack.Tenant,
			Limits: chq.ReadLimits, Clock: clock.System{}},
		Clock: clock.System{}, Tickets: s.store,
		Objects: func(context.Context) (query.Objects, error) { return objects, nil },
	}
	h.Register(rt)
	metrics := &httpx.Metrics{}
	a := &api{issuer: i, h: metrics.Count(rt.Public())}
	m := &media{api: a, s: s, h: h, metrics: metrics, served: a.h, objects: objects,
		dev: a.token(t, "developer"), see: a.token(t, "reader")}
	m.sha, m.data = m.file(t, 1000, "image/png", time.Hour)
	return m
}

// file stores made-up bytes and their row, which ends after life.
func (m *media) file(t *testing.T, size int, typ string, life time.Duration) (string, []byte) {
	t.Helper()
	data := make([]byte, size)
	_, _ = rand.Read(data)
	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])
	require.NoError(t, m.objects.Put(t.Context(), "media/"+sha, bytes.NewReader(data), int64(size)))
	t.Cleanup(func() { require.NoError(t, m.objects.Delete(context.Background(), "media/"+sha)) })
	m.row(t, sha, typ, size, life)
	return sha, data
}

func (m *media) row(t *testing.T, sha, typ string, size int, life time.Duration) {
	t.Helper()
	require.NoError(t, chq.Spans{Conn: m.s.trace.Conn, In: here}.Files(t.Context(),
		[]chq.File{{SHA: sha, Type: typ, Bytes: uint64(size), Until: time.Now().Add(life)}}))
}

func (m *media) ask(t *testing.T, credential, method, path string, header ...string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), method, path, nil)
	if credential != "" {
		r.Header.Set("Authorization", "Bearer "+credential)
	}
	for i := 0; i+1 < len(header); i += 2 {
		r.Header.Add(header[i], header[i+1])
	}
	w := httptest.NewRecorder()
	m.served.ServeHTTP(w, r)
	if method != http.MethodHead { // a HEAD is the GET without its body, which openapi.yaml does not list again
		apitest.Answer(t, method, path, w.Code, w.Body.Bytes())
	}
	return w
}

func (m *media) ticket(t *testing.T, sha string) string {
	t.Helper()
	w := m.ask(t, m.dev, "POST", "/saga/v1/media/"+sha+"/ticket")
	require.Equal(t, 200, w.Code, w.Body.String())
	require.Equal(t, "private, no-store", w.Header().Get("Cache-Control"))
	var out struct {
		URL     string    `json:"url"`
		Expires time.Time `json:"expires_at"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out))
	require.False(t, out.Expires.IsZero())
	return out.URL
}

func code(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	var out struct{ Error struct{ Code string } }
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &out), w.Body.String())
	return out.Error.Code
}

func mediaPath(sha string) string { return "/saga/v1/media/" + sha }

// mediaHeaders are the headers that every answer with bytes carries, and no other of its own.
func mediaHeaders(t *testing.T, w *httptest.ResponseRecorder, typ string) {
	t.Helper()
	for name, want := range map[string]string{"Content-Type": typ, "X-Content-Type-Options": "nosniff",
		"Content-Security-Policy": "sandbox; default-src 'none'", "Content-Disposition": "inline",
		"Cache-Control": "private, no-store"} {
		require.Equal(t, []string{want}, w.Header().Values(name), name)
	}
}

func TestMedia_Range_206(t *testing.T) {
	m := serving(t)
	for header, want := range map[string]struct {
		from, to int
		says     string
	}{
		"bytes=0-99":                     {0, 100, "bytes 0-99/1000"},
		"bytes=100-100":                  {100, 101, "bytes 100-100/1000"},
		"bytes=900-":                     {900, 1000, "bytes 900-999/1000"},
		"bytes=990-5000":                 {990, 1000, "bytes 990-999/1000"},
		"bytes=-10":                      {990, 1000, "bytes 990-999/1000"},
		"bytes=-5000":                    {0, 1000, "bytes 0-999/1000"},
		"bytes=0-99999999999999999999":   {0, 1000, "bytes 0-999/1000"},
		"bytes=-99999999999999999999999": {0, 1000, "bytes 0-999/1000"},
	} {
		w := m.ask(t, m.dev, "GET", mediaPath(m.sha), "Range", header)
		require.Equal(t, 206, w.Code, header)
		require.Equal(t, want.says, w.Header().Get("Content-Range"), header)
		require.Equal(t, m.data[want.from:want.to], w.Body.Bytes(), header)
		mediaHeaders(t, w, "image/png")
	}
	for _, header := range []string{"bytes=1000-", "bytes=1000-1001", "bytes=-0", "bytes=99999999999999999999-"} {
		w := m.ask(t, m.dev, "GET", mediaPath(m.sha), "Range", header)
		require.Equal(t, 416, w.Code, header)
		require.Equal(t, "bytes */1000", w.Header().Get("Content-Range"), header)
		require.Empty(t, w.Body.Bytes(), header)
	}
	// Several ranges, and what cannot be read, get the whole file and never an answer of several parts.
	for _, header := range [][]string{
		{"Range", "bytes=0-1,5-6"}, {"Range", "bytes=0-,0-,0-,0-"}, {"Range", "bytes=0-1", "Range", "bytes=2-3"},
		{"Range", "bytes=5-1"}, {"Range", "items=0-1"}, {"Range", "bytes=a-"}, {"Range", "bytes=+1-2"},
		{"Range", "bytes=0-1", "If-Range", `"x"`},
	} {
		w := m.ask(t, m.dev, "GET", mediaPath(m.sha), header...)
		require.Equal(t, 200, w.Code, header)
		require.Equal(t, m.data, w.Body.Bytes(), header)
		require.Empty(t, w.Header().Get("Content-Range"), header)
		mediaHeaders(t, w, "image/png")
	}
}

func TestMedia_Headers(t *testing.T) {
	m := serving(t)
	for _, typ := range domain.MediaTypes {
		sha, data := m.file(t, 64, typ, time.Hour)
		w := m.ask(t, m.dev, "GET", mediaPath(sha))
		require.Equal(t, 200, w.Code, typ)
		require.Equal(t, data, w.Body.Bytes(), typ)
		require.Equal(t, "64", w.Header().Get("Content-Length"), typ)
		mediaHeaders(t, w, typ)
	}
	head := m.ask(t, m.dev, "HEAD", mediaPath(m.sha), "Range", "bytes=0-1")
	require.Equal(t, 200, head.Code)
	require.Empty(t, head.Body.Bytes())
	mediaHeaders(t, head, "image/png")
}

func TestMedia_UnknownHash_404(t *testing.T) {
	m := serving(t)
	ended, _ := m.file(t, 32, "image/png", -time.Minute)
	page, _ := m.file(t, 32, "text/html", time.Hour)
	gone := strings.Repeat("a", 64)
	m.row(t, gone, "image/png", 32, time.Hour) // a row whose object is not there
	for name, sha := range map[string]string{
		"unknown": strings.Repeat("b", 64), "ended": ended, "a type that is not kept": page, "no object": gone,
		"short": "abc", "upper case": strings.ToUpper(m.sha), "dots": "..%2F..%2Fx", "long": m.sha + "0",
	} {
		w := m.ask(t, m.dev, "GET", mediaPath(sha), "Range", "bytes=0-1")
		require.Equal(t, 404, w.Code, name)
		require.Equal(t, "not_found", code(t, w), name)
		if name != "no object" {
			made := m.ask(t, m.dev, "POST", mediaPath(sha)+"/ticket")
			require.Equal(t, 404, made.Code, name)
		}
	}
	// Nothing is asked of a store with a hash that has not the form of one.
	m.h.Traces.Conn = func(context.Context) (chq.Querier, error) {
		t.Fatal("the trace store was asked")
		return nil, nil
	}
	require.Equal(t, 404, m.ask(t, m.dev, "GET", mediaPath("abc")).Code)
}

func TestMedia_TimeOfFile_NewestWins(t *testing.T) {
	m := serving(t)
	m.row(t, m.sha, "image/png", len(m.data), -time.Hour) // an older use of the same file has ended
	require.Equal(t, 200, m.ask(t, m.dev, "GET", mediaPath(m.sha)).Code)
}

func TestMedia_NeedsContentRead(t *testing.T) {
	m := serving(t)
	for name, c := range map[string]struct {
		credential string
		status     int
		code       string
	}{
		"nobody": {"", 401, "missing_credentials"}, "a reader": {m.see, 403, "forbidden"},
		"a key without the scope": {m.issuer.Key(t, "saga.traces.read"), 403, "forbidden"},
		"a wrong token":           {"wrong", 401, "invalid_token"},
	} {
		w := m.ask(t, c.credential, "GET", mediaPath(m.sha))
		require.Equal(t, c.status, w.Code, name)
		require.Equal(t, c.code, code(t, w), name)
		require.NotContains(t, w.Body.String(), string(m.data[:16]), name)
	}
	require.Equal(t, 200, m.ask(t, m.issuer.Key(t, "saga.content.read"), "GET", mediaPath(m.sha)).Code)
}

func TestTicket_NeedsContentReadToMake(t *testing.T) {
	m := serving(t)
	path := mediaPath(m.sha) + "/ticket"
	require.Equal(t, 401, m.ask(t, "", "POST", path).Code)
	require.Equal(t, 403, m.ask(t, m.see, "POST", path).Code)
	// A ticket does not make another.
	_, query, _ := strings.Cut(m.ticket(t, m.sha), "?")
	require.Equal(t, 401, m.ask(t, "", "POST", path+"?"+query).Code)
}

func TestTicket_ServesRangesUntilExpiry(t *testing.T) {
	m := serving(t)
	now := testkit.Clock(time.Now())
	m.h.Clock, m.h.Tickets = now, testkit.Cache(now)
	address := m.ticket(t, m.sha)
	for range 3 {
		w := m.ask(t, "", "GET", address, "Range", "bytes=10-19")
		require.Equal(t, 206, w.Code)
		require.Equal(t, m.data[10:20], w.Body.Bytes())
		mediaHeaders(t, w, "image/png")
	}
	now.Add(5*time.Minute - time.Second)
	require.Equal(t, 200, m.ask(t, "", "GET", address).Code)
	now.Add(2 * time.Second)
	w := m.ask(t, "", "GET", address)
	require.Equal(t, 401, w.Code)
	require.Equal(t, "missing_credentials", code(t, w))
}

func TestTicket_KeptOnlyAsHash(t *testing.T) {
	m := serving(t)
	first, second := m.ticket(t, m.sha), m.ticket(t, m.sha)
	require.NotEqual(t, first, second)
	_, ticket, _ := strings.Cut(first, "?t=")
	raw, err := base64.RawURLEncoding.DecodeString(ticket)
	require.NoError(t, err)
	require.Len(t, raw, 32)
	sum := sha256.Sum256([]byte(ticket))
	key := "saga:ticket:" + hex.EncodeToString(sum[:])
	value, found, err := m.s.store.Get(t.Context(), key)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, m.sha, value)
	left := pttl(t, m.s.store, key)
	require.Positive(t, left)
	require.LessOrEqual(t, left, (5 * time.Minute).Milliseconds())
	require.NotContains(t, dump(t, m.s.store), ticket)
}

func TestTicket_OnlyItsOwnFile(t *testing.T) {
	m := serving(t)
	other, _ := m.file(t, 100, "image/png", time.Hour)
	address := m.ticket(t, m.sha)
	_, ticket, _ := strings.Cut(address, "?t=")
	none := m.ask(t, "", "GET", mediaPath(other))
	wrong := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	for name, path := range map[string]string{
		"another file": mediaPath(other) + "?t=" + ticket, "a wrong one": mediaPath(m.sha) + "?t=" + wrong,
		"empty": mediaPath(m.sha) + "?t=", "twice": mediaPath(m.sha) + "?t=" + ticket + "&t=" + ticket,
		"a hash that is none": mediaPath("abc") + "?t=" + ticket, "another name": mediaPath(m.sha) + "?ticket=" + ticket,
	} {
		w := m.ask(t, "", "GET", path)
		require.Equal(t, none.Code, w.Code, name)
		require.Equal(t, code(t, none), code(t, w), name)
		require.NotContains(t, w.Body.String(), m.sha, name)
	}
	// No other method and no other route.
	require.Equal(t, 401, m.ask(t, "", "HEAD", address).Code)
	require.Equal(t, 401, m.ask(t, "", "POST", mediaPath(m.sha)+"/ticket?t="+ticket).Code)
	require.Equal(t, 404, plain(m, "DELETE", address).Code)
	require.Equal(t, 401, m.ask(t, "", "GET", "/saga/v1/traces?t="+ticket).Code)
	// A credential that is refused is not saved by the ticket.
	require.Equal(t, 403, m.ask(t, m.see, "GET", address).Code)
	require.Equal(t, 401, m.ask(t, "wrong", "GET", address).Code)
	// A ticket of a file whose time has passed opens nothing.
	ended, _ := m.file(t, 32, "image/png", -time.Minute)
	require.NoError(t, m.s.store.Set(t.Context(), ticketPlace(ticket), ended, time.Minute))
	require.Equal(t, 404, m.ask(t, "", "GET", mediaPath(ended)+"?t="+ticket).Code)
}

func plain(m *media, method, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	m.served.ServeHTTP(w, httptest.NewRequest(method, path, nil))
	return w
}

func ticketPlace(ticket string) string {
	sum := sha256.Sum256([]byte(ticket))
	return "saga:ticket:" + hex.EncodeToString(sum[:])
}

// The ticket stands in the address. Nothing the service writes holds the query.
func TestTicket_QueryInNoLogNoMetric(t *testing.T) {
	m := serving(t)
	log := &safeBuffer{}
	logx.Setup(log, "query", true)
	t.Cleanup(func() { logx.Setup(os.Stdout, "test", false) })
	address := m.ticket(t, m.sha)
	_, ticket, _ := strings.Cut(address, "?t=")
	said := []string{
		m.ask(t, "", "GET", address).Body.String(),
		m.ask(t, "", "GET", address, "Range", "bytes=2000-").Body.String(),
		m.ask(t, "", "GET", mediaPath(strings.Repeat("c", 64))+"?t="+ticket).Body.String(),
		m.ask(t, m.see, "GET", address).Body.String(),
		m.ask(t, "wrong", "GET", address).Body.String(),
		plain(m, "GET", "/saga/v1/nothing?t="+ticket).Body.String(),
	}
	// The stores fail while a request with the ticket is served.
	working := m.h.Objects
	m.h.Objects = func(context.Context) (query.Objects, error) { return nil, io.ErrUnexpectedEOF }
	said = append(said, m.ask(t, "", "GET", address).Body.String())
	m.h.Objects = working
	m.h.Traces.Conn = func(context.Context) (chq.Querier, error) { return nil, io.ErrUnexpectedEOF }
	said = append(said, m.ask(t, "", "GET", address).Body.String())

	counted := httptest.NewRecorder()
	m.metrics.ServeHTTP(counted, httptest.NewRequest("GET", "/metrics", nil))
	require.Contains(t, log.String(), "GET /saga/v1/media/{sha256}")
	require.Contains(t, log.String(), "object_store.read_failed")
	require.Contains(t, counted.Body.String(), "/saga/v1/media/{sha256}")
	for _, where := range append(said, log.String(), counted.Body.String(), dump(t, m.s.store)) {
		require.NotContains(t, where, ticket)
		require.NotContains(t, where, "?t=")
	}
}

func TestMedia_ObjectStore_NeverNamed(t *testing.T) {
	m := serving(t)
	log := &safeBuffer{}
	logx.Setup(log, "query", true)
	t.Cleanup(func() { logx.Setup(os.Stdout, "test", false) })
	endpoint, secret := m.s.stack.Var("DEV_OBJECT_STORE_ENDPOINT"), m.s.stack.Var("DEV_OBJECT_STORE_SECRET_KEY")
	key, bucket := m.s.stack.Var("DEV_OBJECT_STORE_ACCESS_KEY"), m.s.stack.Var("DEV_OBJECT_STORE_BUCKET")
	for name, store := range map[string]*blob.Store{
		"no answer":    developmentObjects(t, m.s, "http://127.0.0.1:1", "not-the-key-9f3a"),
		"wrong secret": developmentObjects(t, m.s, endpoint, "not-the-key-9f3a"),
	} {
		m.h.Objects = func(context.Context) (query.Objects, error) { return store, nil }
		w := m.ask(t, m.dev, "GET", mediaPath(m.sha))
		require.Equal(t, 503, w.Code, name)
		require.Equal(t, "store_unavailable", code(t, w), name)
		_, host, _ := strings.Cut(endpoint, "://")
		for _, hidden := range []string{"127.0.0.1:1", host, "not-the-key-9f3a", secret, key, bucket, "Signature", "dial"} {
			require.NotContains(t, w.Body.String(), hidden, name)
			require.NotContains(t, log.String(), hidden, name)
		}
	}
	m.h.Objects = func(context.Context) (query.Objects, error) {
		return nil, &os.PathError{Op: "dial", Path: endpoint, Err: io.ErrClosedPipe}
	}
	w := m.ask(t, m.dev, "GET", mediaPath(m.sha))
	require.Equal(t, 503, w.Code)
	require.NotContains(t, w.Body.String(), endpoint)
}

// endless gives one piece and then waits until the reading is called off, or until the request has ended
// without that.
type endless struct {
	ctx    context.Context
	sent   bool
	gone   chan struct{} // closed when the server has seen the caller leave
	closed chan struct{}
	once   sync.Once
}

func (e *endless) Get(ctx context.Context, _ string) (io.ReadCloser, error) {
	e.ctx = ctx
	return e, nil
}

func (e *endless) GetRange(ctx context.Context, key string, _, _ int64) (io.ReadCloser, error) {
	return e.Get(ctx, key)
}

func (e *endless) Read(p []byte) (int, error) {
	if !e.sent {
		e.sent = true
		return len(p), nil
	}
	select {
	case <-e.ctx.Done():
	case <-e.gone:
	}
	return 0, io.ErrUnexpectedEOF
}

func (e *endless) Close() error {
	e.once.Do(func() { close(e.closed) })
	return nil
}

func TestMedia_CallerLeaves_ReadingEnds(t *testing.T) {
	m := serving(t)
	sha := strings.Repeat("d", 64)
	m.row(t, sha, "video/mp4", 64<<20, time.Hour)
	source := &endless{gone: make(chan struct{}), closed: make(chan struct{})}
	m.h.Objects = func(context.Context) (query.Objects, error) { return source, nil }
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		context.AfterFunc(r.Context(), func() { close(source.gone) })
		m.served.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	ctx, leave := context.WithCancel(t.Context())
	defer leave()
	r, err := http.NewRequestWithContext(ctx, "GET", server.URL+mediaPath(sha), nil)
	require.NoError(t, err)
	r.Header.Set("Authorization", "Bearer "+m.dev)
	answer, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	defer func() { _ = answer.Body.Close() }()
	// The first bytes arrive while the source still has more: the file is not held whole before it is sent.
	_, err = io.ReadFull(answer.Body, make([]byte, 1024))
	require.NoError(t, err)
	leave()
	<-source.closed
	require.ErrorIs(t, source.ctx.Err(), context.Canceled)
}

// The program itself serves a file from the object store that the settings name.
func TestMedia_ProgramReadsTheStoreOfTheSettings(t *testing.T) {
	s := prepare(t)
	s.objects = true
	s.writeSettings(t, s.stack.Var("DEV_TRACE_STORE_NATIVE"))
	s.migrate(t)
	i := testkit.NewIssuer(t, s.store, clock.System{})
	m := &media{s: s, objects: developmentObjects(t, s, s.stack.Var("DEV_OBJECT_STORE_ENDPOINT"),
		s.stack.Var("DEV_OBJECT_STORE_SECRET_KEY"))}
	sha, data := m.file(t, 3<<20, "video/webm", time.Hour)
	public, internal := freeAddress(t), freeAddress(t)
	cmd := exec.CommandContext(t.Context(), s.program, "query")
	cmd.Env = append(s.env, "ODIN_BASE_URL="+i.Base, "ODIN_HTTP_ADDR="+public, "ODIN_INTERNAL_ADDR="+internal)
	pipe, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	var log strings.Builder
	lines := bufio.NewScanner(pipe)
	until := func(word string) {
		for !strings.Contains(log.String(), word) {
			require.True(t, lines.Scan(), "the service ended:\n%s", log.String())
			log.WriteString(lines.Text() + "\n")
		}
	}
	until(`"service.ready"`)
	do := func(method, path, credential string) (int, []byte) {
		r, err := http.NewRequestWithContext(t.Context(), method, "http://"+public+path, nil)
		require.NoError(t, err)
		if credential != "" {
			r.Header.Set("Authorization", "Bearer "+credential)
		}
		answer, err := http.DefaultClient.Do(r)
		require.NoError(t, err)
		defer func() { _ = answer.Body.Close() }()
		body, err := io.ReadAll(answer.Body)
		require.NoError(t, err)
		return answer.StatusCode, body
	}
	status, body := do("POST", mediaPath(sha)+"/ticket", i.Token(t, map[string]any{"role": "developer", "tid": s.stack.Tenant}))
	require.Equal(t, 200, status, string(body))
	var made struct{ URL string }
	require.NoError(t, json.Unmarshal(body, &made))
	status, body = do("GET", made.URL, "")
	require.Equal(t, 200, status)
	require.True(t, bytes.Equal(data, body), "the bytes differ")
	// The line of the last request is written after its answer.
	until(`"route":"GET /saga/v1/media/{sha256}"`)
	_, ticket, _ := strings.Cut(made.URL, "?t=")
	require.NotContains(t, log.String(), ticket)
}

// pttl gives the time a key still has, in milliseconds.
func pttl(t *testing.T, store cache.Client, key string) int64 {
	t.Helper()
	got, err := store.Run(context.Background(), cache.NewScript("return redis.call('PTTL', KEYS[1])"), []string{key})
	require.NoError(t, err)
	left, ok := got.(int64)
	require.True(t, ok)
	return left
}
