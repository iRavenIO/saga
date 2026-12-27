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
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/apitest"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/query"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
)

const (
	base         = "https://odin.test"
	factsSharer  = "shares-facts-of-the-test"
	blindSharer  = "shares-what-it-may-not-read-of-the-test"
	shareOf      = "/saga/v1/traces/%s/share"
	anotherTrace = "tr-2"
)

func init() {
	authz.RegisterRole(factsSharer, "saga.share", "saga.traces.read")
	authz.RegisterRole(blindSharer, "saga.share", "saga.content.read")
}

// sharing is the query service with links, whose time the test moves. The time of the traces is the real one.
type sharing struct {
	*reading
	links  *testkit.FakeClock
	events *testkit.FakeQueue
	files  *media
	hours  atomic.Int64
	from   atomic.Int64
}

func links(t *testing.T) *sharing {
	t.Helper()
	r := queryService(t)
	s := &sharing{reading: r, links: testkit.Clock(r.now)}
	s.events = testkit.Queue(r.s.stack.Tenant, s.links)
	s.files = &media{s: r.s, objects: developmentObjects(t, r.s, r.s.stack.Var("DEV_OBJECT_STORE_ENDPOINT"),
		r.s.stack.Var("DEV_OBJECT_STORE_SECRET_KEY"))}
	s.hours.Store(24)
	h := r.queries
	h.Shares = &store.Shares{DB: r.s.db, Tenant: r.s.stack.Tenant, Clock: s.links}
	h.BaseURL, h.ShareHours, h.Opened, h.Events = base, s.hours.Load, r.s.store, s.events
	h.Objects = func(context.Context) (query.Objects, error) { return s.files.objects, nil }
	return s
}

type link struct {
	ID      string
	URL     string
	Expires time.Time `json:"expires_at"`
	Content bool
}

// The address of a link is the page a person opens, with the token after "#". A program asks the route of the same token.
func (l link) path() string  { return "/saga/shared/" + l.token() }
func (l link) token() string { return l.URL[strings.LastIndex(l.URL, "#")+1:] }

// share makes a link to a trace.
func (s *sharing) share(t *testing.T, who, trace, body string) link {
	t.Helper()
	status, answer := s.do(t, who, "POST", fmt.Sprintf(shareOf, trace), body)
	require.Equal(t, 201, status, answer)
	var l link
	require.NoError(t, json.Unmarshal([]byte(answer), &l))
	require.Regexp(t, "^"+regexp.QuoteMeta(base)+"/console/shared-trace#[A-Za-z0-9_-]{43}$", l.URL)
	return l
}

// ask sends a request without a credential from the given address.
func (s *sharing) ask(address, method, path string, header ...string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, nil)
	r.RemoteAddr = net.JoinHostPort(address, "9")
	for i := 0; i+1 < len(header); i += 2 {
		r.Header.Add(header[i], header[i+1])
	}
	w := httptest.NewRecorder()
	s.h.ServeHTTP(w, r)
	return w
}

// open follows a link. Each time it comes from another address, so that no limit of an address is met by accident.
func (s *sharing) open(t *testing.T, path string, header ...string) *httptest.ResponseRecorder {
	t.Helper()
	n := s.from.Add(1)
	w := s.ask(fmt.Sprintf("10.1.%d.%d", n/250, n%250+1), "GET", path, header...)
	apitest.Answer(t, "GET", path, w.Code, w.Body.Bytes())
	return w
}

func (s *sharing) opened(t *testing.T, l link) string {
	t.Helper()
	w := s.open(t, l.path())
	require.Equal(t, 200, w.Code, w.Body.String())
	return w.Body.String()
}

// waiting is the most that a test here waits for anything. A test that runs into its own limit instead is ended without
// its cleanup, and then its tables stay on the stack for everybody.
const waiting = time.Minute

// await gives the next value of a channel. Without one in time the test fails, and is cleaned up.
func await[T any](t *testing.T, from <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-from:
		return v
	case <-time.After(waiting):
		require.FailNow(t, "nothing came in time: "+what)
		panic("not reached")
	}
}

func randomToken() string {
	raw := make([]byte, 32)
	_, _ = rand.Read(raw)
	return base64.RawURLEncoding.EncodeToString(raw)
}

var requestID = regexp.MustCompile(`rqs_[0-9a-z]{26}`)

// told is all that the holder of a link sees of an answer, without the id of the request.
func told(w *httptest.ResponseRecorder) string {
	var h bytes.Buffer
	header := w.Header().Clone()
	header.Del("odin-request-id")
	_ = header.Write(&h)
	return strconv.Itoa(w.Code) + "\n" + h.String() + requestID.ReplaceAllString(w.Body.String(), "rqs")
}

// dead asserts that a link answers exactly as one that never was. rest is what follows the token in the address.
func (s *sharing) dead(t *testing.T, l link, rest string) {
	t.Helper()
	never := s.open(t, "/saga/shared/"+randomToken()+rest)
	require.Equal(t, 404, never.Code, never.Body.String())
	require.Contains(t, never.Body.String(), "trace_not_found")
	require.Equal(t, told(never), told(s.open(t, l.path()+rest)))
}

// insert writes the row of a link by hand.
func (s *sharing) insert(t *testing.T, tenant, token, trace string, expires time.Time) {
	t.Helper()
	sum := sha256.Sum256([]byte(token))
	_, err := s.s.db.Exec(t.Context(), rq.Stmt{SQL: `INSERT INTO saga_share (id, trace, token_hash, content, seen_to, maker_kind, maker_id,
		expires_at, tenant_id, created_at, updated_at) VALUES (?, ?, ?, 1, ?, 'user', 'usr_x', ?, ?, ?, ?)`,
		Args: []any{ids.New("shr"), trace, hex.EncodeToString(sum[:]), s.now.UnixMilli(), expires.UnixMilli(), tenant,
			s.now.UnixMilli(), s.now.UnixMilli()}})
	require.NoError(t, err)
}

func (s *sharing) talk(t *testing.T, trace string, change func(*domain.Span)) {
	t.Helper()
	s.write(t, s.span(trace, "a", time.Hour, func(sp *domain.Span) {
		sp.Input, sp.Output = "the question", "the answer"
		if change != nil {
			change(sp)
		}
	}))
}

func TestShare_EndsAtTime(t *testing.T) {
	s := links(t)
	s.talk(t, "tr", nil)
	l := s.share(t, s.dev, "tr", `{"hours":2}`)
	require.Equal(t, s.now.Add(2*time.Hour).Truncate(time.Second), l.Expires)
	require.Equal(t, s.now.Add(24*time.Hour).Truncate(time.Second), s.share(t, s.dev, "tr", `{}`).Expires, "the setting")
	require.Contains(t, s.opened(t, l), "the question")
	s.links.Add(2*time.Hour - time.Millisecond)
	s.opened(t, l)
	s.links.Add(time.Millisecond)
	s.sent.said()
	s.dead(t, l, "")
	s.dead(t, l, "/media/"+strings.Repeat("a", 64))
	require.Empty(t, s.sent.said(), "no work is done for a link that does not work, so no time tells it apart")
	// Whether a link is over is a matter of this copy's clock, so DELETE ends it too.
	status, _ := s.do(t, s.dev, "DELETE", fmt.Sprintf(shareOf, "tr"), "")
	require.Equal(t, 204, status)
	require.Empty(t, read(t, s.s.db, "SELECT id FROM saga_share WHERE ended_at = 0"))
	require.Len(t, s.events.Sent("odin.saga.share.ended"), 2)
}

func TestShare_EndedByHand(t *testing.T) {
	s := links(t)
	s.talk(t, "tr", nil)
	s.talk(t, anotherTrace, nil)
	maker, ender := ids.New("usr"), ids.New("usr")
	dev := s.issuer.Token(t, map[string]any{"role": "developer", "sub": maker})
	admin := s.issuer.Token(t, map[string]any{"role": "admin", "sub": ender})
	one, two, other := s.share(t, dev, "tr", `{}`), s.share(t, s.dev, "tr", `{}`), s.share(t, dev, anotherTrace, `{}`)
	// Another copy, which has shown the trace already.
	copied := queriesOn(t, s.s)
	copied.queries.Shares = &store.Shares{DB: s.s.db, Tenant: s.s.stack.Tenant, Clock: s.links}
	copied.queries.Opened = s.s.store
	second := &sharing{reading: copied, links: s.links}
	second.from.Store(1000)
	second.opened(t, one)

	status, _ := s.do(t, s.see, "DELETE", fmt.Sprintf(shareOf, "tr"), "")
	require.Equal(t, 403, status)
	s.opened(t, one)
	// What cannot be told is ended all the same.
	s.events.SetDown(true)
	status, body := s.do(t, admin, "DELETE", fmt.Sprintf(shareOf, "tr"), "")
	require.Equal(t, 204, status, body)
	s.events.SetDown(false)
	for _, l := range []link{one, two} {
		s.dead(t, l, "")
		second.dead(t, l, "")
	}
	s.opened(t, other)

	status, _ = s.do(t, admin, "DELETE", fmt.Sprintf(shareOf, anotherTrace), "")
	require.Equal(t, 204, status)
	status, _ = s.do(t, admin, "DELETE", fmt.Sprintf(shareOf, anotherTrace), "")
	require.Equal(t, 204, status, "to end it twice is no fault")
	s.dead(t, other, "")
	ended := s.events.Sent("odin.saga.share.ended")
	require.Len(t, ended, 1)
	require.Equal(t, ender, ended[0].Message.Actor.ID)
	require.JSONEq(t, `{"share":"`+other.ID+`","trace":"tr-2"}`, string(ended[0].Message.Data))
}

func TestShare_NoUserOrKeyId(t *testing.T) {
	s := links(t)
	user, key, group, client, session, author, named := ids.New("usr"), ids.New("key"), ids.New("grp"), ids.New("cli"),
		ids.New("ses"), ids.New("usr"), ids.New("usr")
	s.talk(t, "tr", func(sp *domain.Span) {
		sp.User, sp.Key, sp.Groups, sp.Client, sp.Session = user, key, domain.Strings{group}, client, session
		sp.Tags, sp.Meta = domain.Pairs{"for": named}, domain.Pairs{"key": key}
		sp.Input = `{"user":"` + user + `","messages":"the question"}`
		sp.Output = "the answer\n" + named
		sp.Tries, sp.Guards = domain.Structured(`[{"model":"m1","key":"`+key+`"}]`), domain.Structured(`[{"stage":"input","by":"`+user+`"}]`)
	})
	require.NoError(t, s.s.trace.Insert(t.Context(), "{saga}.score", [][]any{{s.s.stack.Tenant, ids.New("scr"), "tr", "", "", "quality", 0.5, "",
		"user", author, "", "told by " + author, s.now, uint8(0), s.now.Add(time.Hour), s.now.Add(time.Hour), ""}}))
	body := s.opened(t, s.share(t, s.dev, "tr", `{}`))
	for name, id := range map[string]string{"user": user, "key": key, "group": group, "client": client, "session": session,
		"author": author, "named": named, "tenant": s.s.stack.Tenant} {
		require.NotContains(t, body, id, name)
	}
	var out struct{ Spans, Scores []map[string]any }
	require.NoError(t, json.Unmarshal([]byte(body), &out))
	for _, field := range []string{"user", "key", "groups", "client", "session", "tenant", "author", "caller"} {
		require.NotContains(t, out.Spans[0], field)
		require.NotContains(t, out.Scores[0], field)
	}
	for _, kept := range []string{"the question", `the answer\n[id]`, "told by [id]", `"model":"m1"`, `"value_number":0.5`} {
		require.Contains(t, body, kept)
	}
}

func TestShare_ContentOnlyIfMakerHadIt(t *testing.T) {
	s := links(t)
	sha, _ := s.files.file(t, 100, "image/png", time.Hour)
	s.talk(t, "tr", func(sp *domain.Span) { sp.Media = domain.Strings{"odin-media://" + sha + "/image/png"} })
	s.score(t, s.s.stack.Tenant, "tr", "quality", 0.5, "", 0)
	facts := s.issuer.Token(t, map[string]any{"role": factsSharer})
	l := s.share(t, facts, "tr", `{}`)
	require.False(t, l.Content)
	s.sent.said()
	// A credential that may read content does not make the link show more.
	for _, header := range [][]string{nil, {"Authorization", "Bearer " + s.dev}} {
		w := s.open(t, l.path(), header...)
		require.Equal(t, 200, w.Code, w.Body.String())
		for _, content := range []string{"the question", "the answer", sha, "a comment", `"input":`, `"cut":`, `"comment":`} {
			require.NotContains(t, w.Body.String(), content)
		}
		require.Contains(t, w.Body.String(), `"content":false`)
		require.Equal(t, 404, s.open(t, l.path()+"/media/"+sha, header...).Code)
	}
	require.NotRegexp(t, `\b(input|output|media|comment)\b`, s.sent.said(), "content was read")

	full := s.share(t, s.dev, "tr", `{}`)
	require.True(t, full.Content)
	body := s.opened(t, full)
	for _, content := range []string{"the question", "the answer", sha, "a comment"} {
		require.Contains(t, body, content)
	}
}

func TestShare_MediaOnlyOfThatTrace(t *testing.T) {
	s := links(t)
	in, data := s.files.file(t, 1000, "image/png", 72*time.Hour) // longer than the content of the span that names it
	out, _ := s.files.file(t, 100, "image/png", 24*time.Hour)
	foreign, _ := s.files.file(t, 100, "image/png", 24*time.Hour)
	later, _ := s.files.file(t, 100, "image/png", 24*time.Hour)
	lost := strings.Repeat("d", 64)
	s.files.row(t, lost, "image/png", 5, time.Hour)
	refer := func(shas ...string) func(*domain.Span) {
		return func(sp *domain.Span) {
			for _, sha := range shas {
				sp.Media = append(sp.Media, "odin-media://"+sha+"/image/png")
			}
		}
	}
	s.talk(t, "tr", refer(in, lost))
	s.talk(t, anotherTrace, refer(out))
	theirs := s.span("tr", "b", time.Hour, refer(foreign))
	theirs.Tenant = "other"
	s.write(t, theirs)
	l := s.share(t, s.dev, "tr", `{}`)
	after := s.span("tr", "c", time.Hour, refer(later))
	after.WrittenAt = s.now.Add(time.Second)
	s.write(t, after)

	w := s.open(t, l.path()+"/media/"+in)
	require.Equal(t, 200, w.Code, w.Body.String())
	require.True(t, bytes.Equal(data, w.Body.Bytes()), "the bytes differ")
	require.Equal(t, "image/png", w.Header().Get("Content-Type"))
	require.Equal(t, "inline", w.Header().Get("Content-Disposition"))
	s.closed(t, w.Header())
	w = s.open(t, l.path()+"/media/"+in, "Range", "bytes=10-19")
	require.Equal(t, 206, w.Code)
	require.True(t, bytes.Equal(data[10:20], w.Body.Bytes()), "the bytes differ")
	for name, sha := range map[string]string{"another trace's": out, "another tenant's": foreign, "one that came later": later,
		"one that is lost": lost, "one that never was": strings.Repeat("e", 64), "no hash": "x"} {
		require.Equal(t, 404, s.open(t, l.path()+"/media/"+sha).Code, name)
		s.dead(t, l, "/media/"+sha)
	}
	s.reader.Clock = testkit.Clock(s.now.Add(25 * time.Hour)) // the content of the span has ended, and the row has not
	s.dead(t, l, "/media/"+in)
	require.NotContains(t, s.opened(t, l), "the question")
}

// closed asserts the headers that keep an answer from being stored, found or followed.
func (s *sharing) closed(t *testing.T, h http.Header) {
	t.Helper()
	for name, value := range map[string]string{"Cache-Control": "private, no-store", "Referrer-Policy": "no-referrer",
		"X-Robots-Tag": "noindex, nofollow, noarchive", "X-Content-Type-Options": "nosniff",
		"Content-Security-Policy": "sandbox; default-src 'none'"} {
		require.Equal(t, value, h.Get(name), name)
	}
	for name := range h {
		require.False(t, strings.HasPrefix(name, "Access-Control-"), name)
	}
	require.Empty(t, h.Get("Location"))
	require.Empty(t, h.Get("Set-Cookie"))
}

func TestShare_OpensOneTraceAndNothingElse(t *testing.T) {
	s := links(t)
	s.talk(t, "tr", nil)
	s.talk(t, anotherTrace, func(sp *domain.Span) { sp.Input = "another question" })
	s.write(t, s.span("tr", "b", time.Hour, nil))
	theirs := s.span("tr", "theirs", time.Hour, func(sp *domain.Span) { sp.Input = "a foreign question" })
	theirs.Tenant = "other"
	foreign := s.span("foreign", "a", time.Hour, nil)
	foreign.Tenant = "other"
	s.write(t, theirs, foreign)
	s.score(t, "other", "tr", "foreign score", 0.5, "", 0)
	l := s.share(t, s.dev, "tr", `{}`)
	plain := s.open(t, l.path(), "Origin", "https://elsewhere.test")
	require.Equal(t, 200, plain.Code, plain.Body.String())
	s.closed(t, plain.Header())
	require.NotContains(t, plain.Body.String(), "a foreign question")
	require.NotContains(t, plain.Body.String(), "foreign score")
	require.Contains(t, plain.Body.String(), `"spans":2`)
	s.closed(t, s.open(t, "/saga/shared/"+randomToken()).Header())
	for _, q := range []string{"span=a", "trace=tr-2", "id=tr-2", "tenant=other", "content=true", "limit=1", "cursor=x", "user=usr_x"} {
		require.Equal(t, told(s.open(t, l.path())), told(s.open(t, l.path()+"?"+q)), q)
	}
	for _, rest := range []string{"/tr-2", "/media", "/spans/a", "/media/" + strings.Repeat("a", 64) + "/ticket"} {
		require.Equal(t, 404, s.ask("10.2.0.1", "GET", l.path()+rest).Code, rest)
	}
	for _, method := range []string{"POST", "PUT", "PATCH", "DELETE", "OPTIONS"} {
		require.Contains(t, []int{404, 405}, s.ask("10.2.0.2", method, l.path()).Code, method)
	}
	// The token is no credential.
	for _, path := range []string{"/saga/v1/traces", "/saga/v1/traces/tr", "/saga/v1/shares"} {
		require.Equal(t, 401, s.ask("10.2.0.3", "GET", path, "Authorization", "Bearer "+l.token()).Code, path)
	}

	// Nor does a link of another tenant open anything here, and ours is not theirs to see or to end.
	token := randomToken()
	s.insert(t, "other", token, "tr", s.now.Add(time.Hour))
	s.dead(t, link{URL: base + "/console/shared-trace#" + token}, "")
	_, list := s.get(t, s.dev, "/saga/v1/shares")
	require.Equal(t, []string{l.ID}, column(t, list, "shares", "id"))
	status, _ := s.do(t, s.dev, "DELETE", fmt.Sprintf(shareOf, "tr"), "")
	require.Equal(t, 204, status)
	require.Equal(t, []string{"other"}, read(t, s.s.db, "SELECT tenant_id FROM saga_share WHERE ended_at = 0"))
	require.NoError(t, s.queries.Shares.Remove(t.Context(), read(t, s.s.db, "SELECT id FROM saga_share WHERE tenant_id = 'other'")[0]))
	require.Len(t, read(t, s.s.db, "SELECT id FROM saga_share WHERE tenant_id = 'other'"), 1)
	status, _ = s.do(t, s.dev, "POST", fmt.Sprintf(shareOf, "foreign"), `{}`)
	require.Equal(t, 404, status)
}

// A trace goes on after it was shared: its id is the caller's. What is written later was not there to be judged by who
// shared it, so the link does not show it, whatever is kept by then.
func TestShare_ShowsWhatWasThereWhenItWasMade(t *testing.T) {
	s := links(t)
	at := func(span, input string, written time.Duration) chq.Row {
		row := s.span("tr", span, time.Hour, func(sp *domain.Span) { sp.Input, sp.Usage.InputToken = input, 5 })
		row.WrittenAt = s.now.Add(written)
		return row
	}
	s.write(t, at("a", "first words", 0), at("b", "second words", 0))
	l := s.share(t, s.dev, "tr", `{}`)
	score := func(id string, at time.Time) {
		require.NoError(t, s.s.trace.Insert(t.Context(), "{saga}.score", [][]any{{s.s.stack.Tenant, id, "tr", "", "", id, 1.0, "", "user", "", "",
			"words on " + id, at, uint8(0), s.now.Add(9 * time.Hour), s.now.Add(9 * time.Hour), ""}}))
	}
	score("early", s.now)
	score("late", s.now.Add(time.Minute))
	s.write(t, at("b", "second words changed", time.Second), at("c", "third words", time.Second))
	body := s.opened(t, l)
	for text, shown := range map[string]bool{"first words": true, "second words": false, "third words": false, "words on early": true,
		"words on late": false, `"spans":1`: true, `"input_token":5,"output_token":0,"credits":0},"spans"`: true} {
		require.Equal(t, shown, strings.Contains(body, text), "%s\n%s", text, body)
	}
	s.links.Add(time.Hour)
	body = s.opened(t, s.share(t, s.dev, "tr", `{}`))
	for _, text := range []string{"first words", "second words changed", "third words", "words on late", `"spans":3`} {
		require.Contains(t, body, text)
	}
	// The facts are read, then the content. A span that is written again between the two does not slip in.
	written := false
	s.sent.before = func(_ context.Context, statement string, _ []any) {
		if strings.HasPrefix(statement, "SELECT span, if(") {
			written = true
			s.write(t, at("a", "raced words", time.Minute))
		}
	}
	require.NotContains(t, s.opened(t, l), "raced words")
	require.True(t, written)
}

func TestShare_EndsWithItsTrace(t *testing.T) {
	s := links(t)
	s.talk(t, "tr", nil)
	l := s.share(t, s.dev, "tr", `{}`)
	s.opened(t, l)
	s.reader.Clock = testkit.Clock(s.now.Add(49 * time.Hour))
	s.dead(t, l, "")
	status, body := s.do(t, s.dev, "POST", fmt.Sprintf(shareOf, "tr"), `{}`)
	require.Equal(t, 404, status, body)
}

func TestShare_RateLimited(t *testing.T) {
	s := links(t)
	s.talk(t, "tr", nil)
	l := s.share(t, s.dev, "tr", `{}`)
	// The window is a minute of the clock. The count is done again if a new one began meanwhile.
	for try := 0; ; try++ {
		require.Less(t, try, 5, "no count fits into a minute")
		minute := time.Now().Unix() / 60
		refused := 0
		for i := range 62 {
			path := "/saga/shared/" + randomToken()
			if i%2 == 1 {
				path += "/media/" + strings.Repeat("a", 64)
			}
			w := s.ask("10.3.0.1", "GET", path, "X-Forwarded-For", fmt.Sprintf("10.4.0.%d", i))
			if w.Code == 429 {
				refused++
				require.NotEmpty(t, w.Header().Get("Retry-After"))
			}
		}
		if time.Now().Unix()/60 == minute {
			require.Equal(t, 2, refused, "60 a minute for one address, of both routes together")
			require.Equal(t, 429, s.ask("10.3.0.1", "GET", l.path()).Code)
			break
		}
	}
	require.Equal(t, 200, s.ask("10.3.0.2", "GET", l.path()).Code)

	// All addresses together. The store is not asked.
	for m := s.now.Unix() / 60; m < time.Now().Unix()/60+5; m++ {
		require.NoError(t, s.s.store.Set(t.Context(), cache.Key("saga", "rate", "shared_all", strconv.FormatInt(m, 10)), "1200", 5*time.Minute))
	}
	s.sent.said()
	good, never := s.open(t, l.path()), s.open(t, "/saga/shared/"+randomToken())
	require.Equal(t, 429, good.Code)
	require.NotEmpty(t, good.Header().Get("Retry-After"))
	require.Equal(t, 429, never.Code)
	require.Empty(t, s.sent.said())
	s.closed(t, good.Header())
	// A text that no token can be is not counted, and tells nothing.
	require.Equal(t, 404, s.open(t, "/saga/shared/x").Code)

	// Making them has a limit of its own.
	for try := 0; ; try++ {
		require.Less(t, try, 5, "no count fits into a minute")
		minute, codes := time.Now().Unix()/60, map[int]int{}
		who := s.issuer.Token(t, map[string]any{"role": "reader", "sub": ids.New("usr")})
		for range 31 {
			status, _ := s.do(t, who, "POST", fmt.Sprintf(shareOf, "tr"), `{}`)
			codes[status]++
		}
		if time.Now().Unix()/60 == minute {
			require.Equal(t, map[int]int{403: 30, 429: 1}, codes)
			break
		}
	}
}

// One link does not take the memory of a copy for itself.
func TestShare_OneLinkManyAtOnce(t *testing.T) {
	s := links(t)
	s.talk(t, "tr", nil)
	one, two := s.share(t, s.dev, "tr", `{}`), s.share(t, s.dev, "tr", `{}`)
	reads, goOn, answers := make(chan struct{}, 100), make(chan struct{}), make(chan *httptest.ResponseRecorder, 4)
	release := sync.OnceFunc(func() { close(goOn) })
	// A request that waits here goes on when the test ends, and at the latest when its statement has had its time.
	t.Cleanup(release)
	s.sent.before = func(ctx context.Context, _ string, _ []any) {
		reads <- struct{}{}
		select {
		case <-goOn:
		case <-ctx.Done():
		}
	}
	ask := func(address string, l link) {
		go func() { answers <- s.ask(address, "GET", l.path()) }()
	}
	// next gives the next answer, or nil when a request began to read the trace instead.
	next := func() *httptest.ResponseRecorder {
		t.Helper()
		select {
		case <-reads:
			return nil
		case w := <-answers:
			return w
		case <-time.After(waiting):
			require.FailNow(t, "neither an answer nor a read")
			return nil
		}
	}
	ask("10.5.0.1", one)
	ask("10.5.0.2", one)
	require.Nil(t, next())
	require.Nil(t, next())
	ask("10.5.0.3", one)
	w := next()
	require.NotNil(t, w, "a third request reads the same trace at once")
	require.Equal(t, 429, w.Code)
	require.NotEmpty(t, w.Header().Get("Retry-After"))
	ask("10.5.0.4", two)
	require.Nil(t, next(), "another link has places of its own")
	release()
	for range 3 {
		require.Equal(t, 200, await(t, answers, "an answer").Code)
	}
	s.opened(t, one)
}

// Who takes the answer slowly, or not at all, does not hold it for ever.
func TestShare_SlowReader_IsCutOff(t *testing.T) {
	s := links(t)
	s.talk(t, "tr", func(sp *domain.Span) { sp.Input = strings.Repeat("0123456789abcdef", 1<<20) })
	l := s.share(t, s.dev, "tr", `{}`)
	s.queries.AnswerTime = 100 * time.Millisecond
	ended := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.h.ServeHTTP(w, r)
		ended <- struct{}{}
	}))
	// The connection is closed first: the server waits for its answers.
	t.Cleanup(server.Close)
	conn, err := net.Dial("tcp", server.Listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: x\r\n\r\n", l.path())
	require.NoError(t, err)
	await(t, ended, "the end of an answer that nobody reads")
	require.NoError(t, conn.SetDeadline(time.Now().Add(waiting)))
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	defer func() { _ = res.Body.Close() }()
	require.Equal(t, 200, res.StatusCode)
	_, err = io.Copy(io.Discard, res.Body)
	require.Error(t, err, "the whole answer was sent to somebody who did not read")
}

func TestShare_WhoMayMakeOne(t *testing.T) {
	s := links(t)
	s.talk(t, "tr", nil)
	path := fmt.Sprintf(shareOf, "tr")
	made := func(who, body string) int { status, _ := s.do(t, who, "POST", path, body); return status }
	require.Equal(t, 401, made("", `{}`))
	require.Equal(t, 403, made(s.see, `{}`), "a reader")
	require.Equal(t, 403, made(s.issuer.Token(t, map[string]any{"role": blindSharer}), `{}`), "who may not read the trace")
	require.Equal(t, 403, made(s.issuer.Key(t, "saga.traces.read", "saga.content.read"), `{}`), "a key")
	for _, trace := range []string{"never", "%20", strings.Repeat("a", 65)} {
		status, body := s.do(t, s.dev, "POST", fmt.Sprintf(shareOf, trace), `{}`)
		require.Equal(t, 404, status, body)
		require.Contains(t, body, "trace_not_found")
	}
	for _, body := range []string{"", `{"hours":0}`, `{"hours":-1}`, `{"hours":25}`, `{"hours":169}`, `{"hours":1.5}`, `{"hours":1,"trace":"tr-2"}`, `{"content":true}`} {
		require.Equal(t, 400, made(s.dev, body), body)
	}
	// The setting is the most, and never more than a week.
	s.hours.Store(1000)
	require.Equal(t, 400, made(s.dev, `{"hours":169}`))
	require.Equal(t, s.now.Add(168*time.Hour).Truncate(time.Second), s.share(t, s.dev, "tr", `{}`).Expires)
	rows := func() int { return len(read(t, s.s.db, "SELECT id FROM saga_share")) }
	before := rows()
	s.hours.Store(0)
	require.Equal(t, 503, made(s.dev, `{"hours":1}`), "the setting cannot be read")
	s.hours.Store(24)
	// What cannot be recorded is not shared.
	s.events.SetDown(true)
	require.Equal(t, 503, made(s.dev, `{}`))
	s.events.SetDown(false)
	require.Equal(t, before, rows())
	// The answer holds the token, so it is not kept for a request that is sent again: that one makes another link.
	path = fmt.Sprintf(shareOf, "tr")
	_, first := s.do(t, s.dev, "POST", path, `{}`, "Idempotency-Key", "once")
	_, again := s.do(t, s.dev, "POST", path, `{}`, "Idempotency-Key", "once")
	require.Contains(t, again, "/console/shared-trace#")
	require.NotEqual(t, first, again)
}

func TestShare_AtMostAHundredForOne(t *testing.T) {
	s := links(t)
	s.talk(t, "tr", nil)
	maker := ids.New("usr")
	who := s.issuer.Token(t, map[string]any{"role": "developer", "sub": maker})
	fill := func(tenant, name string, count int, expires, ended time.Time) {
		var end int64
		if !ended.IsZero() {
			end = ended.UnixMilli()
		}
		_, err := s.s.db.Exec(t.Context(), rq.Stmt{SQL: `INSERT INTO saga_share (id, trace, token_hash, content, seen_to, maker_kind, maker_id,
			expires_at, ended_at, tenant_id, created_at, updated_at) WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?)
			SELECT ? || i, 'tr', ? || i, 1, 0, 'user', ?, ?, ?, ?, 1, 1 FROM n`,
			Args: []any{count, name, name, maker, expires.UnixMilli(), end, tenant}})
		require.NoError(t, err)
	}
	hour := time.Hour
	fill(s.s.stack.Tenant, "live", 95, s.now.Add(hour), time.Time{})
	fill(s.s.stack.Tenant, "over", 9, s.now, time.Time{})
	fill(s.s.stack.Tenant, "ended", 9, s.now.Add(hour), s.now)
	fill(s.s.stack.Tenant, "old", 9, s.now.Add(-31*24*hour), time.Time{})
	fill("other", "theirs", 9, s.now.Add(hour), time.Time{})
	fill("other", "theirold", 9, s.now.Add(-31*24*hour), time.Time{})
	codes := make(chan int, 20)
	for range 20 {
		go func() {
			r := httptest.NewRequest("POST", fmt.Sprintf(shareOf, "tr"), strings.NewReader(`{}`))
			r.Header.Set("Authorization", "Bearer "+who)
			w := httptest.NewRecorder()
			s.h.ServeHTTP(w, r)
			codes <- w.Code
		}()
	}
	count := map[int]int{}
	for range 20 {
		count[await(t, codes, "an answer")]++
	}
	require.Equal(t, map[int]int{201: 5, 400: 15}, count)
	s.share(t, s.dev, "tr", `{}`)
	// The records of links that ended long ago go when a new one is made, and those of another tenant stay.
	require.Equal(t, []string{"9"}, read(t, s.s.db, "SELECT count(*) || '' FROM saga_share WHERE id LIKE 'theirold%'"))
	require.Equal(t, []string{"0"}, read(t, s.s.db, "SELECT count(*) || '' FROM saga_share WHERE id LIKE 'old%'"))
	require.Equal(t, []string{"9"}, read(t, s.s.db, "SELECT count(*) || '' FROM saga_share WHERE id LIKE 'over%'"))
}

func TestShares_WhoSharedWhat(t *testing.T) {
	s := links(t)
	s.talk(t, "tr", nil)
	s.talk(t, anotherTrace, nil)
	maker, ender := ids.New("usr"), ids.New("usr")
	dev := s.issuer.Token(t, map[string]any{"role": "developer", "sub": maker})
	admin := s.issuer.Token(t, map[string]any{"role": "admin", "sub": ender})
	first := s.share(t, dev, "tr", `{"hours":1}`)
	s.links.Add(time.Minute)
	second := s.share(t, admin, anotherTrace, `{"hours":1}`)
	status, _ := s.do(t, admin, "DELETE", fmt.Sprintf(shareOf, "tr"), "")
	require.Equal(t, 204, status)
	// Who ends it again is not who ended it.
	status, _ = s.do(t, dev, "DELETE", fmt.Sprintf(shareOf, "tr"), "")
	require.Equal(t, 204, status)

	status, _ = s.get(t, s.see, "/saga/v1/shares")
	require.Equal(t, 403, status)
	status, body := s.get(t, admin, "/saga/v1/shares")
	require.Equal(t, 200, status, body)
	require.Equal(t, []string{second.ID, first.ID}, column(t, body, "shares", "id"))
	type actor struct{ Kind, ID string }
	var out struct {
		Shares []struct {
			MadeBy  actor      `json:"made_by"`
			EndedBy *actor     `json:"ended_by"`
			EndedAt *time.Time `json:"ended_at"`
			Trace   string
			Content bool
		}
	}
	require.NoError(t, json.Unmarshal([]byte(body), &out))
	require.Equal(t, actor{"user", ender}, out.Shares[0].MadeBy)
	require.Nil(t, out.Shares[0].EndedBy)
	require.Nil(t, out.Shares[0].EndedAt)
	require.Equal(t, actor{"user", maker}, out.Shares[1].MadeBy)
	require.Equal(t, &actor{"user", ender}, out.Shares[1].EndedBy)
	require.True(t, out.Shares[1].EndedAt.Equal(s.links.Now()))
	require.Equal(t, "tr", out.Shares[1].Trace)
	require.True(t, out.Shares[1].Content)
	for _, l := range []link{first, second} {
		sum := sha256.Sum256([]byte(l.token()))
		require.NotContains(t, body, l.token())
		require.NotContains(t, body, hex.EncodeToString(sum[:]))
	}
	_, one := s.get(t, dev, "/saga/v1/shares?trace=tr")
	require.Equal(t, []string{first.ID}, column(t, one, "shares", "id"))
	_, page := s.get(t, dev, "/saga/v1/shares?limit=1")
	require.Equal(t, []string{second.ID}, column(t, page, "shares", "id"))
	_, page = s.get(t, dev, "/saga/v1/shares?limit=1&cursor="+url.QueryEscape(cursorOf(t, page)))
	require.Equal(t, []string{first.ID}, column(t, page, "shares", "id"))
	require.Empty(t, cursorOf(t, page))

	created := s.events.Sent("odin.saga.share.created")
	require.Len(t, created, 2)
	require.Equal(t, maker, created[0].Message.Actor.ID)
	require.JSONEq(t, `{"share":"`+first.ID+`","trace":"tr","content":true,"expires_at":"`+first.Expires.Format(time.RFC3339)+`"}`,
		string(created[0].Message.Data))
}

// noCounter is a cache that cannot count.
type noCounter struct{ cache.Client }

func (noCounter) Incr(context.Context, string, time.Duration) (int64, error) {
	return 0, errs.New("cache_unavailable")
}

// The stores fail while a link is followed: the answer is no, and it names nothing.
func TestShare_StoreAway_NothingIsShown(t *testing.T) {
	s := links(t)
	s.talk(t, "tr", nil)
	l := s.share(t, s.dev, "tr", `{}`)
	log := &safeBuffer{}
	logx.Setup(log, "query", true)
	t.Cleanup(func() { logx.Setup(os.Stdout, "test", false) })
	working := s.queries.Shares.DB
	away, err := rq.Open("http://" + freeAddress(t))
	require.NoError(t, err)
	s.queries.Shares.DB = away
	w := s.open(t, l.path())
	require.Equal(t, 503, w.Code)
	s.queries.Shares.DB = working
	conn := s.reader.Conn
	s.reader.Conn = func(context.Context) (chq.Querier, error) { return nil, io.ErrUnexpectedEOF }
	w = s.open(t, l.path())
	require.Equal(t, 503, w.Code)
	s.closed(t, w.Header())
	s.reader.Conn = conn
	counter := s.queries.Opened
	s.queries.Opened = noCounter{counter}
	require.Equal(t, 503, s.open(t, l.path()).Code, "what cannot be counted is not opened")
	s.queries.Opened = counter
	s.opened(t, l)
	require.Contains(t, log.String(), `"route":"GET /saga/shared/{token}"`)
	require.NotContains(t, log.String(), l.token())
}

// The token of a link is in the one answer that made it, and nowhere else: two copies of the running program, their logs
// and measures, the events, the row and the cache.
func TestShare_TokenIsNowhere(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	r := queriesOn(t, s)
	r.write(t, r.span("tr", "a", time.Hour, func(sp *domain.Span) { sp.Input = "the question" }))
	nc, err := nats.Connect(s.stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	events, err := nc.SubscribeSync("odin.saga.share.*")
	require.NoError(t, err)
	require.NoError(t, nc.Flush())

	// At the end of this time the programs are ended, and with them all that waits for them here.
	ctx, cancel := context.WithTimeout(t.Context(), 3*waiting)
	t.Cleanup(cancel)
	type running struct {
		public, internal string
		stop             func() string
	}
	start := func() running {
		c := running{public: "http://" + freeAddress(t), internal: "http://" + freeAddress(t)}
		cmd := exec.CommandContext(ctx, s.program, "query")
		cmd.Env = append(slices.Clone(s.env), "ODIN_BASE_URL="+r.issuer.Base, "ODIN_HTTP_ADDR="+strings.TrimPrefix(c.public, "http://"),
			"ODIN_INTERNAL_ADDR="+strings.TrimPrefix(c.internal, "http://"), "ODIN_LOG_LEVEL=debug")
		pipe, err := cmd.StdoutPipe()
		require.NoError(t, err)
		var log strings.Builder
		cmd.Stderr = &log
		require.NoError(t, cmd.Start())
		t.Cleanup(func() { _ = cmd.Process.Kill() })
		lines := bufio.NewScanner(pipe)
		for !strings.Contains(log.String(), `"service.ready"`) {
			require.True(t, lines.Scan(), "the service ended:\n%s", log.String())
			log.WriteString(lines.Text() + "\n")
		}
		c.stop = func() string {
			require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
			for lines.Scan() {
				log.WriteString(lines.Text() + "\n")
			}
			require.NoError(t, cmd.Wait(), log.String())
			return log.String()
		}
		return c
	}
	one, two := start(), start()
	dev := r.issuer.Token(t, map[string]any{"role": "developer", "tid": s.stack.Tenant})
	do := func(method, address, credential, body string) (int, string) {
		req, err := http.NewRequestWithContext(ctx, method, address, strings.NewReader(body))
		require.NoError(t, err)
		if credential != "" {
			req.Header.Set("Authorization", "Bearer "+credential)
		}
		req.Header.Set("Idempotency-Key", "k1")
		res, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer func() { _ = res.Body.Close() }()
		b, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		return res.StatusCode, string(b)
	}
	status, body := do("POST", one.public+fmt.Sprintf(shareOf, "tr"), dev, `{}`)
	require.Equal(t, 201, status, body)
	var l link
	require.NoError(t, json.Unmarshal([]byte(body), &l))
	require.True(t, strings.HasPrefix(l.URL, strings.TrimSuffix(r.issuer.Base, "/")+"/console/shared-trace#"), "the address of the installation")
	path := "/saga/shared/" + l.token()
	for _, c := range []running{one, two} {
		status, body = do("GET", c.public+path, "", "")
		require.Equal(t, 200, status, body)
		require.Contains(t, body, "the question")
		status, _ = do("GET", c.public+path+"/media/"+strings.Repeat("a", 64), "", "")
		require.Equal(t, 404, status)
	}
	kept := read(t, s.db, `SELECT id || ' ' || trace || ' ' || token_hash || ' ' || maker_id FROM saga_share`)
	require.Len(t, kept, 1)
	entries, err := s.store.Run(t.Context(), cache.NewScript(`local out = {}
		for _, k in ipairs(redis.call('KEYS', 'saga:*')) do
			out[#out + 1] = k
			if redis.call('TYPE', k).ok == 'string' then out[#out + 1] = redis.call('GET', k) end
		end
		return out`), nil)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	_, measures := do("GET", one.internal+"/metrics", "", "")
	require.Contains(t, measures, "GET /saga/shared/{token}")

	// One copy ends it, and the other does not open it any more.
	status, body = do("DELETE", one.public+fmt.Sprintf(shareOf, "tr"), dev, "")
	require.Equal(t, 204, status, body)
	status, body = do("GET", two.public+path, "", "")
	require.Equal(t, 404, status, body)
	told := ""
	for _, subject := range []string{"odin.saga.share.created", "odin.saga.share.ended"} {
		m, err := events.NextMsgWithContext(ctx)
		require.NoError(t, err)
		require.Equal(t, subject, m.Subject)
		told += string(m.Data)
	}
	require.Contains(t, told, l.ID)
	logs := one.stop() + two.stop()
	require.Contains(t, logs, `"route":"GET /saga/shared/{token}"`)
	testkit.AssertNoSecrets(t, []byte(logs+told+measures+strings.Join(kept, "\n")+fmt.Sprint(entries)+body), l.token())
	require.NotContains(t, logs, "the question")
	s.noSecretIn(t, logs)
}

// The clock of a copy does not say which links still work: one that is about to be over is ended too.
func TestShare_DeleteEndsOneThatIsAboutToExpire(t *testing.T) {
	s := links(t)
	s.talk(t, "tr", nil)
	s.share(t, s.dev, "tr", `{"hours":1}`)
	s.links.Add(2 * time.Hour)
	status, body := s.do(t, s.dev, "DELETE", fmt.Sprintf(shareOf, "tr"), "")
	require.Equal(t, 204, status, body)
	require.Empty(t, read(t, s.s.db, "SELECT id FROM saga_share WHERE ended_at = 0"))
	require.Len(t, s.events.Sent("odin.saga.share.ended"), 1)
}
