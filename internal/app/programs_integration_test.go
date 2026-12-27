//go:build integration

package app

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/apitest"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/ingest"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/stretchr/testify/require"
)

// taking is the running ingest service, as a program sees it.
type taking struct {
	*setup
	t      *testing.T
	issuer *testkit.Issuer
	base   string
	facts  chan string
	queue  *queue.Conn
	stop   func() (log string)
}

func takeFrom(t *testing.T) *taking {
	t.Helper()
	s := prepare(t)
	s.more, s.objects = m{"saga.capture": "content"}, true
	s.writeSettings(t, s.stack.Var("DEV_TRACE_STORE_NATIVE"))
	s.migrate(t)
	_, err := (&store.Masks{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}).Create(t.Context(),
		store.Mask{Detector: "email", Config: "{}", Enabled: true})
	require.NoError(t, err)
	q, err := queue.Open(s.stack.Var("ODIN_QUEUE_URL"), s.stack.Tenant)
	require.NoError(t, err)
	t.Cleanup(q.Close)
	g := &taking{setup: s, t: t, issuer: testkit.NewIssuer(t, s.store, clock.System{}), facts: make(chan string, 64), queue: q}
	stopLive, err := q.SubscribePlain(ingest.Live, func(msg queue.Message) { g.facts <- string(msg.Data) })
	require.NoError(t, err)
	t.Cleanup(stopLive)

	public := freeAddress(t)
	g.base = "http://" + public
	cmd := exec.CommandContext(t.Context(), s.program, "ingest")
	cmd.Env = append(s.env, "ODIN_BASE_URL="+g.issuer.Base, "ODIN_HTTP_ADDR="+public, "ODIN_INTERNAL_ADDR="+freeAddress(t))
	pipe, err := cmd.StdoutPipe()
	require.NoError(t, err)
	var faults, log strings.Builder
	cmd.Stderr = &faults
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	lines := bufio.NewScanner(pipe)
	for !strings.Contains(log.String(), `"service.ready"`) {
		require.True(t, lines.Scan(), "the service ended:\n%s%s", log.String(), faults.String())
		log.WriteString(lines.Text() + "\n")
	}
	// What other tests left in the stream closes it to programs, until this service has taken it.
	require.Eventually(t, func() bool {
		w, err := q.Waiting(t.Context(), ingest.Stream, ingest.Name, ingest.Subject)
		return err == nil && (w.Oldest.IsZero() || time.Since(w.Oldest) < 10*time.Second)
	}, time.Minute, 50*time.Millisecond)
	g.stop = func() string {
		require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
		for lines.Scan() {
			log.WriteString(lines.Text() + "\n")
		}
		require.NoError(t, cmd.Wait(), "%s%s", log.String(), faults.String())
		return log.String() + faults.String()
	}
	return g
}

func (g *taking) user(id string) string {
	return g.issuer.Token(g.t, m{"sub": id, "tid": g.stack.Tenant})
}

func (g *taking) post(credential, path string, body any) (int, string) {
	g.t.Helper()
	b, err := json.Marshal(body)
	require.NoError(g.t, err)
	r, err := http.NewRequestWithContext(g.t.Context(), "POST", g.base+path, bytes.NewReader(b))
	require.NoError(g.t, err)
	r.Header.Set("Authorization", "Bearer "+credential)
	answer, err := http.DefaultClient.Do(r)
	require.NoError(g.t, err)
	defer func() { _ = answer.Body.Close() }()
	said, err := io.ReadAll(answer.Body)
	require.NoError(g.t, err)
	apitest.Answer(g.t, "POST", path, answer.StatusCode, said)
	return answer.StatusCode, string(said)
}

// written waits until the facts of a span were published, which is after it was stored.
func (g *taking) written(name string) {
	g.t.Helper()
	for !strings.Contains(<-g.facts, `"name":"`+name+`"`) {
	}
}

func shaOf(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

type address struct {
	Reference string
	Upload    *struct {
		URL, Method string
		Headers     map[string]string
	}
}

// ask gets an address for a file, and removes the file at the end.
func (g *taking) ask(credential string, data []byte, typ string) address {
	g.t.Helper()
	status, body := g.post(credential, "/saga/v1/media", m{"sha256": shaOf(data), "type": typ, "bytes": len(data)})
	require.Equal(g.t, 200, status, body)
	var a address
	require.NoError(g.t, json.Unmarshal([]byte(body), &a))
	objects := g.stack.Blob("saga")
	g.t.Cleanup(func() { require.NoError(g.t, objects.Delete(context.Background(), "media/"+shaOf(data))) })
	return a
}

// put uploads as a program does: with the headers the answer names, unless more changes them.
func (g *taking) put(a address, data []byte, more m) int {
	g.t.Helper()
	r, err := http.NewRequestWithContext(g.t.Context(), a.Upload.Method, a.Upload.URL, bytes.NewReader(data))
	require.NoError(g.t, err)
	for k, v := range a.Upload.Headers {
		r.Header.Set(k, v)
	}
	for k, v := range more {
		if r.Header.Del(k); v != "" {
			r.Header.Set(k, v.(string))
		}
	}
	answer, err := http.DefaultClient.Do(r)
	require.NoError(g.t, err)
	_, _ = io.Copy(io.Discard, answer.Body)
	_ = answer.Body.Close()
	return answer.StatusCode
}

func (g *taking) kept(data []byte) bool {
	g.t.Helper()
	list, err := g.stack.Blob("saga").List(g.t.Context(), "media/"+shaOf(data), "")
	require.NoError(g.t, err)
	return len(list) > 0
}

func TestMediaUpload_ChecksumEnforced(t *testing.T) {
	g := takeFrom(t)
	who := g.user(ids.New("usr"))
	good := []byte("\x89PNG\r\n\x1a\n made up " + g.stack.Tenant)
	page := bytes.Repeat([]byte("<"), len(good))
	a := g.ask(who, good, "image/png")
	other := g.ask(who, page, "image/png")
	for name, try := range map[string]func() int{
		"other bytes of the same size": func() int { return g.put(a, page, nil) },
		"fewer bytes":                  func() int { return g.put(a, good[:10], nil) },
		"more bytes":                   func() int { return g.put(a, append(bytes.Clone(good), page...), nil) },
		"another type":                 func() int { return g.put(a, good, m{"content-type": "text/html"}) },
		"no type":                      func() int { return g.put(a, good, m{"content-type": ""}) },
		"no checksum":                  func() int { return g.put(a, page, m{"x-amz-checksum-sha256": ""}) },
		"the checksum of other bytes": func() int {
			return g.put(a, page, m{"x-amz-checksum-sha256": other.Upload.Headers["x-amz-checksum-sha256"]})
		},
	} {
		status := try()
		require.GreaterOrEqual(t, status, 400, name)
		require.Less(t, status, 500, name)
		require.False(t, g.kept(good), name)
	}
	require.Equal(t, 200, g.put(a, good, nil))
	require.True(t, g.kept(good))
	// A key without a user is told that it is there, a user is not.
	require.Nil(t, g.ask(g.issuer.Key(t, "saga.ingest"), good, "image/png").Upload)
	require.NotNil(t, g.ask(who, good, "image/png").Upload)
	log := g.stop()
	require.NotContains(t, log, shaOf(good))
	require.NotContains(t, log, "X-Amz")
}

func TestPrograms_SpansAndScores_OfTheirUserOnly(t *testing.T) {
	g := takeFrom(t)
	alice, bob := ids.New("usr"), ids.New("usr")
	picture := []byte("\x89PNG\r\n\x1a\n made up " + g.stack.Tenant)
	page := []byte("<script>" + g.stack.Tenant + "</script>")
	var media []string
	for _, data := range [][]byte{picture, page} {
		a := g.ask(g.user(alice), data, "image/png")
		require.Equal(t, 200, g.put(a, data, nil))
		media = append(media, a.Reference)
	}
	media = append(media, "odin-media://"+strings.Repeat("ab", 32)+"/image/png")
	span := func(trace, id, name string, more m) m {
		out := m{"trace": trace, "span": id, "kind": "tool", "name": name, "at": time.Now().UTC().Format(time.RFC3339Nano), "ms": 1,
			"status": "ok", "input": "hidden ada@example.test"}
		for k, v := range more {
			out[k] = v
		}
		return out
	}
	send := func(who string, spans ...m) {
		t.Helper()
		status, body := g.post(g.user(who), "/saga/v1/spans", m{"spans": spans})
		require.Equal(t, 202, status, body)
	}
	first := span("tr", "a", "of alice", m{"media": media})
	send(alice, first)
	g.written("of alice")
	// Bob names her trace on a call to Huginn, whose record has an earlier time and comes twice. It gets a trace
	// of its own.
	call := record("tr", "cal_bob", m{"user": bob, "source": "huginn", "kind": "call", "name": "call of bob", "input": "asked by ada@example.test",
		"credits": 42, "at": time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)})
	for range 2 {
		require.NoError(t, g.queue.Publish(t.Context(), ingest.Subject, queue.Actor{}, call))
		g.written("call of bob")
	}
	// Another user's batch is answered as one for a trace that is not there. The same span again is one span.
	send(bob, span("tr", "a", "in its place", nil), span("tr", "b", "beside it", nil), span("other", "a", "of bob", nil))
	g.written("of bob")
	// A server of the installation adds a span. She cannot put hers in its place, nor in that of a call.
	server := g.issuer.Key(t, "saga.ingest")
	status, body := g.post(server, "/saga/v1/spans", m{"spans": []m{span("tr", "s", "of the server", nil)}})
	require.Equal(t, 202, status, body)
	g.written("of the server")
	send(alice, first, span("tr", "s", "in its place", nil), span("tr", "c", "the second", nil))
	status, _ = g.post(g.user(alice), "/saga/v1/spans", m{"spans": []m{span("tr", "cal_x", "in its place", nil)}})
	require.Equal(t, 400, status)
	g.written("the second")
	reader := &chq.Reader{In: here, Conn: func(context.Context) (chq.Querier, error) { return g.trace, nil }, Tenant: g.stack.Tenant,
		Limits: chq.ReadLimits, Clock: clock.System{}}
	bobs, err := reader.Traces(t.Context(), domain.Filter{User: bob}, nil, 10)
	require.NoError(t, err)
	require.Len(t, bobs, 2)
	moved := bobs[slices.IndexFunc(bobs, func(v chq.Trace) bool { return v.Trace != "other" })]
	require.True(t, domain.IsOwnTrace(moved.Trace))
	require.EqualValues(t, 42, moved.Credits)
	tree, err := reader.Trace(t.Context(), moved.Trace, "", true)
	require.NoError(t, err)
	require.Len(t, tree.Spans, 1)
	require.Equal(t, "asked by [email]", tree.Spans[0].Content.Input)
	require.Equal(t, []string{"trace:not_yours"}, tree.Spans[0].Content.Cut)
	require.Equal(t, uint64(42), tree.Spans[0].Facts.Credits)
	hers, err := reader.Trace(t.Context(), "tr", "", true)
	require.NoError(t, err)
	for _, v := range hers.Spans {
		require.NotEqual(t, bob, v.Facts.User)
	}
	// She cannot get at it with a score or a span of hers.
	status, _ = g.post(g.user(alice), "/saga/v1/scores", m{"scores": []m{{"trace": moved.Trace, "name": "n", "value": 1}}})
	require.Equal(t, 202, status)
	require.Equal(t, []string{"0"}, g.one(t, "SELECT toString(count()) FROM {saga}.score FINAL WHERE removed = 0"))
	status, _ = g.post(g.user(alice), "/saga/v1/spans", m{"spans": []m{span(moved.Trace, "x", "in its trace", nil)}})
	require.Equal(t, 400, status)
	require.Equal(t, []string{
		"other/a/of bob/" + bob + "/api/hidden [email]/[]/[]",
		"tr/a/of alice/" + alice + "/api/hidden [email]/['" + media[0] + "']/['media:type','media:missing']",
		"tr/c/the second/" + alice + "/api/hidden [email]/[]/[]",
		"tr/s/of the server//api/hidden [email]/[]/[]",
	}, g.one(t, "SELECT concat(trace, '/', span, '/', name, '/', user, '/', source, '/', input, '/', toString(media), '/',"+
		" toString(cut)) FROM {saga}.span FINAL WHERE span != 'cal_bob' ORDER BY trace, span"))
	require.Equal(t, []string{"3 " + alice}, g.one(t, "SELECT concat(toString(spans), ' ', user) FROM {saga}.trace FINAL WHERE trace = 'tr'"))

	config := func(id, name, typ, least, most, categories string) {
		_, err := g.db.Exec(t.Context(), rq.Stmt{SQL: "INSERT INTO saga_score_config (id, name, type, min, max, categories, tenant_id," +
			" created_at, updated_at) VALUES (?, ?, ?, " + least + ", " + most + ", ?, ?, 1, 1)",
			Args: []any{id, name, typ, categories, g.stack.Tenant}})
		require.NoError(t, err)
	}
	config("scc_n", "quality", "number", "1", "5", "[]")
	config("scc_c", "tone", "category", "NULL", "NULL", `["kind","rude"]`)
	give := func(who string, scores ...m) (int, string) {
		t.Helper()
		return g.post(who, "/saga/v1/scores", m{"scores": scores})
	}
	liked := m{"trace": "tr", "config": "scc_n", "value": 4, "comment": "hidden ada@example.test"}
	for range 2 {
		status, body := give(g.user(alice), liked, m{"trace": "tr", "span": "a", "config": "scc_c", "value": "kind"})
		require.Equal(t, 202, status, body)
	}
	for _, trace := range []string{"tr", "nowhere"} {
		status, body := give(g.user(bob), m{"trace": trace, "config": "scc_n", "value": 1, "comment": "hidden by bob"})
		require.Equal(t, 202, status, body)
	}
	// What was dropped is one empty row, whoever sent it and however often.
	require.Equal(t, []string{"//////////"}, g.one(t, "SELECT concat(id, '/', trace, '/', span, '/', config, '/', name, '/', value_text, '/', source,"+
		" '/', author, '/', judge, '/', comment, '/', if(value_number = 0, '', 'a value')) FROM {saga}.score FINAL WHERE removed = 1"))
	status, _ = give(g.user(alice), m{"trace": "tr", "config": "scc_n", "value": 6})
	require.Equal(t, 400, status)
	status, _ = give(g.issuer.Key(t, "saga.ingest"), m{"trace": "tr", "name": "free", "value": 0.5})
	require.Equal(t, 201, status)
	require.Equal(t, []string{"free 0.5   api", "quality 4  hidden [email] user", "tone 0 kind  user"},
		g.one(t, "SELECT concat(name, ' ', toString(value_number), ' ', value_text, ' ', comment, ' ', source) FROM {saga}.score FINAL WHERE removed = 0 ORDER BY name"))
	require.Equal(t, []string{"1"}, g.one(t, "SELECT toString(min(comment_until = (SELECT max(content_until) FROM {saga}.span"+
		" WHERE trace = 'tr'))) FROM {saga}.score FINAL WHERE removed = 0"))
	require.Equal(t, []string{"1", "1"}, read(t, g.db, "SELECT CAST(scored AS TEXT) FROM saga_score_config"))

	log := g.stop()
	require.NotContains(t, log, "hidden")
	require.NotContains(t, log, "ada@")
	require.NotContains(t, log, "in its place")
	require.Contains(t, log, "ingest.record_refused")
	g.noSecretIn(t, log)
}

// A server scores a trace before it is stored, and the spans that come then are dated earlier. The comment ends with
// them, whichever of the two is written first.
func TestScores_CommentBeforeItsTrace_EndsWithTheContent(t *testing.T) {
	g := takeFrom(t)
	server := g.issuer.Key(t, "saga.ingest")
	give := func(trace string) {
		t.Helper()
		status, body := g.post(server, "/saga/v1/scores", m{"scores": []m{{"trace": trace, "name": trace, "value": 1, "comment": "good"}}})
		require.Equal(t, 201, status, body)
	}
	send := func(trace string, days int) {
		t.Helper()
		status, body := g.post(server, "/saga/v1/spans", m{"spans": []m{{"trace": trace, "span": "a", "kind": "tool", "name": "of " + trace,
			"at": time.Now().AddDate(0, 0, -days).UTC().Format(time.RFC3339Nano), "ms": 1, "status": "ok", "input": "text"}}})
		require.Equal(t, 202, status, body)
		g.written("of " + trace)
	}
	for _, trace := range []string{"month", "over", "never"} {
		give(trace)
	}
	send("month", 30)
	send("over", 100)
	send("before", 30)
	give("before")
	require.Equal(t, []string{"before good 1", "month good 1", "never good 0", "over good 1"}, g.one(t, "SELECT concat(s.name, ' ', s.comment, ' ',"+
		" toString(s.comment_until = e.ends)) FROM (SELECT * FROM {saga}.score FINAL) AS s LEFT JOIN (SELECT trace, max(content_until) AS ends"+
		" FROM {saga}.span GROUP BY trace) AS e ON s.trace = e.trace ORDER BY s.name"))
	// The other order at the same moment: the spans were stored after the route had looked and before it wrote.
	late := chq.NewScore{ID: "scr_late", Trace: "month", Name: "late", Number: 2, Source: "api", Author: "key_s", Comment: "good",
		At: time.Now(), CommentUntil: time.Now().AddDate(0, 0, 90), CommentMost: time.Now().AddDate(0, 0, 90)}
	spans := chq.Spans{Conn: g.trace.Conn, In: here}
	require.NoError(t, spans.Scores(t.Context(), g.stack.Tenant, []chq.NewScore{late}))
	for range 2 {
		require.NoError(t, spans.EndComments(t.Context(), g.stack.Tenant, []string{"month", "nowhere"}))
	}
	require.Equal(t, []string{"2 key_s good 1"}, g.one(t, "SELECT concat(toString(value_number), ' ', author, ' ', comment, ' ', toString(comment_until ="+
		" (SELECT max(content_until) FROM {saga}.span WHERE trace = 'month'))) FROM {saga}.score FINAL WHERE name = 'late'"))
	g.stop()
}

func TestOwners_AndWriters_OfTheStore(t *testing.T) {
	r := queryService(t)
	row := func(trace, id, user, key, owner string, written time.Duration) chq.Row {
		v := r.span(trace, id, time.Hour, func(s *domain.Span) { s.User, s.Key = user, key })
		v.Owner, v.WrittenAt = owner, r.now.Add(written)
		return v
	}
	ended := row("ended", "a", "usr_a", "", "u:usr_a", 0)
	ended.RowUntil = r.now.Add(time.Minute)
	foreign := row("one", "c", "usr_c", "", "u:usr_c", -time.Hour)
	foreign.Tenant = "tnt_other"
	// The rows of "old" name no owner: the one that was written first counts, whatever time its span gives.
	early := row("old", "b", "usr_b", "", "", 0)
	early.At = r.now.Add(-9 * time.Hour)
	// Two owners in one trace, as after a loss of the cache: the first that was written has it, in the lists too.
	second := row("split", "b", "usr_b", "", "u:usr_b", 0)
	second.At = r.now.Add(-9 * time.Hour)
	r.write(t, second, row("split", "a", "usr_a", "", "u:usr_a", -time.Minute), row("one", "a", "usr_a", "", "u:usr_a", 0), row("one", "b", "", "key_s", "u:usr_a", -time.Minute), ended, foreign,
		early, row("old", "a", "", "key_o", "", -time.Minute), row("served", "a", "usr_a", "key_s", "k:key_s", 0))
	spans := chq.Spans{Conn: r.s.trace.Conn, In: here}
	got, err := spans.Owners(t.Context(), r.s.stack.Tenant, []string{"one", "old", "ended", "served", "split", "none", "o'brien"})
	require.NoError(t, err)
	owners := map[string]string{}
	for trace, o := range got {
		owners[trace] = o.Owner
	}
	require.Equal(t, map[string]string{"one": "u:usr_a", "old": "k:key_o", "ended": "u:usr_a", "served": "k:key_s", "split": "u:usr_a"}, owners)
	require.Equal(t, []string{"usr_a"}, r.s.one(t, "SELECT user FROM {saga}.trace FINAL WHERE trace = 'split'"))
	require.WithinDuration(t, r.now.Add(24*time.Hour), got["one"].ContentUntil, time.Second)
	require.WithinDuration(t, ended.RowUntil, got["ended"].RowUntil, time.Second)
	writers, err := spans.Writers(t.Context(), r.s.stack.Tenant, []string{"one"}, []string{"a", "b", "c"})
	require.NoError(t, err)
	require.Equal(t, map[[2]string]chq.SpanWriter{{"one", "a"}: {Source: "huginn", User: "usr_a"},
		{"one", "b"}: {Source: "huginn", Key: "key_s"}}, writers)
}

// Two copies on the real stores meet the first spans of many traces at the same moment.
func TestIngest_FirstSpansOnTwoCopies_OneOwner(t *testing.T) {
	p := ingesting(t)
	batch := func(user string) []*queue.Delivery {
		var list []m
		for i := range 200 {
			trace := "tr" + strconv.Itoa(i)
			list = append(list, record(trace, "cal_"+user+strconv.Itoa(i), m{"user": user, "source": "huginn", "kind": "call"}),
				record(trace, "same", m{"key": "key_" + user, "source": "api", "kind": "tool"}))
		}
		return deliveries(t, list...)
	}
	start, failed := make(chan struct{}), make(chan error, 2)
	for _, user := range []string{"alice", "bob"} {
		w, b := p.writer(chq.Spans{Conn: p.trace.Conn, In: here}), batch(user)
		go func() { <-start; failed <- w.Write(t.Context(), b) }()
	}
	close(start)
	require.NoError(t, <-failed)
	require.NoError(t, <-failed)
	require.Equal(t, []string{"200 1 1 1"}, p.one(t, "SELECT concat(toString(count()), ' ', toString(max(owners)), ' ',"+
		" toString(max(users)), ' ', toString(max(writers))) FROM (SELECT trace, uniqExact(owner) AS owners,"+
		" uniqExactIf(user, user != '') AS users, uniqExactIf(key, span = 'same') AS writers FROM {saga}.span"+
		" WHERE NOT startsWith(trace, 'own_') GROUP BY trace)"))
	require.Equal(t, []string{"0"}, p.one(t, "SELECT toString(countIf(user != '' AND owner != concat('u:', user))) FROM {saga}.span"))
	// Every call is on record, that of who was second too.
	require.Equal(t, []string{"400 200"}, p.one(t, "SELECT concat(toString(uniqExact(trace, user)), ' ',"+
		" toString(uniqExactIf(trace, NOT startsWith(trace, 'own_')))) FROM {saga}.span WHERE kind = 'call'"))
	// Afterwards nothing changes it.
	w := p.writer(chq.Spans{Conn: p.trace.Conn, In: here})
	before := p.one(t, "SELECT DISTINCT concat(trace, owner) FROM {saga}.span ORDER BY trace")
	require.NoError(t, w.Write(t.Context(), append(batch("bob"), batch("alice")...)))
	require.Equal(t, before, p.one(t, "SELECT DISTINCT concat(trace, owner) FROM {saga}.span ORDER BY trace"))
}

func TestRoom_CountsInTheCache(t *testing.T) {
	s := prepare(t)
	room := ingest.NewRoom(s.store, clock.System{}, nil)
	key := cache.Key("saga", "bytes", "test", s.stack.Tenant)
	for i, n := range []int64{5, 5, 7} {
		sum, err := room.Add(t.Context(), key, n)
		require.NoError(t, err)
		require.Equal(t, []int64{5, 10, 17}[i], sum)
	}
	life, err := s.store.Run(t.Context(), cache.NewScript("return redis.call('PTTL', KEYS[1])"), []string{key})
	require.NoError(t, err)
	require.Positive(t, life)
	require.LessOrEqual(t, life, (2 * time.Minute).Milliseconds())
}

func TestScores_EndedCommentIsNotShown(t *testing.T) {
	r := queryService(t)
	r.write(t, r.span("tr", "a", time.Hour, nil))
	score := func(id, comment string, until time.Time) chq.NewScore {
		return chq.NewScore{ID: id, Trace: "tr", Name: id, Number: 1, Source: "api", Comment: comment, At: r.now.AddDate(0, 0, -2),
			CommentUntil: until, CommentMost: until}
	}
	require.NoError(t, chq.Spans{Conn: r.s.trace.Conn, In: here}.Scores(t.Context(), r.s.stack.Tenant, []chq.NewScore{
		score("live", "still here", r.now.Add(time.Hour)), score("over", "gone by now", r.now.Add(2*time.Second))}))
	// The reader's clock is past the end; the store may not have removed it yet.
	r.reader.Clock = testkit.Clock(r.now.Add(time.Minute))
	tree, err := r.reader.Trace(t.Context(), "tr", "", true)
	require.NoError(t, err)
	comments := map[string]string{}
	for _, s := range tree.Scores {
		comments[s.Name] = *s.Comment
	}
	require.Equal(t, map[string]string{"live": "still here", "over": ""}, comments)
	// The store removes it by itself when it merges.
	require.Eventually(t, func() bool {
		require.NoError(t, r.s.trace.Exec(t.Context(), "OPTIMIZE TABLE {saga}.score FINAL"))
		return r.s.one(t, "SELECT arrayStringConcat(groupArray(comment), '|') FROM {saga}.score")[0] == "still here|"
	}, 30*time.Second, 200*time.Millisecond)
}

func TestScoreConfig_HeldAgainstAChange(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	c := &store.ScoreConfigs{DB: s.db, Tenant: s.stack.Tenant}
	_, err := s.db.Exec(t.Context(), rq.Stmt{SQL: "INSERT INTO saga_score_config (id, name, type, min, tenant_id, created_at, updated_at)" +
		" VALUES ('scc_a', 'quality', 'number', 1, ?, 1, 1)", Args: []any{s.stack.Tenant}})
	require.NoError(t, err)
	find := func(ids, names []string) store.ScoreConfig {
		t.Helper()
		list, err := c.Find(t.Context(), ids, names)
		require.NoError(t, err)
		require.Len(t, list, 1)
		return list[0]
	}
	was := find([]string{"scc_a"}, nil)
	require.Equal(t, 1.0, *was.Min)
	require.Nil(t, was.Max)
	require.False(t, was.Scored)
	// The change comes first: the score that was judged by the old form is not taken.
	_, err = s.db.Exec(t.Context(), rq.Stmt{SQL: "UPDATE saga_score_config SET max = 3, version = version + 1 WHERE id = 'scc_a'"})
	require.NoError(t, err)
	held, err := c.Hold(t.Context(), was)
	require.NoError(t, err)
	require.False(t, held)
	is := find(nil, []string{"quality"})
	require.Equal(t, 3.0, *is.Max)
	for range 2 {
		held, err = c.Hold(t.Context(), is)
		require.NoError(t, err)
		require.True(t, held)
	}
	require.True(t, find([]string{"scc_a"}, nil).Scored)
	other := &store.ScoreConfigs{DB: s.db, Tenant: "tnt_other"}
	list, err := other.Find(t.Context(), []string{"scc_a"}, nil)
	require.NoError(t, err)
	require.Empty(t, list)
}
