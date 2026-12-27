//go:build integration

package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/ingest"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

// pipeline is a writer on a stream, a consumer and subjects of this test alone.
type pipeline struct {
	*setup
	q                               *queue.Conn
	js                              jetstream.JetStream
	stream, subject, consumer, live string
	published                       uint64
}

func ingesting(t *testing.T) *pipeline {
	t.Helper()
	s := prepare(t)
	s.migrate(t)
	q, err := queue.Open(s.stack.Var("ODIN_QUEUE_URL"), s.stack.Tenant)
	require.NoError(t, err)
	t.Cleanup(q.Close)
	nc, err := nats.Connect(s.stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	name := "s2" + strings.ToLower(s.stack.Tenant[len(s.stack.Tenant)-10:])
	p := &pipeline{setup: s, q: q, js: js, stream: name, subject: "odin.cmd." + name + ".trace", consumer: "saga-" + name,
		live: "odin.live." + name + ".spans"}
	_, err = js.CreateStream(t.Context(), jetstream.StreamConfig{Name: p.stream, Subjects: []string{p.subject}, MaxAge: time.Hour,
		Retention: jetstream.WorkQueuePolicy})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, js.DeleteStream(context.Background(), p.stream)) })
	return p
}

func (p *pipeline) writer(store ingest.Store) *ingest.Writer {
	return &ingest.Writer{Tenant: p.stack.Tenant, Store: store, Live: p.q, LiveSubject: p.live, Clock: clock.System{}, Cache: p.store,
		Most: ingest.MaxTraceSpans, Days: func() (int, int) { return 90, 400 },
		Capture: func() ingest.Capture { return ingest.Capture{} }}
}

type m = map[string]any

// record is a span as a program's route sends it.
func record(trace, span string, more m) m {
	out := m{"trace": trace, "span": span, "parent": "root", "kind": "tool", "source": "api", "name": "child",
		"at": time.Now().UTC().Format(time.RFC3339), "ms": 10, "status": "ok", "usage": m{"input_token": 2, "output_token": 3},
		"credits": 5}
	for k, v := range more {
		out[k] = v
	}
	return out
}

// measured makes a record a call of Huginn. Only the tokens and the credits of those are in the totals of a trace.
var measured = m{"kind": "call", "source": "huginn"}

func (p *pipeline) publish(t *testing.T, data any) {
	t.Helper()
	require.NoError(t, p.q.Publish(t.Context(), p.subject, queue.Actor{}, data))
	p.published++
}

type handler = func(context.Context, []*queue.Delivery) error

// start runs a copy of the writer until the returned function is called.
func (p *pipeline) start(t *testing.T, w *ingest.Writer, h handler, most int) (stop func()) {
	t.Helper()
	if h == nil {
		h = w.Write
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	o := w.Options(nil, 50*time.Millisecond)
	if most > 0 {
		o.Max = most
	}
	go func() {
		defer close(done)
		_ = p.q.ConsumeBatch(ctx, p.stream, p.consumer, []string{p.subject}, o, h)
	}()
	stop = sync.OnceFunc(func() { cancel(); <-done })
	t.Cleanup(stop)
	return stop
}

// drained waits until everything published was given to the writer and acknowledged or ended.
func (p *pipeline) drained(t *testing.T) {
	t.Helper()
	for {
		w, err := p.q.Waiting(t.Context(), p.stream, p.consumer, p.subject)
		if err == nil && w.Oldest.IsZero() && w.Delivered >= p.published {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// totals is what is stored: spans, and of the trace's row its spans, errors, tokens, credits and root.
func (p *pipeline) totals(t *testing.T, trace string) string {
	t.Helper()
	got := p.one(t, "SELECT concat(toString((SELECT count() FROM {saga}.span FINAL WHERE trace = '"+trace+"')), ' ', "+
		"toString(spans), ' ', toString(errors), ' ', toString(input_token), ' ', toString(output_token), ' ', toString(credits), "+
		"' ', root_name) FROM {saga}.trace FINAL WHERE trace = '"+trace+"'")
	require.Len(t, got, 1)
	return got[0]
}

func deliveries(t *testing.T, records ...m) []*queue.Delivery {
	t.Helper()
	var out []*queue.Delivery
	for _, r := range records {
		b, err := json.Marshal(r)
		require.NoError(t, err)
		out = append(out, &queue.Delivery{Message: queue.Message{Data: b}})
	}
	return out
}

func TestIngest_MessageTwice_OneRow(t *testing.T) {
	p := ingesting(t)
	r := record("tr", "a", measured)
	p.publish(t, r)
	p.publish(t, r)
	p.start(t, p.writer(chq.Spans{Conn: p.trace.Conn, In: here}), nil, 0)
	p.drained(t)
	p.publish(t, r)
	p.drained(t)
	require.Equal(t, "1 1 0 2 3 5 child", p.totals(t, "tr"))
}

func TestTraceRow_SumsAndRoot(t *testing.T) {
	p := ingesting(t)
	w := p.writer(chq.Spans{Conn: p.trace.Conn, In: here})
	start := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	at := func(s int) string { return start.Add(time.Duration(s) * time.Second).Format(time.RFC3339) }
	// The children arrive first, the root last.
	require.NoError(t, w.Write(t.Context(), deliveries(t,
		record("tr", "b", m{"at": at(2), "status": "error", "user": "usr_root"}))))
	require.Equal(t, "1 1 1 0 0 0 child", p.totals(t, "tr"))
	require.NoError(t, w.Write(t.Context(), deliveries(t, record("tr", "a", m{"at": at(1), "name": "first child"}))))
	require.Equal(t, "2 2 1 0 0 0 first child", p.totals(t, "tr"))
	require.NoError(t, w.Write(t.Context(), deliveries(t, record("tr", "root", m{"parent": "", "at": at(3), "name": "the root",
		"kind": "call", "source": "huginn", "user": "usr_root", "model": "m1", "provider": "p1", "session": "se", "ms": 1000,
		"tags": m{"env": "test"}}))))
	require.Equal(t, "3 3 1 2 3 5 the root", p.totals(t, "tr"))
	require.Equal(t, []string{"call usr_root se 1 3000 ['child','first child','the root'] ['m1'] ['p1'] {'env':'test'}"},
		p.one(t, `SELECT concat(root_kind, ' ', user, ' ', session, ' ', toString(calls), ' ', toString(ms), ' ',
			toString(names), ' ', toString(models), ' ', toString(providers), ' ', toString(tags)) FROM {saga}.trace FINAL`))
}

// An instrumented program reports the call that Huginn has measured, and its agent the sum of all. Neither is counted
// again: what a program reports stays on its own span.
func TestTraceRow_CountsOnlyWhatHuginnMeasured(t *testing.T) {
	p := ingesting(t)
	w := p.writer(chq.Spans{Conn: p.trace.Conn, In: here})
	require.NoError(t, w.Write(t.Context(), deliveries(t, record("tr", "gateway", measured),
		record("tr", "library", m{"kind": "custom", "source": "otlp"}), record("tr", "agent", m{"kind": "agent", "source": "otlp", "parent": ""}),
		record("around", "a", m{"kind": "custom", "source": "otlp"}))))
	require.Equal(t, "3 3 0 2 3 5 child", p.totals(t, "tr"))
	require.Equal(t, "1 1 0 0 0 0 child", p.totals(t, "around"))
	require.Equal(t, []string{"2 3", "2 3", "2 3", "2 3"},
		p.one(t, "SELECT concat(toString(input_token), ' ', toString(output_token)) FROM {saga}.span FINAL"))
}

func TestTraceRow_RepeatDoesNotDoubleCount(t *testing.T) {
	p := ingesting(t)
	w := p.writer(chq.Spans{Conn: p.trace.Conn, In: here})
	a, b := record("tr", "a", measured), record("tr", "b", measured)
	for _, batch := range [][]m{{a, a}, {a, b}, {b}} {
		require.NoError(t, w.Write(t.Context(), deliveries(t, batch...)))
	}
	require.Equal(t, "2 2 0 4 6 10 child", p.totals(t, "tr"))
}

// A copy that read fewer spans and writes its row late does not win, also when the clock of the copy that wrote
// the last span is behind.
func TestTraceRow_OlderViewNeverWins(t *testing.T) {
	p := ingesting(t)
	w := p.writer(chq.Spans{Conn: p.trace.Conn, In: here})
	behind := at(time.Now().Add(-time.Minute))
	require.NoError(t, w.Write(t.Context(), deliveries(t, record("tr", "a", nil))))
	require.NoError(t, p.trace.Exec(t.Context(), "CREATE TABLE {saga}.s2_older AS {saga}.trace"))
	require.NoError(t, p.trace.Exec(t.Context(), "INSERT INTO {saga}.s2_older SELECT * FROM {saga}.trace FINAL"))
	w.Clock = &behind
	require.NoError(t, w.Write(t.Context(), deliveries(t, record("tr", "b", nil))))
	require.NoError(t, p.trace.Exec(t.Context(), "INSERT INTO {saga}.trace SELECT * FROM {saga}.s2_older"))
	require.Equal(t, "2 2 0 0 0 0 child", p.totals(t, "tr"))
}

type at time.Time

func (c *at) Now() time.Time { return time.Time(*c) }

func TestIngest_10000_InBatches(t *testing.T) {
	p := ingesting(t)
	for i := range 10_000 {
		p.publish(t, record("big", "s"+strconv.Itoa(i), nil))
	}
	store := chq.Spans{Conn: p.trace.Conn, In: here}
	w := p.writer(store)
	var batches []int
	stop := p.start(t, w, func(ctx context.Context, batch []*queue.Delivery) error {
		batches = append(batches, len(batch))
		return w.Write(ctx, batch)
	}, 0)
	p.drained(t)
	stop()
	require.GreaterOrEqual(t, len(batches), 5)
	for _, n := range batches {
		require.LessOrEqual(t, n, 2000)
	}
	require.Equal(t, "10000 10000 0 0 0 0 child", p.totals(t, "big"))
	began := time.Now()
	require.NoError(t, store.Traces(t.Context(), p.stack.Tenant, []string{"big"}))
	t.Logf("the row of a trace of 10,000 spans took %s; batches %v", time.Since(began), batches)

	// The trace is full: a new span is refused, one that is stored still passes.
	next := deliveries(t, record("big", "one-more", nil), record("big", "s1", nil), record("small", "a", nil))
	require.NoError(t, w.Write(t.Context(), next))
	require.Equal(t, "10000 10000 0 0 0 0 child", p.totals(t, "big"))
	require.Equal(t, "1 1 0 0 0 0 child", p.totals(t, "small"))
}

// relay stands between the writer and the store, so that the store can be cut off without being touched.
type relay struct {
	to    string
	l     net.Listener
	down  atomic.Bool
	mu    sync.Mutex
	conns []net.Conn
}

func newRelay(t *testing.T, to string) *relay {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	r := &relay{to: to, l: l}
	t.Cleanup(func() { _ = l.Close(); r.cut() })
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", r.to)
			if err != nil || r.down.Load() {
				_ = in.Close()
				continue
			}
			r.mu.Lock()
			r.conns = append(r.conns, in, out)
			r.mu.Unlock()
			go func() { _, _ = io.Copy(out, in); _ = out.Close() }()
			go func() { _, _ = io.Copy(in, out); _ = in.Close() }()
		}
	}()
	return r
}

func (r *relay) cut() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range r.conns {
		_ = c.Close()
	}
	r.conns = nil
}

func TestIngest_StoreStopped_NothingLost(t *testing.T) {
	p := ingesting(t)
	r := newRelay(t, p.stack.Var("DEV_TRACE_STORE_NATIVE"))
	conn, err := ch.Open(ch.Config{Address: r.l.Addr().String(), User: p.stack.Var("DEV_TRACE_STORE_USER"),
		Password: p.stack.Var("DEV_TRACE_STORE_PASSWORD")})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	r.down.Store(true)
	for i := range 20 {
		p.publish(t, record("tr", "s"+strconv.Itoa(i), nil))
	}
	w := p.writer(chq.Spans{Conn: conn, In: here})
	failed := make(chan struct{}, 1)
	p.start(t, w, func(ctx context.Context, batch []*queue.Delivery) error {
		err := w.Write(ctx, batch)
		if err != nil {
			select {
			case failed <- struct{}{}:
			default:
			}
		}
		return err
	}, 0)
	<-failed
	<-failed
	require.Empty(t, p.one(t, "SELECT span FROM {saga}.span"))
	waiting, err := p.q.Waiting(t.Context(), p.stream, p.consumer, p.subject)
	require.NoError(t, err)
	require.Equal(t, uint64(1), waiting.OldestSequence)
	r.down.Store(false)
	p.drained(t)
	require.Equal(t, "20 20 0 0 0 0 child", p.totals(t, "tr"))
}

// crashing does a step and then says that it failed, once: what is left is what a crash after the step leaves.
type crashing struct {
	chq.Spans
	p    *pipeline
	step string
	done atomic.Bool
	// left runs when the step has failed and before the batch comes again.
	left func()
}

func (c *crashing) after(step string, err error) error {
	if err == nil && step == c.step && c.done.CompareAndSwap(false, true) {
		c.left()
		return errors.New("crashed after " + step)
	}
	return err
}

func (c *crashing) Insert(ctx context.Context, rows []chq.Row) error {
	return c.after("insert", c.Spans.Insert(ctx, rows))
}

func (c *crashing) Traces(ctx context.Context, tenant string, traces []string) error {
	return c.after("traces", c.Spans.Traces(ctx, tenant, traces))
}

func (c *crashing) EndComments(ctx context.Context, tenant string, traces []string) error {
	if err := c.after("before-comments", nil); err != nil {
		return err
	}
	return c.after("comments", c.Spans.EndComments(ctx, tenant, traces))
}

func (c *crashing) PublishPlain(ctx context.Context, subject string, data any) error {
	return c.after("publish", c.p.q.PublishPlain(ctx, subject, data))
}

func TestIngest_CrashAfterAnyStep_NothingLostNothingTwice(t *testing.T) {
	p := ingesting(t)
	var mu sync.Mutex
	live := map[string]bool{}
	stopLive, err := p.q.SubscribePlain(p.live, func(msg queue.Message) {
		var f m
		if json.Unmarshal(msg.Data, &f) == nil {
			mu.Lock()
			defer mu.Unlock()
			live[f["trace"].(string)+"/"+f["span"].(string)] = true
		}
	})
	require.NoError(t, err)
	defer stopLive()
	// Each trace has a comment that came before it and would outlive its content, which is dated 30 days back.
	now := time.Now().UTC().Truncate(time.Second)
	kept, sent := now.AddDate(0, 0, 90), now.AddDate(0, 0, -30)
	held := sent.AddDate(0, 0, 90)
	for _, at := range []struct {
		step string
		// left is the end of the comment after the crash.
		left time.Time
	}{{"insert", kept}, {"traces", kept}, {"before-comments", kept}, {"comments", held}, {"publish", held}, {"acknowledge", held}} {
		step := at.step
		var left string
		c := &crashing{Spans: chq.Spans{Conn: p.trace.Conn, In: here}, p: p, step: step}
		ends := func() string {
			return p.one(t, "SELECT concat(comment, ' ', toString(toUnixTimestamp(comment_until))) FROM {saga}.score FINAL WHERE trace = '"+step+"'")[0]
		}
		c.left = func() { left = ends() }
		require.NoError(t, c.Scores(t.Context(), p.stack.Tenant, []chq.NewScore{{ID: "scr_" + step, Trace: step, Name: "n", Number: 1,
			Source: "api", Author: "key_s", Comment: "good", At: now, CommentUntil: kept, CommentMost: kept}}))
		w := p.writer(c)
		w.Live = c
		for i := range 3 {
			p.publish(t, record(step, "s"+strconv.Itoa(i), m{"at": sent.Format(time.RFC3339)}))
		}
		stop := p.start(t, w, func(ctx context.Context, batch []*queue.Delivery) error {
			return c.after("acknowledge", w.Write(ctx, batch))
		}, 0)
		p.drained(t)
		stop()
		require.True(t, c.done.Load(), step)
		require.Equal(t, "3 3 0 0 0 0 child", p.totals(t, step), step)
		require.Equal(t, "good "+unix(at.left), left, step)
		require.Equal(t, "good "+unix(held), ends(), step)
	}
	require.NoError(t, p.q.PublishPlain(t.Context(), p.live, m{"trace": "the", "span": "end"}))
	for {
		mu.Lock()
		n, ended := len(live), live["the/end"]
		mu.Unlock()
		if ended {
			require.Equal(t, 19, n, "the facts of every span were published")
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestIngest_TwoCopies_OutOfOrder(t *testing.T) {
	p := ingesting(t)
	for i := range 60 {
		p.publish(t, record("tr"+strconv.Itoa(i%3), "s"+strconv.Itoa(i), measured))
	}
	for i := range 3 {
		p.publish(t, record("tr"+strconv.Itoa(i), "root", m{"parent": "", "name": "root"}))
	}
	for range 2 {
		p.start(t, p.writer(chq.Spans{Conn: p.trace.Conn, In: here}), nil, 4)
	}
	p.drained(t)
	for i := range 3 {
		require.Equal(t, "21 21 0 40 60 100 root", p.totals(t, "tr"+strconv.Itoa(i)))
	}
}

func TestBadRecord_DroppedAndCounted(t *testing.T) {
	p := ingesting(t)
	var log bytes.Buffer
	var mu sync.Mutex
	logx.Setup(writerFunc(func(b []byte) (int, error) { mu.Lock(); defer mu.Unlock(); return log.Write(b) }), "", true)
	t.Cleanup(func() { logx.Setup(os.Stdout, "", false) })

	const text = "do-not-log-this"
	deep := json.RawMessage(strings.Repeat("[", 9000) + strings.Repeat("]", 9000))
	many := m{}
	for i := range 20_000 {
		many["k"+strconv.Itoa(i)] = text
	}
	bad := []any{
		record("bad", "a", m{"name": text + strings.Repeat("x", 200)}),
		record("bad", "b", m{"tags": many}),
		record("bad", "c", m{"tenant": "tnt_" + text}),
		record("bad", "d", m{"tries": deep}),
		record("bad", "e", m{"at": "2200-01-01T00:00:00Z"}),
		record("bad", "f"+text+"'", nil),
		record("bad", "g", m{"usage": text}),
		record("bad", "h", m{"meta": m{"a": strings.Repeat("y", 900_000)}}),
		[]string{text},
	}
	for i, r := range bad {
		p.publish(t, r)
		p.publish(t, record("good", "s"+strconv.Itoa(i), m{"meta": m{"q": `'); DROP TABLE {saga}.span; --`}, "name": "it's ?"}))
	}
	w := p.writer(chq.Spans{Conn: p.trace.Conn, In: here})
	stop := p.start(t, w, nil, 0)
	p.drained(t)
	stop()
	require.EqualValues(t, len(bad), w.Refused.Load())
	require.Equal(t, "9 9 0 0 0 0 it's ?", p.totals(t, "good"))
	require.Equal(t, []string{"0"}, p.one(t, "SELECT toString(count()) FROM {saga}.span WHERE trace = 'bad'"))
	require.Contains(t, log.String(), "ingest.record_refused")
	require.NotContains(t, log.String(), text)
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(b []byte) (int, error) { return f(b) }

// ours removes, at the end, the message just published to the shared stream, if it is still there. A stream of
// commands has removed it already when the writer has acknowledged it.
func ours(t *testing.T, s *setup, js jetstream.JetStream) {
	t.Helper()
	stream, err := js.Stream(t.Context(), ingest.Stream)
	require.NoError(t, err)
	last, err := stream.GetLastMsgForSubject(t.Context(), ingest.Subject)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return
	}
	require.NoError(t, err)
	if !strings.Contains(string(last.Data), s.stack.Tenant) {
		return
	}
	t.Cleanup(func() {
		ctx := context.Background()
		if _, err := stream.GetMsg(ctx, last.Sequence); errors.Is(err, jetstream.ErrMsgNotFound) {
			return
		}
		require.NoError(t, stream.DeleteMsg(ctx, last.Sequence))
	})
}

// The running service, with the level content set: content is stored masked, with a row for its file, and is in
// no live message.
func TestIngest_RunningService_StoresContentMasked(t *testing.T) {
	s := prepare(t)
	s.more, s.objects = map[string]any{"saga.capture": "content"}, true
	s.writeSettings(t, s.stack.Var("DEV_TRACE_STORE_NATIVE"))
	nc, err := nats.Connect(s.stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	s.migrate(t)
	_, err = (&store.Masks{DB: s.db, Tenant: s.stack.Tenant, Clock: clock.System{}}).Create(t.Context(),
		store.Mask{Detector: "email", Config: "{}", Enabled: true})
	require.NoError(t, err)
	blob := s.stack.Blob("saga")
	file := []byte("OggS made up sound " + s.stack.Tenant)
	sum := sha256.Sum256(file)
	sha := hex.EncodeToString(sum[:])
	require.NoError(t, blob.Put(t.Context(), "media/"+sha, bytes.NewReader(file), int64(len(file))))
	t.Cleanup(func() { require.NoError(t, blob.Delete(context.Background(), "media/"+sha)) })
	q, err := queue.Open(s.stack.Var("ODIN_QUEUE_URL"), s.stack.Tenant)
	require.NoError(t, err)
	t.Cleanup(q.Close)
	published := make(chan string, 8)
	stopLive, err := q.SubscribePlain(ingest.Live, func(msg queue.Message) { published <- string(msg.Data) })
	require.NoError(t, err)
	defer stopLive()

	cmd := exec.CommandContext(t.Context(), s.program, "ingest")
	cmd.Env = append(s.env, "ODIN_HTTP_ADDR="+freeAddress(t), "ODIN_INTERNAL_ADDR="+freeAddress(t))
	var log bytes.Buffer
	cmd.Stdout, cmd.Stderr = &log, &log
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill() })

	require.NoError(t, q.Publish(t.Context(), ingest.Subject, queue.Actor{}, record("tr", "a", m{"input": "hidden-input ada@example.test",
		"output": "hidden-output", "media": []string{"odin-media://" + sha + "/audio/ogg"}, "cut": []string{}})))
	ours(t, s, js)
	facts := <-published
	require.NotContains(t, facts, "hidden")
	for _, field := range []string{`"input"`, `"output"`, `"media"`, `"cut"`} {
		require.NotContains(t, facts, field)
	}
	require.Contains(t, facts, `"trace":"tr"`)
	require.Equal(t, []string{"hidden-input [email]|hidden-output|content"},
		s.one(t, "SELECT concat(input, '|', output, '|', level) FROM {saga}.span"))
	require.Equal(t, []string{sha + " audio/ogg"}, s.one(t, "SELECT concat(sha, ' ', type) FROM {saga}.media"))

	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	require.NoError(t, cmd.Wait(), log.String())
	require.NotContains(t, log.String(), "hidden")
	require.NotContains(t, log.String(), "ada@")
	s.noSecretIn(t, log.String())
}
