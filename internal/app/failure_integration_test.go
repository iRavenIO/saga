//go:build integration

// What Saga does while something it needs is away, as far as no other test shows it. ClickHouse is stopped with a relay
// and the cache is emptied by giving a copy an empty one: nothing of the stack is touched.
package app

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"

	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/evals"
	"github.com/iRavenIO/saga/internal/ingest"
)

// Row "ClickHouse is down": reading answers 503 store_unavailable, and says nothing of where the store is.
func TestFail_StoreStopped_ReadingSays503(t *testing.T) {
	r := queryService(t)
	r.write(t, r.span("tr", "s", time.Minute, nil))
	to := newRelay(t, r.s.stack.Var("DEV_TRACE_STORE_NATIVE"))
	conn, err := ch.Open(ch.Config{Address: to.l.Addr().String(), User: r.s.stack.Var("DEV_TRACE_STORE_USER"),
		Password: r.s.stack.Var("DEV_TRACE_STORE_PASSWORD")})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	r.reader.Conn = func(context.Context) (chq.Querier, error) { return conn, nil }
	paths := []string{"/saga/v1/traces", "/saga/v1/traces/tr", "/saga/v1/sessions", "/saga/v1/overview"}
	for _, path := range paths {
		status, body := r.get(t, r.dev, path)
		require.Equal(t, 200, status, "%s %s", path, body)
	}
	to.down.Store(true)
	to.cut()
	for _, path := range paths {
		status, body := r.get(t, r.dev, path)
		require.Equal(t, 503, status, "%s %s", path, body)
		require.Contains(t, body, `"store_unavailable"`, path)
		require.NotContains(t, body, to.l.Addr().String(), path)
	}
	to.down.Store(false)
	for _, path := range paths {
		status, body := r.get(t, r.dev, path)
		require.Equal(t, 200, status, "%s %s", path, body)
	}
}

// look reads the alerts that one look of the alerter publishes, with their data.
func look(t *testing.T, a *ingest.Alerter, out *testkit.FakeQueue) map[string]map[string]any {
	t.Helper()
	before := len(out.Sent(""))
	require.NoError(t, a.Check(t.Context()))
	told := map[string]map[string]any{}
	for _, s := range out.Sent("")[before:] {
		var in struct {
			Key  string         `json:"key"`
			Data map[string]any `json:"data"`
		}
		require.NoError(t, json.Unmarshal(s.Data, &in))
		told[strings.TrimPrefix(s.Subject, "odin.saga.alert.")+" "+in.Key] = in.Data
	}
	return told
}

func alerter(p *pipeline) (*ingest.Alerter, *testkit.FakeQueue, *testkit.FakeClock) {
	clk := testkit.Clock(time.Now())
	out := testkit.Queue(p.stack.Tenant, clk)
	return &ingest.Alerter{Queue: out, Clock: clk, Read: func(ctx context.Context) (queue.Waiting, error) {
		return p.q.Waiting(ctx, p.stream, p.consumer, p.subject)
	}}, out, clk
}

// stopped is a writer whose way to ClickHouse is a relay that is down, started, and it has failed once.
func stopped(t *testing.T, p *pipeline) (*relay, *ingest.Writer, func()) {
	t.Helper()
	to := newRelay(t, p.stack.Var("DEV_TRACE_STORE_NATIVE"))
	to.down.Store(true)
	conn, err := ch.Open(ch.Config{Address: to.l.Addr().String(), User: p.stack.Var("DEV_TRACE_STORE_USER"),
		Password: p.stack.Var("DEV_TRACE_STORE_PASSWORD")})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	w := p.writer(chq.Spans{Conn: conn, In: here})
	failed := make(chan struct{}, 1)
	stop := p.start(t, w, func(ctx context.Context, batch []*queue.Delivery) error {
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
	return to, w, stop
}

// Row "ClickHouse is down": what waited longer than the queue keeps it is dropped, and the alert says how many.
// The stream of the test keeps a message for seconds where that of the installation keeps it for 24 hours.
func TestFail_StoreStopped_PastTheQueuesKeeping_DroppedAndCounted(t *testing.T) {
	p := ingesting(t)
	for i := range 5 {
		p.publish(t, record("tr", fmt.Sprint("s", i), nil))
	}
	to, _, stop := stopped(t, p)
	a, out, clk := alerter(p)
	a.Kept = 2 * time.Second
	require.Empty(t, look(t, a, out))
	stream, err := p.js.Stream(t.Context(), p.stream)
	require.NoError(t, err)
	cfg := stream.CachedInfo().Config
	cfg.MaxAge, cfg.Duplicates = 2*time.Second, time.Second
	_, err = p.js.UpdateStream(t.Context(), cfg)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		info, err := stream.Info(t.Context(), jetstream.WithSubjectFilter(p.subject))
		return err == nil && info.State.Msgs == 0
	}, 30*time.Second, 100*time.Millisecond)
	stop()
	to.down.Store(false)
	clk.Add(3 * time.Second)
	w, err := p.q.Waiting(t.Context(), p.stream, p.consumer, p.subject)
	require.NoError(t, err)
	t.Logf("the queue after the removal: %+v", w)
	require.Equal(t, map[string]map[string]any{"raised saga.ingest.dropped": {"at_most": 5.0}}, look(t, a, out))
	require.Empty(t, p.one(t, "SELECT span FROM {saga}.span"))
}

// Row "ClickHouse is down": what the queue removed while no writer ran is told at the start, before the writer
// takes what is left.
func TestFail_RemovedBeforeTheStart_ToldBeforeTheWriterTakes(t *testing.T) {
	p := ingesting(t)
	p.publish(t, record("tr", "first", nil))
	stop := p.start(t, p.writer(chq.Spans{Conn: p.trace.Conn, In: here}), nil, 0)
	p.drained(t)
	stop()
	for i := range 5 {
		p.publish(t, record("tr", fmt.Sprint("s", i), nil))
	}
	stream, err := p.js.Stream(t.Context(), p.stream)
	require.NoError(t, err)
	cfg := stream.CachedInfo().Config
	cfg.MaxAge, cfg.Duplicates = 2*time.Second, time.Second
	_, err = p.js.UpdateStream(t.Context(), cfg)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		info, err := stream.Info(t.Context(), jetstream.WithSubjectFilter(p.subject))
		return err == nil && info.State.Msgs == 0
	}, 30*time.Second, 100*time.Millisecond)
	cfg.MaxAge, cfg.Duplicates = time.Hour, time.Minute
	_, err = p.js.UpdateStream(t.Context(), cfg)
	require.NoError(t, err)
	p.publish(t, record("tr", "late", nil))

	a, out, _ := alerter(p)
	w, err := p.q.Waiting(t.Context(), p.stream, p.consumer, p.subject)
	require.NoError(t, err)
	t.Logf("the queue at the start: %+v", w)
	took := false
	a.Start(t.Context(), func() {
		took = true
		require.Len(t, out.Sent("odin.saga.alert.raised"), 1)
		require.Contains(t, string(out.Sent("odin.saga.alert.raised")[0].Data), `"at_most":5`)
	})
	require.True(t, took)
}

// Row "The ingest service is behind": the alert after 5 minutes, and two copies catch up and end it.
func TestFail_Behind_TwoCopiesCatchUp(t *testing.T) {
	p := ingesting(t)
	const spans = 40
	for i := range spans {
		p.publish(t, record("tr", fmt.Sprint("s", i), nil))
	}
	to, w, stop := stopped(t, p)
	a, out, clk := alerter(p)
	require.Empty(t, look(t, a, out))
	clk.Add(5*time.Minute + 2*time.Second)
	told := look(t, a, out)
	require.Contains(t, told, "raised saga.ingest.behind")
	require.GreaterOrEqual(t, told["raised saga.ingest.behind"]["seconds"], 300.0)
	require.Len(t, told, 1)
	stop()
	to.down.Store(false)

	var took [2]atomic.Int64
	for i := range took {
		p.start(t, w, func(ctx context.Context, batch []*queue.Delivery) error {
			took[i].Add(int64(len(batch)))
			time.Sleep(200 * time.Millisecond) // so that one copy does not have all before the other asks
			return w.Write(ctx, batch)
		}, 2)
	}
	p.drained(t)
	require.Positive(t, took[0].Load())
	require.Positive(t, took[1].Load())
	// The trace's row counts tokens and credits of calls only, and these are steps of a program.
	require.Equal(t, fmt.Sprintf("%d %d 0 0 0 0 child", spans, spans), p.totals(t, "tr"))
	require.Equal(t, [][2]string{{fmt.Sprint(spans), fmt.Sprint(5 * spans)}},
		p.rows(t, "SELECT toString(uniqExact(span)), toString(sum(credits)) FROM {saga}.span FINAL WHERE trace = 'tr'"))
	require.Equal(t, map[string]map[string]any{"cleared saga.ingest.behind": {}}, look(t, a, out))
}

// Row "The cache is emptied": published prompts are written again by the work of each minute.
func TestFail_CacheEmptied_PromptsRewritten(t *testing.T) {
	require.LessOrEqual(t, evals.Every, 60*time.Second)
	e := evalsOn(t)
	at := "/saga/v1/admin/prompts"
	program := e.reading.issuer.Key(t, "saga.prompts.read")
	e.ask(t, e.dev, "POST", at, `{"name":"greet","kind":"text"}`, 201)
	e.ask(t, e.dev, "POST", at+"/greet/versions", `{"body":"Hello"}`, 201)
	e.ask(t, e.dev, "PUT", at+"/greet/labels/production", `{"version":1}`, 200)

	empty := testkit.Cache(e.clock)
	e.h.Cache, e.queries.Published = empty, empty
	key := domain.PromptKey("greet", "production")
	_, there, err := empty.Get(t.Context(), key)
	require.NoError(t, err)
	require.False(t, there)
	e.h.Minute(t.Context())
	require.Eventually(t, func() bool {
		_, there, err := empty.Get(context.Background(), key)
		return err == nil && there
	}, 10*time.Second, 50*time.Millisecond)
	status, body := e.do(t, program, "GET", "/saga/v1/prompts/greet", "")
	require.Equal(t, 200, status, body)
	require.Contains(t, body, "Hello")
}

// Row "The cache is emptied": share links go on.
func TestFail_CacheEmptied_ShareLinkGoesOn(t *testing.T) {
	s := links(t)
	s.talk(t, "tr", nil)
	l := s.share(t, s.dev, "tr", `{}`)
	require.Contains(t, s.opened(t, l), "the question")
	s.queries.Opened = testkit.Cache(s.links)
	require.Contains(t, s.opened(t, l), "the question")
}

// Row "saga.evals.key is unset, refused or at its ceiling": experiments and judges stop, everything else works.
func TestFail_EvalsKey_ExperimentsAndJudgesStop_TheRestWorks(t *testing.T) {
	e := evalsOn(t)
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[{"input":"a"},{"input":"b"}]}`, 201)
	config := e.config(t, "quality")
	at := "/saga/v1/experiments"
	experiment := func(name string) string {
		return e.make(t, at, `{"name":"`+name+`","dataset":"`+set+`","target":{"name":"fast"}}`)
	}
	good := e.answer.Load()
	// chatted writes three calls that a judge made now has to score.
	chatted := func(name string) {
		e.now = e.clock.Now()
		e.chats(t, 3, func(i int, s *domain.Span) { s.Trace = fmt.Sprintf("%s%03d", name, i) })
		e.clock.Add(time.Hour)
	}

	works := func(name string) {
		t.Helper()
		for _, path := range []string{"/saga/v1/traces", "/saga/v1/traces/" + name + "000"} {
			status, body := e.get(t, e.dev, path)
			require.Equal(t, 200, status, "%s %s", path, body)
		}
		e.ask(t, e.dev, "GET", "/saga/v1/datasets/"+set, "", 200)
		e.ask(t, e.dev, "POST", "/saga/v1/admin/prompts", `{"name":"`+name+`","kind":"text"}`, 201)
	}
	for _, c := range []struct {
		name          string
		make          func()
		asks          bool // whether the gateway is asked before it is known
		state, reason string
	}{
		{"unset", func() { e.keyOff.Store(true) }, false, "failed", "evals_key_missing"},
		{"refused", func() { e.refuse(401, "invalid_credentials", nil) }, true, "failed", "evals_key_missing"},
		{"ceiling", func() { e.refuse(429, "ceiling_reached", m{"resets_at": e.clock.Now().Add(time.Hour)}) }, true, "stopped", ""},
	} {
		e.keyOff.Store(false)
		e.answer.Store(good)
		id := experiment(c.name)
		judge := e.judge(t, config, `,"enabled":true`)
		chatted(c.name)
		c.make()
		asked := e.calls.Load()
		j, err := e.h.Judges.Get(t.Context(), judge)
		require.NoError(t, err)
		// A refused key ends the round with its reason, which the service logs; an unset one and a ceiling end it
		// without an error.
		if err := e.h.JudgeRound(t.Context(), j); c.name == "refused" {
			require.True(t, errs.Is(err, "evals_key_missing"), "%v", err)
		} else {
			require.NoError(t, err, c.name)
		}
		require.Equal(t, c.asks, e.calls.Load() > asked, "%s: the judge", c.name)
		asked = e.calls.Load()
		require.NoError(t, e.h.RunExperiment(t.Context(), id))
		require.Equal(t, c.asks, e.calls.Load() > asked, "%s: the experiment", c.name)
		require.Empty(t, e.scores(t), "%s: no score of the judge", c.name)
		x := e.ask(t, e.see, "GET", at+"/"+id, "", 200)
		require.Equal(t, []any{c.state, c.reason}, []any{x["state"], x["reason"]}, c.name)
		works(c.name)
	}

	// With a key that works the same kind of judge scores the same kind of calls.
	e.keyOff.Store(false)
	e.answer.Store(good)
	judge := e.judge(t, config, `,"enabled":true`)
	chatted("good")
	e.round(t, judge)
	require.Len(t, e.scores(t), 3)
}
