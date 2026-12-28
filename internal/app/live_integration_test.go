//go:build integration

package app

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/ingest"
	"github.com/iRavenIO/saga/internal/query"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

// openStream opens a live stream and reads up to its first line, after which the stream is subscribed.
func openStream(t *testing.T, address, token, query string) (*bufio.Scanner, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	r, err := http.NewRequestWithContext(ctx, "GET", address+"/saga/v1/live?"+query, nil)
	require.NoError(t, err)
	r.Header.Set("Authorization", "Bearer "+token)
	res, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, res.StatusCode)
	lines := bufio.NewScanner(res.Body)
	require.True(t, lines.Scan())
	require.Equal(t, ": open", lines.Text())
	return lines, func() {
		cancel()
		_ = res.Body.Close()
	}
}

// nextData gives the data of the next event.
func nextData(t *testing.T, lines *bufio.Scanner) string {
	t.Helper()
	for lines.Scan() {
		if data, found := strings.CutPrefix(lines.Text(), "data: "); found {
			return data
		}
	}
	require.Fail(t, "the stream ended", "%v", lines.Err())
	return ""
}

// started runs a service of the built program and returns when it says that it is ready.
func started(t *testing.T, s *setup, service string, env ...string) (stop func()) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), s.program, service)
	cmd.Env = append(slices.Clone(s.env), env...)
	pipe, err := cmd.StdoutPipe()
	require.NoError(t, err)
	var faults strings.Builder
	cmd.Stderr = &faults
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	lines := bufio.NewScanner(pipe)
	var log strings.Builder
	for ready := false; !ready; {
		require.True(t, lines.Scan(), "the service ended:\n%s%s", log.String(), faults.String())
		log.WriteString(lines.Text() + "\n")
		ready = strings.Contains(lines.Text(), `"service.ready"`)
	}
	rest := make(chan struct{})
	go func() {
		defer close(rest)
		for lines.Scan() {
			log.WriteString(lines.Text() + "\n")
		}
	}()
	return func() {
		require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
		<-rest
		require.NoError(t, cmd.Wait(), "%s%s", log.String(), faults.String())
		s.noSecretIn(t, log.String()+faults.String())
	}
}

// arrives is how long a test waits for a span before it says that the span does not come.
const arrives = 30 * time.Second

// liveSpans runs the ingest and the query service and opens a stream. send publishes a span and gives the data
// of the event that follows.
func liveSpans(t *testing.T) (send func(span string) string, stop func()) {
	t.Helper()
	s := prepare(t)
	s.migrate(t)
	issuer := testkit.NewIssuer(t, s.store, clock.System{})
	nc, err := nats.Connect(s.stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	q, err := queue.Open(s.stack.Var("ODIN_QUEUE_URL"), s.stack.Tenant)
	require.NoError(t, err)
	t.Cleanup(q.Close)

	stopIngest := started(t, s, "ingest", "ODIN_HTTP_ADDR="+freeAddress(t), "ODIN_INTERNAL_ADDR="+freeAddress(t))
	public := freeAddress(t)
	stopQuery := started(t, s, "query", "ODIN_HTTP_ADDR="+public, "ODIN_INTERNAL_ADDR="+freeAddress(t),
		"ODIN_BASE_URL="+issuer.Base)
	token := issuer.Token(t, map[string]any{"role": "reader", "tid": s.stack.Tenant})
	lines, done := openStream(t, "http://"+public, token, "name=chat")
	t.Cleanup(done)

	send = func(span string) string {
		require.NoError(t, q.Publish(t.Context(), ingest.Subject, queue.Actor{}, record("tr", span, m{"name": "chat",
			"input": "hidden-input", "output": "hidden-output"})))
		ours(t, s, js)
		late := time.AfterFunc(arrives, done)
		defer late.Stop()
		data := nextData(t, lines)
		require.Contains(t, data, `"span":"`+span+`"`)
		return data
	}
	// The first span only shows that the writer reads: a service that has just started looks for its trace store
	// every few seconds.
	send("first")
	return send, func() {
		stopQuery()
		for lines.Scan() {
		}
		require.NoError(t, lines.Err(), "the stream ends whole")
		stopIngest()
	}
}

// A span goes through the running ingest service to a stream of the running query service.
// Stopping the query service ends the open stream.
func TestLive_SpanComes(t *testing.T) {
	send, stop := liveSpans(t)

	data := send("a")
	require.Contains(t, data, `"trace":"tr"`)
	require.NotContains(t, data, "hidden")

	stop()
}

// How long a span takes to the stream depends on the machine, so it is measured apart from the required tests
// (report.yml).
func TestLive_SpanSpeed(t *testing.T) {
	if os.Getenv(measure) == "" {
		t.Logf("NOT MEASURED: set %s=1 to time a span on its way to the stream", measure)
		return
	}
	const runs, limit = 20, 2 * time.Second
	send, stop := liveSpans(t)

	var took []time.Duration
	for i := range runs {
		sent := time.Now()
		send(fmt.Sprintf("a%02d", i))
		took = append(took, time.Since(sent))
	}
	stop()

	slices.Sort(took)
	median := (took[runs/2-1] + took[runs/2]) / 2
	table := fmt.Sprintf("| Span to the live stream | Median | Slowest | of %d runs |\n|---|---|---|---|\n| | %d ms | %d ms | |\n",
		runs, median.Milliseconds(), took[runs-1].Milliseconds())
	t.Log("\n" + table)
	if path := os.Getenv("GITHUB_STEP_SUMMARY"); path != "" {
		f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
		require.NoError(t, err)
		_, err = f.WriteString(table)
		require.NoError(t, err)
		require.NoError(t, f.Close())
	}
	require.LessOrEqual(t, median, limit)
}

// The stream goes on after the queue was lost. The queue is lost to this service alone: a relay of the test is
// cut, and the server is left as it is.
func TestLive_QueueLost_GoesOn(t *testing.T) {
	stack := testkit.Stack(t)
	stack.Queue()
	at, err := url.Parse(stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	r := newRelay(t, at.Host)
	through := *at
	through.Host = r.l.Addr().String()
	behind, err := queue.Open(through.String(), stack.Tenant)
	require.NoError(t, err)
	t.Cleanup(behind.Close)
	direct, err := queue.Open(stack.Var("ODIN_QUEUE_URL"), stack.Tenant)
	require.NoError(t, err)
	t.Cleanup(direct.Close)

	store := testkit.Cache(testkit.Clock(time.Now()))
	issuer := testkit.NewIssuer(t, store, clock.System{})
	verifier := issuer.Verifier()
	rt := authz.NewRouter(authz.Deps{
		Limits:       httpx.Limits{Product: "saga", Cache: store, Clock: clock.System{}},
		BaseURL:      issuer.Base,
		InstallState: func(context.Context) (string, error) { return "installed", nil },
		Verifier:     verifier,
	})
	// A subject of this test alone.
	subject := "odin.live." + strings.ToLower(stack.Tenant) + ".spans"
	live := query.NewLive(&query.Live{Subscribe: behind.SubscribePlain, Subject: subject, Tenant: stack.Tenant,
		Clock: clock.System{}, Recheck: query.Recheck(verifier)})
	(&query.Handlers{Live: live}).Register(rt)
	server := httptest.NewServer(rt.Public())
	t.Cleanup(server.Close)
	t.Cleanup(live.Close)
	lines, done := openStream(t, server.URL, issuer.Token(t, map[string]any{"role": "reader", "tid": issuer.Tenant}), "")
	defer done()

	publish := func(name string) {
		require.NoError(t, direct.PublishPlain(context.Background(), subject, domain.Facts{Tenant: stack.Tenant,
			Trace: "t", Span: "s", Name: name, At: time.Now()}))
	}
	name := func(data string) string {
		var f domain.Facts
		require.NoError(t, json.Unmarshal([]byte(data), &f))
		return f.Name
	}
	publish("before")
	require.Equal(t, "before", name(nextData(t, lines)))

	r.down.Store(true)
	r.cut()
	for behind.Ping(t.Context()) == nil {
		time.Sleep(10 * time.Millisecond)
	}
	publish("while-lost")
	r.down.Store(false)

	came := make(chan struct{})
	published := make(chan struct{})
	go func() {
		defer close(published)
		for {
			select {
			case <-came:
				return
			case <-time.After(50 * time.Millisecond):
				publish("after")
			}
		}
	}()
	got := name(nextData(t, lines))
	close(came)
	<-published
	require.Equal(t, "after", got)
}
