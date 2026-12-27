package app

import (
	"context"
	"errors"
	"io"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/migrate"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/settings"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/ingest"
	"github.com/iRavenIO/saga/internal/store"
)

// traceConn is the connection to the trace store that the settings name now.
type traceConn struct {
	p     *program
	trace *migrate.TraceStore

	mu   sync.Mutex
	cfg  ch.Config
	conn *ch.Conn
}

func (t *traceConn) spans(ctx context.Context) (chq.Spans, error) {
	// The routes do not wait for the tables: without them the store refuses, and so does the route.
	if t.trace == nil {
		if !t.p.settings.Ready() || t.p.settings.Text(traceStore+"endpoint") == "" {
			return chq.Spans{}, migrate.ErrNoTraceStore
		}
	} else if !t.trace.Ready() {
		return chq.Spans{}, migrate.ErrNoTraceStore
	}
	conn, err := t.open(ctx)
	return chq.Spans{Conn: conn, In: t.p.name}, err
}

// querier is the connection for reading, which does not wait for the tables to be brought up to date here.
func (t *traceConn) querier(ctx context.Context) (chq.Querier, error) {
	if !t.p.settings.Ready() || t.p.settings.Text(traceStore+"endpoint") == "" {
		return nil, migrate.ErrNoTraceStore
	}
	conn, err := t.open(ctx)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func (t *traceConn) open(ctx context.Context) (*ch.Conn, error) {
	password, err := t.p.settings.Secret(ctx, traceStore+"password")
	if err != nil && !errors.Is(err, settings.ErrNotSet) {
		return nil, err
	}
	defer clear(password)
	cfg := ch.Config{Address: t.p.settings.Text(traceStore + "endpoint"), User: t.p.settings.Text(traceStore + "user"),
		Password: string(password), TLS: t.p.settings.Bool(traceStore + "secure")}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.conn == nil || t.cfg.Address != cfg.Address || t.cfg.User != cfg.User || t.cfg.Password != cfg.Password ||
		t.cfg.TLS != cfg.TLS {
		conn, err := ch.Open(cfg)
		if err != nil {
			return nil, err
		}
		if t.conn != nil {
			_ = t.conn.Close()
		}
		t.conn, t.cfg = conn, cfg
	}
	return t.conn, nil
}

// followed is the store of the writer: each call goes to the trace store that is set now.
type followed struct{ *traceConn }

func (f followed) Insert(ctx context.Context, rows []chq.Row) error {
	s, err := f.spans(ctx)
	if err != nil {
		return err
	}
	return s.Insert(ctx, rows)
}

func (f followed) Files(ctx context.Context, files []chq.File) error {
	s, err := f.spans(ctx)
	if err != nil {
		return err
	}
	return s.Files(ctx, files)
}

func (f followed) Traces(ctx context.Context, tenant string, traces []string) error {
	s, err := f.spans(ctx)
	if err != nil {
		return err
	}
	return s.Traces(ctx, tenant, traces)
}

func (f followed) Full(ctx context.Context, tenant string, traces []string, most int) ([][3]string, error) {
	s, err := f.spans(ctx)
	if err != nil {
		return nil, err
	}
	return s.Full(ctx, tenant, traces, most)
}

func (f followed) Stored(ctx context.Context, tenant string, traces, spans []string) (map[[2]string]bool, error) {
	s, err := f.spans(ctx)
	if err != nil {
		return nil, err
	}
	return s.Stored(ctx, tenant, traces, spans)
}

func (f followed) Owners(ctx context.Context, tenant string, traces []string) (map[string]chq.Owned, error) {
	s, err := f.spans(ctx)
	if err != nil {
		return nil, err
	}
	return s.Owners(ctx, tenant, traces)
}

func (f followed) Writers(ctx context.Context, tenant string, traces, spans []string) (map[[2]string]chq.SpanWriter, error) {
	s, err := f.spans(ctx)
	if err != nil {
		return nil, err
	}
	return s.Writers(ctx, tenant, traces, spans)
}

func (f followed) Scores(ctx context.Context, tenant string, list []chq.NewScore) error {
	s, err := f.spans(ctx)
	if err != nil {
		return err
	}
	return s.Scores(ctx, tenant, list)
}

func (f followed) EndComments(ctx context.Context, tenant string, traces []string) error {
	s, err := f.spans(ctx)
	if err != nil {
		return err
	}
	return s.EndComments(ctx, tenant, traces)
}

func (f followed) RemoveScore(ctx context.Context, tenant, trace, id string, now time.Time) (bool, error) {
	s, err := f.spans(ctx)
	if err != nil {
		return false, err
	}
	return s.RemoveScore(ctx, tenant, trace, id, now)
}

// capture reads what is kept. Settings that cannot be read keep no content.
func (p *program) capture() ingest.Capture {
	if !p.settings.Ready() {
		return ingest.Capture{}
	}
	return ingest.Capture{Base: p.settings.Text("saga.capture"), Names: p.settings.List("saga.capture.names"),
		MaxKB: int(p.settings.Int("saga.content.max_kb"))}
}

// contentKept says whether the settings keep the content of any call.
func (p *program) contentKept() bool {
	c := p.capture()
	names, _ := domain.LevelNames(c.Names)
	return c.Base == domain.LevelContent || slices.ContainsFunc(slices.Collect(maps.Keys(names)), func(name string) bool {
		return domain.Level(c.Base, names, name, "") == domain.LevelContent
	})
}

// objects asks the object store that the settings name now.
type objects struct{ p *program }

func (o objects) Size(ctx context.Context, sha string) (int64, bool, error) {
	s, err := o.p.objectStore(ctx)
	if err != nil {
		return 0, false, err
	}
	return sizeOf(ctx, s, sha)
}

func (o objects) Head(ctx context.Context, sha string) ([]byte, error) {
	s, err := o.p.objectStore(ctx)
	if err != nil {
		return nil, err
	}
	body, err := s.GetRange(ctx, "media/"+sha, 0, domain.HeadBytes)
	if err != nil {
		return nil, err
	}
	defer func() { _ = body.Close() }()
	return io.ReadAll(io.LimitReader(body, domain.HeadBytes))
}

func (o objects) PresignPut(ctx context.Context, key string, headers http.Header, life time.Duration) (string, error) {
	if !o.p.settings.Ready() {
		return "", errors.New("the settings are not read")
	}
	s, err := o.p.objectStore(ctx)
	if err != nil {
		return "", err
	}
	return s.PresignPut(ctx, key, headers, life)
}

// objectStore opens Saga's part of the object store that the settings name now.
func (p *program) objectStore(ctx context.Context) (*blob.Store, error) {
	const at = "odin.resource.object_store."
	secret, err := p.settings.Secret(ctx, at+"secret_key")
	if err != nil {
		return nil, err
	}
	defer clear(secret)
	return blob.Open(blob.Config{Endpoint: p.settings.Text(at + "endpoint"), Region: p.settings.Text(at + "region"),
		Bucket: p.settings.Text(at + "bucket"), AccessKey: p.settings.Text(at + "access_key"), SecretKey: string(secret),
		VirtualHost: !p.settings.Bool(at + "path_style"), Tenant: p.tenant, Product: product})
}

func sizeOf(ctx context.Context, s *blob.Store, sha string) (int64, bool, error) {
	list, err := s.List(ctx, "media/"+sha, "")
	if err != nil {
		return 0, false, err
	}
	for _, o := range list {
		if o.Key == "media/"+sha {
			return o.Size, true, nil
		}
	}
	return 0, false, nil
}

func (p *program) writer(trace *migrate.TraceStore) *ingest.Writer {
	masks := &store.Masks{DB: p.db, Tenant: p.tenant, Clock: clock.System{}}
	return &ingest.Writer{Tenant: p.tenant, Store: followed{&traceConn{p: p, trace: trace}}, Live: p.queue,
		LiveSubject: ingest.Live, Clock: clock.System{}, Most: ingest.MaxTraceSpans,
		Capture: p.capture, Media: objects{p}, Cache: p.cache,
		Masks: func(ctx context.Context) (ingest.Masker, string, error) { return masks.Compiled(ctx) },
		Days: func() (int, int) {
			return int(p.settings.Int("saga.keep.content_days")), int(p.settings.Int("saga.keep.facts_days"))
		}}
}

// taker makes the routes that programs send to. Nothing is connected or read until a request asks for it.
func (p *program) taker() *ingest.Handlers {
	number := func(name string) int64 {
		if !p.settings.Ready() {
			return 0
		}
		return p.settings.Int(name)
	}
	masks := &store.Masks{DB: p.db, Tenant: p.tenant, Clock: clock.System{}}
	return &ingest.Handlers{Tenant: p.tenant, Queue: p.queue, Clock: clock.System{}, Capture: p.capture,
		Scores: followed{&traceConn{p: p}}, Configs: &store.ScoreConfigs{DB: p.db, Tenant: p.tenant},
		Uploads: objects{p},
		Masks:   func(ctx context.Context) (ingest.Masker, string, error) { return masks.Compiled(ctx) },
		Room: ingest.NewRoom(p.cache, clock.System{}, func(ctx context.Context) (queue.Waiting, error) {
			return p.queue.Waiting(ctx, ingest.Stream, ingest.Name, ingest.Subject)
		}),
		ContentDays: func() int { return int(number("saga.keep.content_days")) },
		FactsDays:   func() int { return int(max(number("saga.keep.facts_days"), number("saga.keep.content_days"))) },
		MaxMedia:    func() int64 { return number("saga.media.max_mb") << 20 }}
}
