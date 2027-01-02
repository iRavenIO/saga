// Package app starts every service of Saga.
package app

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/install"
	"github.com/iRavenIO/odin/pkg/instance"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/migrate"
	"github.com/iRavenIO/odin/pkg/once"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/settings"
	"github.com/iRavenIO/odin/pkg/version"
	root "github.com/iRavenIO/saga"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/evals"
	"github.com/iRavenIO/saga/internal/ingest"
	"github.com/iRavenIO/saga/internal/opened"
	"github.com/iRavenIO/saga/internal/query"
	"github.com/iRavenIO/saga/internal/retain"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/iRavenIO/vor/send"
	"github.com/iRavenIO/vor/tell"
)

const (
	product = "saga"
	// Migrate is the command that brings the tables up to date.
	Migrate = "migrate"

	checkEvery = 5 * time.Second
	drainFor   = 5 * time.Second
	finishIn   = 25 * time.Second
)

// Services are the run modes of the program.
var Services = []string{"ingest", "query", "evals"}

// ErrRefused says that the installed release does not let this one start.
var ErrRefused = errors.New("the installed release refuses this one")

// The tenant names what the installation owns in the shared stores.
var tenantForm = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// boot holds the boot settings: what the program reads from its environment.
type boot struct {
	name                                       instance.Name
	baseURL, tenant, dbURL, cacheURL, queueURL string
	keyURL, keyRole, keyTokenFile              string
	httpAddr, internalAddr                     string
	// Where Vör is, the folder in which the records for it wait, and the file with the key that sends them.
	vorURL, vorDir, vorTokenFile string
	proxies                      int
	debug                        bool
}

func readBoot(get func(string) string) (boot, error) {
	b := boot{
		keyTokenFile: get("ODIN_KEYSERVICE_TOKEN_FILE"),
		vorURL:       get("ODIN_VOR_URL"),
		vorDir:       cmp.Or(get("ODIN_VOR_DIR"), "/var/lib/odin/vor"),
		vorTokenFile: cmp.Or(get("ODIN_VOR_TOKEN_FILE"), "/var/run/odin/vor.token"),
		httpAddr:     ":8080",
		internalAddr: ":8081",
		proxies:      1,
		debug:        get("ODIN_LOG_LEVEL") == "debug",
	}
	var name string
	needed := map[string]*string{
		"ODIN_NAME":     &name,
		"ODIN_BASE_URL": &b.baseURL, "ODIN_TENANT_ID": &b.tenant, "ODIN_SAGA_DB_URL": &b.dbURL,
		"ODIN_CACHE_URL": &b.cacheURL, "ODIN_QUEUE_URL": &b.queueURL, "ODIN_KEYSERVICE_URL": &b.keyURL,
	}
	if b.keyTokenFile == "" {
		needed["ODIN_KEYSERVICE_ROLE"] = &b.keyRole
	}
	var missing []string
	for name, to := range needed {
		if *to = get(name); *to == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return b, fmt.Errorf("missing boot settings: %s", strings.Join(missing, ", "))
	}
	var err error
	if b.name, err = instance.Parse(name); err != nil {
		return b, err
	}
	if !tenantForm.MatchString(b.tenant) {
		return b, errors.New("ODIN_TENANT_ID is not an id")
	}
	if v := get("ODIN_HTTP_ADDR"); v != "" {
		b.httpAddr = v
	}
	if v := get("ODIN_INTERNAL_ADDR"); v != "" {
		b.internalAddr = v
	}
	if v := get("ODIN_TRUSTED_PROXIES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return b, errors.New("ODIN_TRUSTED_PROXIES is not a count")
		}
		b.proxies = n
	}
	return b, nil
}

type program struct {
	boot
	service  string
	db       *rq.DB
	cache    cache.Client
	queue    *queue.Conn
	sealer   *sealer.Sealer
	install  *install.Reader
	teller   *tell.Teller
	keys     *once.Keeper
	files    fs.FS
	settings *settings.Set
	// live is the stream of the query service, and nil in any other.
	live *query.Live
	// judge judges the alert rules in the query service, and is nil in any other.
	judge *query.Judge
	// evals are the routes and the work of the evals service, and nil in any other.
	evals *evals.Handlers
	// programs are the routes of the ingest service, and nil in any other.
	programs *ingest.Handlers
	// opened records who got content, in the query and the evals service.
	opened *opened.Record
	// traceBehind is set in a service that uses the trace store.
	traceBehind func(context.Context) bool
}

// open makes the connections. The caller closes the program also when open fails.
func (p *program) open() (err error) {
	if p.db, err = rq.Open(p.dbURL); err != nil {
		return err
	}
	if p.cache, err = cache.Open(p.cacheURL, p.name); err != nil {
		return err
	}
	if p.queue, err = queue.Open(p.queueURL, p.tenant); err != nil {
		return err
	}
	if p.keyTokenFile != "" {
		p.sealer, err = sealer.OpenWithTokenFile(p.keyURL, p.keyTokenFile, p.name)
	} else {
		p.sealer, err = sealer.Open(p.keyURL, p.keyRole, p.name)
	}
	if err != nil {
		return err
	}
	p.settings = root.Settings().OpenWith(p.sealer)
	p.install = install.NewReader(p.cache, clock.System{})
	if p.keys, err = once.Open(p.db, store.KeyPrefix, clock.System{}); err != nil {
		return err
	}
	p.files = root.Migrations
	p.teller, err = tell.New(tell.Options{Service: product, Dir: p.vorDir, Address: cmp.Or(p.vorURL, p.baseURL), Audience: p.baseURL,
		Credential: send.TokenFile(p.vorTokenFile), Install: p.install, Most: func() int64 { return p.settings.Int("saga.ledger.waiting") }})
	return err
}

func (p *program) close() {
	if p.teller != nil {
		_ = p.teller.Close()
	}
	if p.queue != nil {
		p.queue.Close()
	}
	if p.cache != nil {
		_ = p.cache.Close()
	}
}

// Run does what the first argument of the program names: a service until ctx ends, or `migrate`.
func Run(ctx context.Context, command string) error {
	b, err := readBoot(os.Getenv)
	if err != nil {
		return err
	}
	logx.Setup(os.Stdout, logx.Word(command), b.debug)
	p := &program{boot: b, service: command}
	defer p.close()
	if err := p.open(); err != nil {
		return err
	}
	state, err := p.install.State(ctx)
	if err != nil {
		return err
	}
	if err := version.CheckStart(state.Version, state.UpgradingTo); err != nil {
		return fmt.Errorf("%w: %w", ErrRefused, err)
	}
	if command == Migrate {
		return p.migrate(ctx)
	}
	return p.serve(ctx)
}

// migrate applies the files of rqlite, then those of the trace store when one is set. On a fresh installation
// the owner chooses the store later, and the ingest service applies them then.
func (p *program) migrate(ctx context.Context) error {
	applied, err := migrate.RQLite(ctx, p.db, product, p.files)
	if err != nil {
		return err
	}
	logx.Event(ctx, "migrate.rqlite", logx.Count(len(applied)))
	if err := p.queue.EnsureStreams(ctx, product); err != nil {
		return err
	}

	ctx, stop := context.WithCancel(ctx)
	defer stop()
	trace := migrate.NewTraceStore(p.name, product, p.files, p.settings, p.cache, p.db)
	if err := p.settings.Start(ctx, p.cache, p.queue); err != nil {
		return err
	}
	applied, err = trace.Apply(ctx)
	if errors.Is(err, migrate.ErrNoTraceStore) {
		logx.Event(ctx, "trace_store.not_set")
		return nil
	}
	if err != nil {
		return notApplied(err)
	}
	logx.Event(ctx, "migrate.clickhouse", logx.Count(len(applied)))
	return p.grafanaPassword(ctx)
}

// notApplied tells who runs the migration what to do when the trace store refused it or had no time for it.
func notApplied(err error) error {
	return fmt.Errorf("the tables of the trace store are not all changed yet. Each step can be sent twice, so run again: saga migrate. "+
		"If it fails again, system.mutations of the trace store shows what still runs: %w", err)
}

// tablesReady tells whether the migrations are applied and rqlite answers.
func (p *program) tablesReady(ctx context.Context) bool {
	behind, err := migrate.Behind(ctx, p.db, product, p.files)
	return err == nil && !behind && p.db.Ping(ctx) == nil
}

// behind tells whether the trace store answers and lacks tables of this program. A store that is not set up or
// does not answer is not behind.
func (p *program) behind(ctx context.Context) bool {
	if p.traceBehind == nil || !p.traceBehind(ctx) {
		return false
	}
	logx.Event(ctx, "trace_store.behind")
	return true
}

func (p *program) ready(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, checkEvery)
	defer cancel()
	return p.settings.Ready() && p.tablesReady(ctx) && p.cache.Ping(ctx) == nil && p.queue.Ping(ctx) == nil &&
		!p.behind(ctx)
}

// router registers the routes of the service.
func (p *program) router() *authz.Router {
	verifier := credential.NewVerifier(credential.Config{BaseURL: p.baseURL, Tenant: p.tenant}, p.cache, clock.System{})
	rt := authz.NewRouter(authz.Deps{
		Limits:       httpx.Limits{Product: product, Cache: p.cache, Clock: clock.System{}, Proxies: p.proxies, Keys: p.keys},
		BaseURL:      p.baseURL,
		InstallState: p.install.Phase,
		Verifier:     verifier,
	})
	if p.service == "query" {
		q := p.queries(verifier)
		p.live = q.Live
		p.opened = q.Record
		p.judge = &query.Judge{Rules: q.Rules, Traces: q.Traces, Queue: p.queue, Clock: clock.System{}, Waiting: p.waiting}
		q.Register(rt)
	}
	if p.service == "ingest" {
		p.programs = p.taker()
		p.programs.Register(rt)
	}
	if p.service == "evals" {
		p.evals = p.evaluations()
		p.opened = p.evals.Record
		p.evals.Register(rt)
	}
	return rt
}

// waiting says where the writer of spans stands in the queue.
func (p *program) waiting(ctx context.Context) (queue.Waiting, error) {
	return p.queue.Waiting(ctx, ingest.Stream, ingest.Name, ingest.Subject)
}

// queries are the handlers of the query service. Nothing is connected or read until a request asks for it.
func (p *program) queries(v *credential.Verifier) *query.Handlers {
	// The query service only reads: the tables are made by the ingest service and by migrate.
	trace := &traceConn{p: p}
	reader := &chq.Reader{Conn: trace.querier, Tenant: p.tenant, In: p.name, Limits: chq.ReadLimits, Clock: clock.System{}}
	return &query.Handlers{
		Record: &opened.Record{Events: p.queue, Clock: clock.System{}, Whose: reader.Whose},
		Live: query.NewLive(&query.Live{Subscribe: p.queue.SubscribePlain, Subject: ingest.Live, Tenant: p.tenant,
			Clock: clock.System{}, Recheck: query.Recheck(v)}),
		Masks:   &store.Masks{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Views:   &store.Views{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Rules:   &store.AlertRules{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Configs: &store.ScoreConfigs{DB: p.db, Tenant: p.tenant},
		Traces:  reader,
		Clock:   clock.System{},
		Tickets: p.cache,
		Kept:    p.contentKept,
		Objects: func(ctx context.Context) (query.Objects, error) {
			if !p.settings.Ready() {
				return nil, errors.New("the settings are not read")
			}
			s, err := p.objectStore(ctx)
			if err != nil {
				return nil, err
			}
			return s, nil
		},
		Days: func() int64 {
			if !p.settings.Ready() {
				return 0
			}
			return p.settings.Int("saga.keep.facts_days")
		},

		Searches: p.cache,
		Events:   p.queue,

		Prompts:   &store.Prompts{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Published: p.cache,

		Shares:  &store.Shares{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		BaseURL: p.baseURL,
		ShareHours: func() int64 {
			if !p.settings.Ready() {
				return 0
			}
			return p.settings.Int("saga.share.hours")
		},
		Opened: p.cache,
	}
}

// health adds the two health routes to the internal port.
func health(next http.Handler, ready func() bool) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", next)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

// serve answers on both ports until ctx ends, then drains.
func (p *program) serve(ctx context.Context) error {
	// Background work outlives ctx: it is stopped only after the running requests have ended.
	background, stopBackground := context.WithCancel(context.WithoutCancel(ctx))
	var work sync.WaitGroup
	defer func() {
		stopBackground()
		work.Wait()
	}()
	if err := p.settings.Start(background, p.cache, p.queue); err != nil {
		return err
	}
	id := ids.New("cpy")
	var ready, stopping atomic.Bool
	work.Go(func() {
		// An upgrade counts this copy only while it is ready.
		version.Report(background, p.cache, product, p.service, id, func() bool { return ready.Load() && !stopping.Load() })
	})
	work.Go(func() { p.keys.Run(background) })

	check := func() {
		now := p.ready(ctx)
		if !ready.Swap(now) && now {
			logx.Event(ctx, "service.ready")
		}
	}
	rt := p.router()
	metrics := &httpx.Metrics{}
	if live := p.live; live != nil {
		metrics.Gauge("saga_live_dropped_total", func() float64 { return float64(live.Dropped.Load()) })
		metrics.Gauge("saga_live_streams", func() float64 { return float64(live.Open()) })
		// A stream would otherwise last until the server gives up waiting for it.
		context.AfterFunc(ctx, live.Close)
		defer live.Close()
	}
	if record := p.opened; record != nil {
		metrics.Gauge("saga_content_not_recorded_total", func() float64 { return float64(record.Missed.Load()) })
	}
	// The query service reads the trace store and does not make its tables, so it only looks.
	if p.service == "query" {
		p.traceBehind = migrate.NewTraceStore(p.name, product, p.files, p.settings, p.cache).Behind
		judge := p.judge
		judge.Holder = id
		metrics.Gauge("saga_rules_judged_total", func() float64 { return float64(judge.Judged.Load()) })
		metrics.Gauge("saga_rules_failed_total", func() float64 { return float64(judge.Failed.Load()) })
		metrics.Gauge("saga_rules_late_total", func() float64 { return float64(judge.Late.Load()) })
		metrics.Gauge("saga_rules_skipped_total", func() float64 { return float64(judge.Skipped.Load()) })
		metrics.Gauge("saga_rules_clock_off_total", func() float64 { return float64(judge.ClockOff.Load()) })
		metrics.Gauge("saga_rules_no_time_total", func() float64 { return float64(judge.NoTime.Load()) })
		// It ends with ctx and not with the requests, so that another copy has the work at once.
		work.Go(func() {
			tick := time.NewTicker(query.JudgeEvery)
			defer tick.Stop()
			judge.Run(ctx, ready.Load, tick.C)
		})
	}
	// The ingest service writes to the trace store, so it keeps the store's tables.
	if p.service == "ingest" {
		trace := migrate.NewTraceStore(p.name, product, p.files, p.settings, p.cache, p.db)
		metrics.Gauge("saga_trace_store_ready", func() float64 {
			if trace.Ready() {
				return 1
			}
			return 0
		})
		work.Go(func() { trace.Keep(background) })
		p.traceBehind = trace.Behind
		work.Go(func() { p.keepGrafanaPassword(background, trace) })
		writer := p.writer(trace)
		writer.Stopping = ctx.Done()
		metrics.Gauge("saga_ingest_unmasked_total", func() float64 { return float64(writer.Unmasked.Load()) })
		metrics.Gauge("saga_ingest_refused_total", func() float64 { return float64(writer.Refused.Load()) })
		metrics.Gauge("saga_ingest_ahead_total", func() float64 { return float64(writer.Ahead.Load()) })
		metrics.Gauge("saga_ingest_undated_total", func() float64 { return float64(writer.Undated.Load()) })
		metrics.Gauge("saga_ingest_scores_dropped_total", func() float64 { return float64(p.programs.Dropped.Load()) })
		alerts := &ingest.Alerter{Queue: p.queue, Clock: clock.System{}, Read: p.waiting}
		// The writer stops taking batches when the service does; a batch that was begun is finished.
		work.Go(func() {
			alerts.Start(ctx, func() {
				work.Go(func() { alerts.Run(background, p.settings.Ready) })
				_ = p.queue.ConsumeBatch(ctx, ingest.Stream, ingest.Name, []string{ingest.Subject},
					writer.Options(trace.Ready, checkEvery), writer.Write)
			})
		})

		users := p.retention(trace, id)
		metrics.Gauge("saga_deleted_users_waiting", func() float64 { n, _ := users.Waiting(); return float64(n) })
		metrics.Gauge("saga_deleted_users_oldest_seconds", func() float64 { _, age := users.Waiting(); return age.Seconds() })
		metrics.Gauge("saga_media_not_removed_total", func() float64 { return float64(users.Files.Failed.Load()) })
		// They end with ctx: what they leave is done by the next one.
		work.Go(func() {
			for ctx.Err() == nil {
				err := p.queue.Consume(ctx, deletedStream, "saga-ingest-users", []string{"odin.heimdall.user.deleted"}, users.Deleted)
				if err != nil && ctx.Err() == nil {
					logx.Event(ctx, "users.events_not_taken", logx.ErrorKind("queue"))
				}
				select {
				case <-ctx.Done():
				case <-time.After(checkEvery):
				}
			}
		})
		work.Go(func() {
			tick := time.NewTicker(retain.SweepEvery)
			defer tick.Stop()
			users.Run(ctx, ready.Load, tick.C)
		})
		work.Go(func() {
			tick := time.NewTicker(time.Hour)
			defer tick.Stop()
			users.Files.Daily(ctx, id, ready.Load, tick.C)
		})
	}
	if e := p.evals; e != nil {
		metrics.Gauge("saga_judge_scores_total", func() float64 { return float64(e.Judged.Load()) })
		metrics.Gauge("saga_judge_failed_total", func() float64 { return float64(e.Unjudged.Load()) })
		// Only this service tells the ledger of something, and needs a folder for it.
		work.Go(func() { p.teller.Run(background) })
		// It ends with ctx and not with the requests, so that another copy goes on with an experiment at once.
		work.Go(func() { e.Run(ctx, ready.Load) })
	}
	internal := http.NewServeMux()
	internal.Handle("/", metrics.Count(rt.Internal()))
	internal.Handle("GET /metrics", metrics)
	failed := make(chan error, 2)
	var servers []*http.Server
	defer func() {
		for _, s := range servers {
			_ = s.Close()
		}
	}()
	listen := func(address string, h http.Handler) error {
		l, err := net.Listen("tcp", address)
		if err != nil {
			return err
		}
		s := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}
		servers = append(servers, s)
		work.Go(func() {
			if err := s.Serve(l); !errors.Is(err, http.ErrServerClosed) {
				failed <- err
			}
		})
		return nil
	}
	if err := listen(p.httpAddr, metrics.Count(rt.Public())); err != nil {
		return err
	}
	if err := listen(p.internalAddr, health(internal, func() bool { return ready.Load() && !stopping.Load() })); err != nil {
		return err
	}

	tick := time.NewTicker(checkEvery)
	defer tick.Stop()
	for check(); ctx.Err() == nil; {
		select {
		case <-tick.C:
			check()
		case err := <-failed:
			return err
		case <-ctx.Done():
		}
	}

	stopping.Store(true)
	<-time.After(drainFor) // the entry stops sending requests here once /readyz fails
	end, cancel := context.WithTimeout(background, finishIn)
	defer cancel()
	ended := make([]error, len(servers))
	var closing sync.WaitGroup
	for i, s := range servers {
		closing.Go(func() { ended[i] = s.Shutdown(end) })
	}
	closing.Wait()
	return errors.Join(ended...)
}
