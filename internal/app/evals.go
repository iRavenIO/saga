package app

import (
	"context"
	"errors"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/settings"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/evals"
	"github.com/iRavenIO/saga/internal/ledger"
	"github.com/iRavenIO/saga/internal/opened"
	"github.com/iRavenIO/saga/internal/store"
)

// evaluations makes the routes and the work of the evals service. Nothing is connected or read until something asks for it.
func (p *program) evaluations() *evals.Handlers {
	trace := &traceConn{p: p}
	reader := &chq.Reader{Conn: trace.querier, Tenant: p.tenant, In: p.name, Limits: chq.ReadLimits, Clock: clock.System{}}
	told := ledger.Ledger{Installation: p.tenant}
	if p.teller != nil {
		told.Teller = p.teller
	}
	return &evals.Handlers{
		Ledger:      told,
		Record:      &opened.Record{Events: p.queue, Clock: clock.System{}, Whose: reader.Whose},
		Tenant:      p.tenant,
		Clock:       clock.System{},
		Configs:     &store.ScoreConfigs{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Reviews:     &store.Reviews{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Prompts:     &store.Prompts{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Datasets:    &store.Datasets{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Judges:      &store.Judges{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Experiments: &store.Experiments{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Traces:      reader,
		Write:       trace.spans,
		// A review and a judge write scores as the route does, by the same code.
		Give:     p.taker().Give,
		Cache:    p.cache,
		Events:   p.queue,
		Kept:     p.contentKept,
		Huginn:   evals.NewHuginn(p.baseURL, p.evalsKey),
		Parallel: p.abreast,
		OutsideTag: func() string {
			if !p.settings.Ready() {
				return ""
			}
			return p.settings.Text("saga.evals.outside_tag")
		},
		On: func(ctx context.Context) (bool, error) { return p.install.On(ctx, "huginn") },
	}
}

// evalsKey is the key for Saga's own calls, and nothing when the owner has set none.
func (p *program) evalsKey(ctx context.Context) ([]byte, error) {
	if !p.settings.Ready() {
		return nil, errs.New("cache_unavailable")
	}
	key, err := p.settings.Secret(ctx, "saga.evals.key")
	if errors.Is(err, settings.ErrNotSet) {
		return nil, nil
	}
	return key, err
}

func (p *program) abreast() int {
	if !p.settings.Ready() {
		return 1
	}
	return int(p.settings.Int("saga.evals.parallel"))
}
