package app

import (
	"context"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/migrate"
	"github.com/iRavenIO/saga/internal/retain"
	"github.com/iRavenIO/saga/internal/store"
)

// deletedStream is where Heimdall says that a user was deleted.
const deletedStream = "EVENTS"

// retention removes deleted users and ended files. The ingest service runs it: it keeps the tables of the trace store.
func (p *program) retention(trace *migrate.TraceStore, holder string) *retain.Users {
	leases := &store.Leases{DB: p.db, Tenant: p.tenant}
	conn := &traceConn{p: p, trace: trace}
	files := &retain.Files{Tenant: p.tenant, Cache: p.cache, Marks: &store.Gone{DB: p.db, Tenant: p.tenant},
		Trace: func(ctx context.Context) (retain.Trace, error) {
			s, err := conn.spans(ctx)
			if err != nil {
				return nil, err
			}
			return s, nil
		},
		Leases: leases, Clock: clock.System{}, Objects: func(ctx context.Context) (retain.Objects, error) {
			s, err := p.objectStore(ctx)
			if err != nil {
				return nil, err
			}
			return s, nil
		}}
	return &retain.Users{Tenant: p.tenant, Deletions: &store.Deletions{DB: p.db, Tenant: p.tenant, Clock: clock.System{}},
		Files: files, Leases: leases, Cache: p.cache, Queue: p.queue, Clock: clock.System{}, Holder: holder}
}
