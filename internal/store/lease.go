package store

import (
	"context"
	"time"

	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/saga/internal/domain"
)

// Leases say which copy does a work that only one may do (saga_lease).
type Leases struct {
	DB     *rq.DB
	Tenant string
}

const leaseInto = "INSERT INTO saga_lease (name, holder, fence, until, tenant_id, created_at, updated_at)" +
	" VALUES (?, ?, 1, ?, ?, ?, ?) ON CONFLICT (tenant_id, name) DO UPDATE SET fence = saga_lease.fence + 1," +
	" holder = excluded.holder, until = excluded.until, updated_at = excluded.updated_at WHERE "

// A lease that lasts longer than any can was written while a clock was wrong, and is over.
const leaseOver = "saga_lease.until <= excluded.updated_at OR saga_lease.until > excluded.until + ?"

func (s *Leases) take(ctx context.Context, when, name, holder string, now time.Time, life time.Duration) (bool, error) {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: leaseInto + when, Args: []any{name, holder, now.Add(life).UnixMilli(), s.Tenant,
		now.UnixMilli(), now.UnixMilli(), domain.Skew.Milliseconds()}})
	if err != nil {
		return false, err
	}
	var by string
	var until int64
	err = s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT holder, until FROM saga_lease WHERE tenant_id = ? AND name = ?",
		Args: []any{s.Tenant, name}}, &by, &until)
	return by == holder && until == now.Add(life).UnixMilli(), err
}

// Claim takes a lease, or keeps it, for life from now.
func (s *Leases) Claim(ctx context.Context, name, holder string, now time.Time, life time.Duration) (bool, error) {
	return s.take(ctx, "saga_lease.holder = excluded.holder OR "+leaseOver, name, holder, now, life)
}

// Once is true for one caller in each span of every: nobody takes it again before it ends, the holder neither.
func (s *Leases) Once(ctx context.Context, name, holder string, now time.Time, every time.Duration) (bool, error) {
	return s.take(ctx, leaseOver, name, holder, now, every)
}

// Release gives a lease back, if this holder still has it.
func (s *Leases) Release(ctx context.Context, name, holder string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_lease SET until = 0 WHERE tenant_id = ? AND name = ? AND holder = ?",
		Args: []any{s.Tenant, name, holder}})
	return err
}
