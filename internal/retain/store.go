package retain

import (
	"context"
	"time"

	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/store"
)

// Trace is what a removal needs of the trace store. chq.Spans is one.
type Trace interface {
	TracesOf(ctx context.Context, tenant, user, after string, limit int) ([]string, error)
	ItemsOf(ctx context.Context, tenant, user string, traces []string) ([]string, error)
	CallsOf(ctx context.Context, tenant string, items []string) ([]string, error)
	FilesOf(ctx context.Context, tenant, user string, traces, calls []string) ([]string, error)
	Newest(ctx context.Context, tenant, user string) (int64, error)
	Empty(ctx context.Context, tenant, user string, t chq.Theirs, note func(mark string, done bool) error) error
	OwnedOf(ctx context.Context, tenant, user string, traces []string) ([]string, error)
	Reclaim(ctx context.Context, tenant, user string, traces []string) error
	Remake(ctx context.Context, tenant string, traces []string) error
	EmptyTraces(ctx context.Context, tenant, user string, traces []string) error
	ItemCount(ctx context.Context, tenant, dataset string) (uint64, error)
	EndedFiles(ctx context.Context, now time.Time, after string, limit int) ([]string, error)
	NamedFiles(ctx context.Context, shas []string, now time.Time) (named, live []string, err error)
	Referred(ctx context.Context, shas []string, now time.Time) ([]string, error)
	RemoveMedia(ctx context.Context, shas []string) error
}

// Deletions is store.Deletions.
type Deletions interface {
	Add(ctx context.Context, user string) error
	Due(ctx context.Context, limit int) ([]store.DeletedUser, error)
	Keep(ctx context.Context, u store.DeletedUser) error
	Progress(ctx context.Context, user string, reached int) error
	AddTraces(ctx context.Context, user string, traces, owned []string) error
	TracesKept(ctx context.Context, user string) (all, owned []string, err error)
	Later(ctx context.Context, user string, next time.Time) error
	Again(ctx context.Context, user string, next time.Time) error
	Done(ctx context.Context, user string) error
	Waiting(ctx context.Context, again time.Duration) (int, time.Time, error)
	RemovePerson(ctx context.Context, user string) ([]store.Share, error)
	Datasets(ctx context.Context) ([]string, error)
	SetItems(ctx context.Context, dataset string, items uint64) error
}

// Marks is store.Gone.
type Marks interface {
	Mark(ctx context.Context, shas []string, at time.Time) error
	Add(ctx context.Context, shas []string, at time.Time) error
	Since(ctx context.Context, shas []string) (map[string]time.Time, error)
	Old(ctx context.Context, before time.Time, after string, limit int) ([]string, error)
	Forget(ctx context.Context, shas []string) error
}

// Leases is store.Leases.
type Leases interface {
	Claim(ctx context.Context, name, holder string, now time.Time, life time.Duration) (bool, error)
	Once(ctx context.Context, name, holder string, now time.Time, every time.Duration) (bool, error)
	Release(ctx context.Context, name, holder string) error
}
