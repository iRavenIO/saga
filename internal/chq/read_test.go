package chq

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/stretchr/testify/require"
)

type querier func(ctx context.Context, q string) (driver.Rows, error)

func (f querier) Query(ctx context.Context, q string, _ ...any) (driver.Rows, error) {
	return f(ctx, q)
}

func reader(f querier) *Reader {
	return &Reader{Conn: func(context.Context) (Querier, error) { return f, nil }, Tenant: "t", Limits: ReadLimits, Clock: clock.System{}}
}

// What ClickHouse says can hold the values of a statement.
func TestRead_ErrorOfStore_NotPassedOn(t *testing.T) {
	var log strings.Builder
	logx.Setup(&log, "query", true)
	t.Cleanup(func() { logx.Setup(&strings.Builder{}, "", false) })
	for _, said := range []error{errors.New("near 'hushvalue'"), &clickhouse.Exception{Code: 62, Message: "hushvalue"}} {
		_, err := reader(func(context.Context, string) (driver.Rows, error) { return nil, said }).
			Traces(t.Context(), domain.Filter{}, nil, 1)
		require.True(t, errs.Is(err, "store_unavailable"), "%v", err)
		require.NotContains(t, err.Error(), "hushvalue")
		require.NotErrorIs(t, err, said)
	}
	require.Contains(t, log.String(), "trace_store.read_failed")
	require.NotContains(t, log.String(), "hushvalue")
}

// The statement runs under the caller's context, so that it ends when the caller leaves.
func TestRead_CallerLeaves_StatementEnds(t *testing.T) {
	ctx, leave := context.WithCancel(t.Context())
	_, err := reader(func(running context.Context, _ string) (driver.Rows, error) {
		_, bounded := running.Deadline()
		require.True(t, bounded)
		require.NoError(t, running.Err())
		leave()
		select {
		case <-running.Done():
		case <-time.After(10 * time.Second):
			t.Error("the statement went on without its caller")
		}
		return nil, running.Err()
	}).Traces(ctx, domain.Filter{}, nil, 1)
	require.Error(t, err)
}
