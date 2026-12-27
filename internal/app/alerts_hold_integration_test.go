//go:build integration

package app

import (
	"context"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/stretchr/testify/require"
)

func took(d *queue.Delivery, at time.Time) { d.Arrived = at }

// refused is a connection on which the store refuses each statement with too many rows to read.
type refused struct{}

func (refused) Query(context.Context, string, ...any) (driver.Rows, error) {
	return nil, &clickhouse.Exception{Code: 158}
}

// timed reads the rows of the trace store, and its time is the test's own.
type timed struct {
	*chq.Reader
	clock *testkit.FakeClock
}

func (r timed) Now(context.Context) (time.Time, error) { return r.clock.Now(), nil }

func (a *alerting) readsBy(r *chq.Reader) timed { return timed{r, a.clock} }

func (a *alerting) claimed(t *testing.T, holder string, life time.Duration) int64 {
	t.Helper()
	fence, mine, err := a.rules.Claim(t.Context(), holder, a.clock.Now(), life)
	require.NoError(t, err)
	require.True(t, mine)
	return fence
}

func (a *alerting) save(t *testing.T, fence int64, r store.AlertRule, s domain.AlertState) bool {
	t.Helper()
	done, err := a.rules.Save(t.Context(), fence, a.clock.Now(), r, s, domain.Raised, "{}")
	require.NoError(t, err)
	return done
}

func (a *alerting) fail(t *testing.T, fence int64, r store.AlertRule) {
	t.Helper()
	require.NoError(t, a.rules.Fail(t.Context(), fence, a.clock.Now(), r, domain.Refused, a.clock.Now()))
}

func (a *alerting) waiting(t *testing.T) []string {
	t.Helper()
	return read(t, a.s.db, "SELECT what FROM saga_alert_news ORDER BY seq")
}

// The real store says what time it is.
func TestRules_TheTimeOfTheStore(t *testing.T) {
	a := alerts(t)
	before := time.Now()
	now, err := a.reader().Now(t.Context())
	require.NoError(t, err)
	require.WithinRange(t, now, before.Add(-domain.Skew), time.Now().Add(domain.Skew))
}
