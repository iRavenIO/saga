package chq

import (
	"context"
	"math"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/stretchr/testify/require"
)

var alertMeasures = []string{domain.ErrorRate, domain.LatencyP95, domain.FirstByteP95, domain.CostPerHour, domain.CallsPerMinute,
	domain.ScoreAverage}

// asks is what the statement of each measure reads, from which table, and by which of its times. Of calls it is the
// table in the order of their ends: saga.span is in the order of the traces.
var asks = map[string]struct{ what, table, time string }{
	domain.ErrorRate:      {"count(), toFloat64(countIf(status = 'error'))", "{saga}.call_end", "ended"},
	domain.LatencyP95:     {"count(), toFloat64(quantile(0.95)(ms))", "{saga}.call_end", "ended"},
	domain.FirstByteP95:   {"countIf(first_ms > 0), toFloat64(quantileIf(0.95)(first_ms, first_ms > 0))", "{saga}.call_end", "ended"},
	domain.CostPerHour:    {"count(), toFloat64(sum(credits + guard_credits))", "{saga}.call_end", "ended"},
	domain.CallsPerMinute: {"count(), toFloat64(count())", "{saga}.call_end", "ended"},
	domain.ScoreAverage:   {"count(), toFloat64(avg(value_number))", "{saga}.score", "at"},
}

// Every statement of a rule names the tenant for each table, is bounded whatever the settings of the store are, holds
// no value of the admin in its text, and reads no content.
func TestRule_EachStatement_OfTheTenantAndBounded(t *testing.T) {
	const hush = "hush' OR 1 = 1 --"
	seen := map[string]string{}
	for _, measure := range alertMeasures {
		rule := domain.AlertRule{Measure: measure, Window: 60, Op: hush, Threshold: 77123, Filter: domain.AlertFilter{
			Name: []string{hush}, Model: []string{hush}, Provider: []string{hush}, Tags: domain.Pairs{"hushname": hush}}}
		if measure == domain.ScoreAverage {
			rule.Filter = domain.AlertFilter{Config: hush}
		}
		asked := 0
		// The clock of the copy is not asked: it can be wrong.
		r := &Reader{Tenant: "t", Limits: ReadLimits, Clock: testkit.Clock(noon.Add(72 * time.Hour)), Conn: func(context.Context) (Querier, error) {
			return queries(func(ctx context.Context, q string, args ...any) (driver.Rows, error) {
				asked++
				seen[measure] = q
				var given []any
				values := map[string]any{}
				for _, a := range args {
					values[a.(driver.NamedValue).Name] = a.(driver.NamedValue).Value
					given = append(given, a.(driver.NamedValue).Value)
				}
				found := tenantFirst.FindAllStringSubmatch(q, -1)
				require.NotEmpty(t, found, q)
				require.Len(t, found, len(readsTable.FindAllString(q, -1)), "a table is read without its tenant: %s", q)
				for _, f := range found {
					require.Equal(t, "t", values[f[1]])
				}
				require.NotContains(t, q, "hush", "a value of the admin is in the text")
				require.NotContains(t, q, "77123")
				for _, column := range []string{"input", "output", "media", "comment", "user", "session"} {
					require.NotContains(t, q, column, "a rule tells nothing of the content or of a person")
				}
				if measure == domain.ScoreAverage {
					require.Contains(t, given, any(hush))
				} else {
					for _, v := range []any{[]string{hush}, hush, "hushname"} {
						require.Contains(t, given, v)
					}
					// The store drops a row at its end by itself, but only when it merges.
					end := regexp.MustCompile(`AND row_until > fromUnixTimestamp64Milli\(\{(p\d+):Int64}\) `).FindStringSubmatch(q)
					require.NotNil(t, end, "a row past its end is counted: %s", q)
					require.Equal(t, noon.UnixMilli(), values[end[1]])
				}
				require.True(t, strings.HasPrefix(q, "SELECT "+asks[measure].what+" FROM "+asks[measure].table+" FINAL WHERE "), "%s: %s", measure, q)
				// The first moment of a window is in it and its end is not, so that a call is in one of two that touch.
				window := regexp.MustCompile(`AND (ended|at) >= fromUnixTimestamp64Milli\(\{(p\d+):Int64}\) AND (ended|at) < fromUnixTimestamp64Milli\(\{(p\d+):Int64}\)`).
					FindStringSubmatch(q)
				require.NotNil(t, window, q)
				require.Equal(t, asks[measure].time, window[1])
				require.Equal(t, asks[measure].time, window[3])
				require.Equal(t, noon.Add(-time.Hour).UnixMilli(), values[window[2]])
				require.Equal(t, noon.UnixMilli(), values[window[4]])
				set := settingsOf(t, ctx)
				for _, name := range []string{"read_overflow_mode", "timeout_overflow_mode", "result_overflow_mode"} {
					require.Equal(t, "throw", set[name], name)
				}
				for name, most := range map[string]float64{"max_execution_time": 4, "max_rows_to_read": 200_000_000, "max_memory_usage": 1 << 29,
					"max_bytes_to_read": 4 << 30, "max_result_rows": 1, "max_threads": 2} {
					n, err := strconv.ParseFloat(set[name], 64)
					require.NoError(t, err, name)
					require.Positive(t, n, name)
					require.LessOrEqual(t, n, most, name)
				}
				return &madeRows{rows: [][]any{{uint64(4), 2.0}}}, nil
			}), nil
		}}
		_, err := r.Measure(t.Context(), rule, noon.Add(-time.Hour), noon)
		require.NoError(t, err)
		require.Equal(t, 1, asked, "%s asks once", measure)
	}
	require.Len(t, seen, len(alertMeasures))
}

func TestRule_Values(t *testing.T) {
	made := []any{uint64(0), math.NaN()}
	r := &Reader{Tenant: "t", Limits: ReadLimits, Clock: testkit.Clock(noon), Conn: func(context.Context) (Querier, error) {
		return queries(func(context.Context, string, ...any) (driver.Rows, error) {
			return &madeRows{rows: [][]any{made}}, nil
		}), nil
	}}
	value := func(measure string) *float64 {
		v, err := r.Measure(t.Context(), domain.AlertRule{Measure: measure, Window: 30}, noon.Add(-30*time.Minute), noon)
		require.NoError(t, err)
		return v
	}
	for _, m := range []string{domain.ErrorRate, domain.LatencyP95, domain.FirstByteP95, domain.ScoreAverage} {
		require.Nil(t, value(m), "%s of nothing is no value", m)
	}
	made = []any{uint64(0), 0.0}
	for _, m := range []string{domain.CostPerHour, domain.CallsPerMinute} {
		v := value(m)
		require.NotNil(t, v, m)
		require.Zero(t, *v, "no calls cost nothing: that is known")
	}
	made = []any{uint64(60), 12.0}
	for m, want := range map[string]float64{domain.ErrorRate: 0.2, domain.LatencyP95: 12, domain.FirstByteP95: 12, domain.CostPerHour: 24,
		domain.CallsPerMinute: 0.4, domain.ScoreAverage: 12} {
		v := value(m)
		require.NotNil(t, v, m)
		require.InDelta(t, want, *v, 1e-9, m)
	}
}

// The runner has to know a rule that asks for too much from a store that is away.
func TestRule_PastABound_IsNoStoreThatIsAway(t *testing.T) {
	var fault error
	r := &Reader{Tenant: "t", Limits: ReadLimits, Clock: testkit.Clock(noon), Conn: func(context.Context) (Querier, error) {
		return queries(func(context.Context, string, ...any) (driver.Rows, error) { return nil, fault }), nil
	}}
	for code, past := range map[int32]bool{158: true, 159: true, 241: true, 307: true, 396: true, 60: false} {
		fault = &clickhouse.Exception{Code: code, Message: "hush"}
		_, err := r.Measure(t.Context(), domain.AlertRule{Measure: domain.ErrorRate, Window: 1}, noon.Add(-time.Minute), noon)
		require.Error(t, err)
		require.Equal(t, past, PastBound(err), code)
		require.NotContains(t, err.Error(), "hush")
	}
	_, err := r.Now(t.Context())
	require.Error(t, err)
	r.Conn = func(context.Context) (Querier, error) {
		return queries(func(context.Context, string, ...any) (driver.Rows, error) { return &madeRows{}, nil }), nil
	}
	_, err = r.Now(t.Context())
	require.Error(t, err, "no answer is no time")
	_, err = r.Measure(t.Context(), domain.AlertRule{Measure: strings.Repeat("x", 3), Window: 1}, noon.Add(-time.Minute), noon)
	require.Error(t, err, "a measure that nobody knows is no statement")
}
