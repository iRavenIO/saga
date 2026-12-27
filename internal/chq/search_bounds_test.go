package chq

import (
	"context"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// settingsOf reads the settings that a statement is sent with. The driver keeps them to itself, so they are looked at
// through reflection.
func settingsOf(t *testing.T, ctx context.Context) map[string]string {
	t.Helper()
	v := reflect.ValueOf(ctx).Elem().FieldByName("val")
	require.True(t, v.IsValid(), "the statement has no settings")
	settings := v.Elem().FieldByName("settings")
	require.True(t, settings.IsValid(), "the driver keeps its settings elsewhere now")
	out := map[string]string{}
	for _, key := range settings.MapKeys() {
		out[key.String()] = fmt.Sprint(settings.MapIndex(key))
	}
	return out
}

var (
	readsTable  = regexp.MustCompile(`(FROM|JOIN) \{saga\}\.`)
	tenantFirst = regexp.MustCompile(`FROM \{saga\}\.\w+ FINAL WHERE tenant = \{(p\d+):String\} `)
)

// Every statement of a search names the tenant for each table and is bounded, whatever the settings of the store are.
func TestSearch_EachStatement_OfTheTenantAndBounded(t *testing.T) {
	m := &madeStore{traces: map[string]time.Time{"tr": noon.Add(-time.Minute)}}
	kinds := map[string]int{}
	r := m.reader(testkit.Clock(noon))
	r.Conn = func(context.Context) (Querier, error) {
		return queries(func(ctx context.Context, q string, args ...any) (driver.Rows, error) {
			values := map[string]any{}
			for _, a := range args {
				values[a.(driver.NamedValue).Name] = a.(driver.NamedValue).Value
			}
			found := tenantFirst.FindAllStringSubmatch(q, -1)
			require.Len(t, found, len(readsTable.FindAllString(q, -1)), "a table is read without its tenant: %s", q)
			for _, f := range found {
				require.Equal(t, "t", values[f[1]])
			}
			set := settingsOf(t, ctx)
			for _, name := range []string{"read_overflow_mode", "timeout_overflow_mode", "result_overflow_mode"} {
				require.Equal(t, "throw", set[name], "%s: %s", name, q)
			}
			bounds := []string{"max_execution_time", "max_rows_to_read", "max_memory_usage"}
			if strings.Contains(q, "hasToken") {
				bounds = append(bounds, "max_bytes_to_read", "max_result_rows")
				require.Equal(t, "0", set["use_query_condition_cache"])
			}
			for _, name := range bounds {
				n, err := strconv.ParseFloat(set[name], 64)
				require.NoError(t, err, name)
				require.Positive(t, n, name)
			}
			switch {
			case strings.HasPrefix(q, "SELECT "+traceColumns):
				kinds["traces"]++
			case strings.Contains(q, "FROM {saga}.score"):
				kinds["scores"]++
			case strings.Contains(q, "FROM {saga}.span"):
				kinds["places"]++
			}
			return m.query(ctx, q, args...)
		}), nil
	}
	got, err := r.Search(t.Context(), day(time.Hour), []string{"one", "two"}, nil, 10)
	require.NoError(t, err)
	require.Len(t, got.Found, 1)
	require.Equal(t, map[string]int{"traces": 1, "scores": 1, "places": 1}, kinds)
}

// An hour so full that only short pieces of it can be read in time does not end the search: a shorter piece has time
// left, and every answer that is not the whole one has a place to go on from, until the range is through.
func TestSearch_HeavyHour_IsReadInShorterPieces(t *testing.T) {
	for name, most := range map[string]time.Duration{"a few minutes are read in time": 8 * time.Minute, "nothing of it is": 0} {
		t.Run(name, func(t *testing.T) {
			clk := testkit.Clock(noon)
			from, to := noon.Add(-3*time.Hour), noon.Add(-2*time.Hour)
			m := &madeStore{traces: map[string]time.Time{
				"new": noon.Add(-30 * time.Minute), "inside": from.Add(30 * time.Minute), "old": noon.Add(-20 * time.Hour)}}
			r := m.reader(clk)
			r.Conn = func(context.Context) (Querier, error) {
				return queries(func(ctx context.Context, q string, args ...any) (driver.Rows, error) {
					if strings.HasPrefix(q, "SELECT "+traceColumns) {
						a, b := rangeOf(args)
						if a.Before(to) && b.After(from) && b.Sub(a) > most {
							spent, err := strconv.ParseFloat(settingsOf(t, ctx)["max_execution_time"], 64)
							require.NoError(t, err)
							clk.Add(time.Duration(spent * float64(time.Second)))
							return nil, &clickhouse.Exception{Code: 159}
						}
					}
					return m.query(ctx, q, args...)
				}), nil
			}
			found := map[string]bool{}
			var after *After
			whole := true
			for pages := 0; ; pages++ {
				require.Less(t, pages, 200, "the search does not get past the heavy hour")
				start := clk.Now()
				got, err := r.Search(t.Context(), day(24*time.Hour), []string{"word"}, after, 10)
				require.NoError(t, err)
				require.LessOrEqual(t, clk.Now().Sub(start), SearchLimits.Time)
				for _, f := range got.Found {
					found[f.Trace.Trace] = true
				}
				if got.Partial {
					whole = false
					require.NotNil(t, got.Next, "an answer that is not the whole one ends the search")
				}
				if got.Next == nil {
					break
				}
				after = got.Next
			}
			require.True(t, found["new"])
			require.True(t, found["old"], "what is older than the heavy hour is never reached")
			require.Equal(t, most > 0, found["inside"])
			if most == 0 {
				require.False(t, whole, "minutes were passed over and nothing says so")
			}
		})
	}
}

// rangeOf is the range of a statement on traces: the moment of the statement comes first, then the range.
func rangeOf(args []any) (from, to time.Time) {
	var times []time.Time
	for _, a := range args {
		if n, ok := a.(driver.NamedValue).Value.(int64); ok {
			times = append(times, time.UnixMilli(n).UTC())
		}
	}
	return times[1], times[2]
}
