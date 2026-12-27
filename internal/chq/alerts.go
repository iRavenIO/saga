package chq

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/saga/internal/domain"
)

// AlertLimits bound the statement of an alert rule. Up to a hundred of them run one after the other in a minute, and
// the lists need the store meanwhile, so each has less than a list and only a part of the processors.
var AlertLimits = Limits{Time: 4 * time.Second, Rows: 200_000_000, Memory: 512 << 20, Bytes: 4 << 30, more: clickhouse.Settings{
	"max_threads": 2, "max_result_rows": 1,
}}

var errMeasure = errors.New("chq: no such measure")

// measure is how the value of a rule is read: how many rows it is made from, a number of these rows, and what the
// value is. The texts are from this list alone.
type measure struct {
	rows, number string
	value        func(rows, number, minutes float64) float64
	// zero says that without rows the value is known to be 0 and not missing.
	zero bool
}

func asIs(_, number, _ float64) float64 { return number }

var callMeasures = map[string]measure{
	domain.ErrorRate:    {rows: "count()", number: "countIf(status = 'error')", value: func(rows, n, _ float64) float64 { return n / rows }},
	domain.LatencyP95:   {rows: "count()", number: "quantile(0.95)(ms)", value: asIs},
	domain.FirstByteP95: {rows: "countIf(first_ms > 0)", number: "quantileIf(0.95)(first_ms, first_ms > 0)", value: asIs},
	domain.CostPerHour: {rows: "count()", number: "sum(credits + guard_credits)", zero: true,
		value: func(_, n, minutes float64) float64 { return n * 60 / minutes }},
	domain.CallsPerMinute: {rows: "count()", number: "count()", zero: true,
		value: func(_, n, minutes float64) float64 { return n / minutes }},
}

// PastBound says whether a read failed at a bound of its own statement, and not for a store that is away.
func PastBound(err error) bool { return errors.Is(err, errPastBound) }

// Now is the time of the trace store, by which all work on the alert rules goes.
func (r *Reader) Now(ctx context.Context) (time.Time, error) {
	var now time.Time
	err := r.run(ctx, AlertLimits, "SELECT now64(3)", nil, func(row driver.Rows) error { return row.Scan(&now) })
	if err == nil && now.IsZero() {
		return now, errs.New("store_unavailable", map[string]any{"store": "trace"})
	}
	return now.UTC(), err
}

// Measure gives the value of a rule over the window from from to to, or nil when the window has nothing to measure. A
// call is in the window in which it ended, and one whose row was over at the end of the window is not read.
func (r *Reader) Measure(ctx context.Context, rule domain.AlertRule, from, to time.Time) (*float64, error) {
	var a args
	m, q := measure{}, ""
	if rule.Measure == domain.ScoreAverage {
		m = measure{rows: "count()", number: "avg(value_number)", value: asIs}
		q = "{saga}.score FINAL WHERE tenant = " + a.text(r.Tenant) + " AND config = " + a.text(rule.Filter.Config) +
			" AND removed = 0 AND value_text = '' AND at >= " + a.instant(from) + " AND at < " + a.instant(to)
	} else {
		var known bool
		if m, known = callMeasures[rule.Measure]; !known {
			return nil, errMeasure
		}
		// The table is in the order of the ends, so the store reads the window and not the month.
		q = "{saga}.call_end FINAL WHERE tenant = " + a.text(r.Tenant) + " AND ended >= " + a.instant(from) + " AND ended < " + a.instant(to) +
			" AND row_until > " + a.instant(to) + of(&a, rule.Filter)
	}
	var rows uint64
	var number float64
	err := r.run(ctx, AlertLimits, "SELECT "+m.rows+", toFloat64("+m.number+") FROM "+q, a, func(row driver.Rows) error {
		return row.Scan(&rows, &number)
	})
	if err != nil {
		return nil, err
	}
	value := 0.0
	switch {
	case rows > 0:
		value = m.value(float64(rows), number, float64(rule.Window))
	case !m.zero:
		return nil, nil
	}
	return &value, nil
}

// of is the condition of the filter of a rule on one call.
func of(a *args, f domain.AlertFilter) string {
	var b strings.Builder
	for _, c := range []struct {
		column string
		values []string
	}{{"name", f.Name}, {"model", f.Model}, {"provider", f.Provider}} {
		if len(c.values) > 0 {
			b.WriteString(" AND has(" + a.list(c.values) + ", " + c.column + ")")
		}
	}
	for _, name := range slices.Sorted(maps.Keys(f.Tags)) {
		key := a.text(name)
		b.WriteString(" AND mapContains(tags, " + key + ") AND tags[" + key + "] = " + a.text(f.Tags[name]))
	}
	return b.String()
}
