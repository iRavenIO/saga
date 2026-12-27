package chq

import (
	"context"
	"math"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// Measures are what the overview says of a set of calls. A percentile of no calls is absent from a chart, so it
// is null and not 0.
type Measures struct {
	Calls      uint64  `json:"calls"`
	Credits    uint64  `json:"credits"`
	Errors     uint64  `json:"errors"`
	P50Ms      *uint32 `json:"p50_ms"`
	P95Ms      *uint32 `json:"p95_ms"`
	FirstP95Ms *uint32 `json:"first_p95_ms"`
}

// Point is the measures of one step, which begins at T.
type Point struct {
	T time.Time `json:"t"`
	Measures
}

// Ranked is one of the names, models or users with the most calls.
type Ranked struct {
	Value   string `json:"value"`
	Calls   uint64 `json:"calls"`
	Credits uint64 `json:"credits"`
	Errors  uint64 `json:"errors"`
}

// Overview is the answer of the overview.
type Overview struct {
	Series []Point  `json:"series"`
	Totals Measures `json:"totals"`
	Top    struct {
		Names  []Ranked `json:"names"`
		Models []Ranked `json:"models"`
		Users  []Ranked `json:"users"`
	} `json:"top"`
}

const (
	measures = "count(), sum(credits), countIf(status = 'error'), quantile(0.5)(ms), quantile(0.95)(ms), " +
		"countIf(first_ms > 0), quantileIf(0.95)(first_ms, first_ms > 0)"
	// mostRanked is the length of each list of the top.
	mostRanked = 10
)

// calls is the rows the overview is made from: the calls of the tenant in the range that have not ended. FINAL
// counts a span that was written twice once. No column of content is read.
func (r *Reader) calls(a *args, from, to time.Time) string {
	return " FROM {saga}.span FINAL WHERE tenant = " + a.text(r.Tenant) + " AND row_until > " + a.instant(r.Clock.Now()) +
		" AND at >= " + a.instant(from) + " AND at < " + a.instant(to) + " AND kind = 'call'"
}

func scanMeasures(rows driver.Rows, m *Measures, before ...any) error {
	var p50, p95, first float64
	var firsts uint64
	if err := rows.Scan(append(before, &m.Calls, &m.Credits, &m.Errors, &p50, &p95, &firsts, &first)...); err != nil {
		return err
	}
	ms := func(v float64) *uint32 {
		n := uint32(math.Round(v))
		return &n
	}
	if m.Calls > 0 {
		m.P50Ms, m.P95Ms = ms(p50), ms(p95)
	}
	if firsts > 0 {
		m.FirstP95Ms = ms(first)
	}
	return nil
}

// Overview measures the calls from from to to, in one point for each step of UTC that the range touches, also
// for a step without a call. The caller bounds the number of steps.
func (r *Reader) Overview(ctx context.Context, from, to time.Time, step time.Duration) (*Overview, error) {
	out := &Overview{Series: []Point{}}
	at := map[int64]int{}
	for t := from.UTC().Truncate(step); t.Before(to); t = t.Add(step) {
		at[t.UnixMilli()] = len(out.Series)
		out.Series = append(out.Series, Point{T: t})
	}

	var a args
	width := a.add(step.Milliseconds(), "Int64")
	q := "SELECT intDiv(toUnixTimestamp64Milli(at), " + width + ") * " + width + " AS b, " + measures +
		r.calls(&a, from, to) + " GROUP BY b"
	err := r.each(ctx, q, a, func(rows driver.Rows) error {
		var b int64
		var m Measures
		if err := scanMeasures(rows, &m, &b); err != nil {
			return err
		}
		if i, ok := at[b]; ok {
			out.Series[i].Measures = m
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	a = nil
	q = "SELECT " + measures + r.calls(&a, from, to)
	err = r.each(ctx, q, a, func(rows driver.Rows) error { return scanMeasures(rows, &out.Totals) })
	if err != nil {
		return nil, err
	}

	// The column is one of these three words.
	for _, top := range []struct {
		column string
		to     *[]Ranked
	}{{"name", &out.Top.Names}, {"model", &out.Top.Models}, {"user", &out.Top.Users}} {
		a = nil
		q = "SELECT toString(" + top.column + ") AS v, count() AS n, sum(credits), countIf(status = 'error')" +
			r.calls(&a, from, to) + " AND " + top.column + " != '' GROUP BY v ORDER BY n DESC, v LIMIT " + a.number(mostRanked)
		*top.to = []Ranked{}
		err = r.each(ctx, q, a, func(rows driver.Rows) error {
			var v Ranked
			err := rows.Scan(&v.Value, &v.Calls, &v.Credits, &v.Errors)
			*top.to = append(*top.to, v)
			return err
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
