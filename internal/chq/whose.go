package chq

import (
	"context"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// Whose is who wrote a trace: its first user, and the keys of its spans, at most two.
type Whose struct {
	User string
	Keys []string
}

// mostShowing is how many of the traces that show one file are looked at.
const mostShowing = 20

// Whose gives that of each of these traces.
func (r *Reader) Whose(ctx context.Context, traces []string) (map[string]Whose, error) {
	var a args
	q := "SELECT trace, argMinIf(user, (written_at, span), user != ''), groupUniqArray(2)(key) FROM {saga}.span WHERE tenant = " +
		a.text(r.Tenant) + " AND trace IN " + a.list(traces) + " GROUP BY trace"
	out := map[string]Whose{}
	err := r.each(ctx, q, a, func(rows driver.Rows) error {
		var trace string
		var w Whose
		err := rows.Scan(&trace, &w.User, &w.Keys)
		out[trace] = w
		return err
	})
	return out, err
}

// Showing gives the traces that show a file now.
func (r *Reader) Showing(ctx context.Context, sha, typ string) (traces []string, err error) {
	var a args
	q := "SELECT DISTINCT trace FROM {saga}.span WHERE tenant = " + a.text(r.Tenant) + " AND content_until > " + a.instant(r.Clock.Now()) +
		" AND has(media, " + a.text("odin-media://"+sha+"/"+typ) + ") LIMIT " + a.number(mostShowing)
	err = r.each(ctx, q, a, func(rows driver.Rows) error {
		var t string
		err := rows.Scan(&t)
		traces = append(traces, t)
		return err
	})
	return traces, err
}

// Said says whether a tree holds content: of a span, or a comment of a score.
func (t *Tree) Said() bool {
	for _, s := range t.Spans {
		if c := s.Content; c != nil && (c.Input != "" || c.Output != "" || len(c.Media) > 0) {
			return true
		}
	}
	for _, s := range t.Scores {
		if s.Comment != nil && *s.Comment != "" {
			return true
		}
	}
	return false
}
