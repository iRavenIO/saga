package chq

import (
	"context"
	"errors"
	"slices"
	"time"
)

// Owned says whose a trace is, and until when its content and its rows are kept.
type Owned struct {
	Owner                  string
	ContentUntil, RowUntil time.Time
}

// OwnerOf is the owner of a trace whose first span has this user and this key.
func OwnerOf(user, key string) string {
	if user != "" {
		return "u:" + user
	}
	return "k:" + key
}

// Owners gives the owner of each of these traces that has a span, also of one whose time is over and that the
// store has not removed yet. Every row names the owner; of rows that name none, the first that was written counts.
//
// The owner is read from every row, so that a span sent again does not change it. The ends are read from the row of
// each span that was written last, since a merge leaves no other; of two written at the same moment, the earlier end.
func (s Spans) Owners(ctx context.Context, tenant string, traces []string) (map[string]Owned, error) {
	out := map[string]Owned{}
	for part := range slices.Chunk(traces, chunk) {
		rows, err := s.query(ctx, "SELECT trace, argMin(who, first), max(ends.1), max(ends.2) FROM (SELECT trace,"+
			" argMin(multiIf(owner != '', owner, user != '', concat('u:', user), concat('k:', key)), (owner = '', written_at, span)) AS who,"+
			" min((owner = '', written_at, span)) AS first,"+
			" argMax((content_until, row_until), (written_at, -toInt64(toUnixTimestamp(content_until)))) AS ends"+
			" FROM {saga}.span WHERE tenant = ? AND trace IN (?) GROUP BY trace, span) GROUP BY trace", tenant, part)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var trace string
			var o Owned
			if err := rows.Scan(&trace, &o.Owner, &o.ContentUntil, &o.RowUntil); err != nil {
				_ = rows.Close()
				return nil, err
			}
			out[trace] = o
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// SpanWriter is who wrote a span.
type SpanWriter struct{ Source, User, Key, Client string }

// Writers gives who wrote these spans of these traces, by trace and span.
func (s Spans) Writers(ctx context.Context, tenant string, traces, spans []string) (map[[2]string]SpanWriter, error) {
	out := map[[2]string]SpanWriter{}
	for part := range slices.Chunk(spans, chunk) {
		rows, err := s.query(ctx, "SELECT trace, span, w.1, w.2, w.3, w.4 FROM (SELECT trace, span,"+
			" argMin((source, user, key, client), written_at) AS w FROM {saga}.span WHERE tenant = ? AND trace IN (?) AND span IN (?) GROUP BY trace, span)", tenant, traces, part)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id [2]string
			var w SpanWriter
			if err := rows.Scan(&id[0], &id[1], &w.Source, &w.User, &w.Key, &w.Client); err != nil {
				_ = rows.Close()
				return nil, err
			}
			out[id] = w
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return nil, err
		}
	}
	return out, nil
}
