package chq

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/ext"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/iRavenIO/saga/internal/domain"
)

// Hit is a span of a found trace, the side its first word is on, and the text around it.
type Hit struct {
	Span    string `json:"span"`
	Side    string `json:"side"`
	Snippet string `json:"snippet"`
}

// Found is a trace that a search found.
type Found struct {
	Trace
	Hits []Hit `json:"hits"`
}

// Results is one page of a search. Partial says that a bound ended it, or that a part of the range could not be looked
// at. Next is the place where the search goes on, or nil when the range is through; a partial page always has one.
type Results struct {
	Found   []Found
	Partial bool
	Next    *After
}

// SearchLimits bound the statements of a search. The time is for all that look for traces together, and the same again
// for the one that reads the places. Content is large, so the bytes are bounded too.
var SearchLimits = Limits{Time: 12 * time.Second, Rows: 200_000_000, Memory: 1 << 30, Bytes: 16 << 30}

const (
	// mostHits is the most spans shown of one found trace.
	mostHits = 5
	// A search looks at the last hour of its range first and then at a piece twice as long each time, so a page that
	// fills soon reads little. When a piece is more than the store may read, it is tried in smaller ones down to
	// leastPiece, and only after calm pieces that went well do they grow again.
	firstPiece, leastPiece = time.Hour, time.Minute
	calm                   = 8
	// mostPieces bounds the statements of one search.
	mostPieces = 64
	// both is the content of a span as the index ix_text has it.
	both = "concat(input, ' ', output)"
)

// Search gives, as Traces does, the traces that pass the filter and have a span whose input or output holds every
// word, limit of them at most.
//
// ClickHouse writes a statement into its logs with the values of its parameters. A word can be a secret, so the words
// go to it as a table beside the statement, which it does not write down.
func (r *Reader) Search(ctx context.Context, f domain.Filter, words []string, after *After, limit int) (Results, error) {
	bounds := SearchLimits
	if r.Bounds != nil {
		bounds = *r.Bounds
	}
	start := r.Clock.Now()
	var traces []Trace
	partial := false
	edge, piece, wait := f.To, firstPiece, 0
	if after != nil {
		if after.At.Before(edge) {
			// The place itself can share its moment with others.
			edge = after.At.Add(time.Millisecond)
		}
		if after.Piece > 0 {
			// The page before had come down to this. To begin with an hour again could end where it did.
			piece = max(after.Piece, leastPiece)
		}
	}
	for n := 0; edge.After(f.From) && len(traces) <= limit; n++ {
		left := bounds.Time - r.Clock.Now().Sub(start)
		if left < bounds.Time/64 || n == mostPieces {
			partial = true
			break
		}
		l := bounds
		// Half of what is left, so that a piece that takes too long leaves time for a shorter one.
		l.Time = left / 2
		part := f
		part.From, part.To = edge.Add(-piece), edge
		if part.From.Before(f.From) {
			part.From = f.From
		}
		got, err := r.holders(ctx, l, part, words, after, limit+1-len(traces))
		if errors.Is(err, errPastBound) {
			if width := part.To.Sub(part.From); width > leastPiece {
				piece, wait = max(width/8, leastPiece), calm
				continue
			}
			partial = true
			if l.Time >= bounds.Time/8 {
				// Not even the shortest piece can be read in good time. The search goes on behind it, and the page says
				// that it is not whole. With less time than this it is tried once more, by the next page.
				edge = part.From
			}
			break
		}
		if err != nil {
			return Results{}, err
		}
		traces, edge = append(traces, got...), part.From
		if wait--; wait < 0 {
			piece *= 2
		}
	}
	out := Results{Found: []Found{}, Partial: partial}
	if len(traces) > limit {
		traces = traces[:limit]
		out.Next = &After{At: traces[limit-1].FirstAt, ID: traces[limit-1].Trace}
	} else if partial {
		// No trace has an empty id, so this is the moment before the edge.
		out.Next = &After{At: edge, Piece: piece}
	}
	if len(traces) == 0 {
		return out, nil
	}
	if err := r.values(ctx, traces); err != nil {
		return Results{}, err
	}
	hits, err := r.hits(ctx, bounds, f, words, traces)
	past := errors.Is(err, errPastBound)
	if err != nil && !past {
		return Results{}, err
	}
	if past {
		out.Partial = true
		if out.Next == nil {
			out.Next = &After{At: edge}
		}
	}
	for _, t := range traces {
		// A trace that no longer holds the words, since its content ended or was sent again meanwhile, is not found.
		if places := hits[t.Trace]; past || len(places) > 0 {
			out.Found = append(out.Found, Found{Trace: t, Hits: append([]Hit{}, places...)})
			delete(hits, t.Trace) // and one that moved from one piece into the next is found once
		}
	}
	return out, nil
}

// holders gives the traces of one piece of the range, newest first. The spans are looked for in these traces alone,
// which is what the table of spans is sorted by.
func (r *Reader) holders(ctx context.Context, l Limits, f domain.Filter, words []string, after *After, limit int) ([]Trace, error) {
	var a args
	now := r.Clock.Now()
	q := "SELECT " + traceColumns + " FROM {saga}.trace FINAL WHERE " + listed(&a, r.Tenant, now, f, after) +
		" AND trace IN (SELECT trace FROM {saga}.span FINAL WHERE " + r.holding(&a, words, f, now) +
		" AND trace IN (SELECT trace FROM {saga}.trace FINAL WHERE " + listed(&a, r.Tenant, now, f, after) + "))" +
		" ORDER BY first_at DESC, trace DESC LIMIT " + a.number(uint64(limit))
	var out []Trace
	err := r.sought(ctx, l, words, limit, q, a, func(rows driver.Rows) error {
		var t Trace
		err := t.scan(rows)
		out = append(out, t)
		return err
	})
	return out, err
}

// sought runs a statement of a search with its words beside it. The server is told to look at the newest row of a span
// also where the index leaves that row out.
func (r *Reader) sought(ctx context.Context, l Limits, words []string, most int, q string, a args, row func(driver.Rows) error) error {
	table, err := ext.NewTable("words", ext.Column("n", "UInt8"), ext.Column("word", "String"))
	if err != nil {
		return unavailable(ctx, err)
	}
	for i, w := range words {
		if err := table.Append(uint8(i), w); err != nil {
			return unavailable(ctx, err)
		}
	}
	l.more = clickhouse.Settings{
		"max_result_rows":           most,
		"use_skip_indexes_if_final": 1, "use_skip_indexes_if_final_exact_mode": 1,
		// The cache of conditions writes them into a log of the server, with the words in them.
		"use_query_condition_cache": 0,
	}
	return r.run(ctx, l, q, a, row, clickhouse.WithExternalTable(table))
}

// holding is the condition of the spans whose content, while it is kept, holds every word. No span of a trace began
// before the trace.
func (r *Reader) holding(a *args, words []string, f domain.Filter, now time.Time) string {
	c := []string{"tenant = " + a.text(r.Tenant), "row_until > " + a.instant(now), "content_until > " + a.instant(now),
		"at >= " + a.instant(f.From)}
	for i := range words {
		c = append(c, "hasToken("+plain(both)+", "+word(i)+")")
	}
	return strings.Join(c, " AND ")
}

// hits gives of each found trace its first spans that hold the words.
func (r *Reader) hits(ctx context.Context, l Limits, f domain.Filter, words []string, traces []Trace) (map[string][]Hit, error) {
	ids := make([]string, len(traces))
	for i, t := range traces {
		ids[i] = t.Trace
	}
	var a args
	inInput := "hasToken(" + plain("input") + ", " + word(0) + ")"
	q := "SELECT trace, span, if(" + inInput + ", 'input', 'output'), if(" + inInput + ", " + around("input") + ", " +
		around("output") + ") FROM {saga}.span FINAL WHERE " +
		r.holding(&a, words, f, r.Clock.Now()) + " AND trace IN " + a.list(ids) +
		" ORDER BY trace, at, span LIMIT " + a.number(mostHits) + " BY trace"
	out := map[string][]Hit{}
	err := r.sought(ctx, l, words, mostHits*len(ids), q, a, func(rows driver.Rows) error {
		var trace string
		var h Hit
		if err := rows.Scan(&trace, &h.Span, &h.Side, &h.Snippet); err != nil {
			return err
		}
		out[trace] = append(out[trace], h)
		return nil
	})
	return out, err
}
