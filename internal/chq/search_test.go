package chq

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/stretchr/testify/require"
)

// madeRows are rows that a test made up.
type madeRows struct {
	driver.Rows
	rows [][]any
	at   int
}

func (m *madeRows) Next() bool   { m.at++; return m.at <= len(m.rows) }
func (m *madeRows) Err() error   { return nil }
func (m *madeRows) Close() error { return nil }
func (m *madeRows) Scan(into ...any) error {
	for i, v := range m.rows[m.at-1] {
		if v != nil {
			reflect.ValueOf(into[i]).Elem().Set(reflect.ValueOf(v))
		}
	}
	return nil
}

// traceRow is a row of traceColumns: the id, when it began, and nothing else.
func traceRow(id string, at time.Time) []any {
	row := make([]any, strings.Count(traceColumns, ",")+1)
	row[0], row[1] = id, at
	return row
}

// madeStore answers a search as a store would that ends every statement on traces from before the time heavy.
type madeStore struct {
	heavy  time.Time
	code   int32
	traces map[string]time.Time
	// gone are the traces whose content no longer holds the words when the hits are read.
	gone map[string]bool
	// noHits is the bound that ends the statement that reads the hits, or 0.
	noHits int32
	// ranges are those of the statements that look for traces, in their order.
	ranges [][2]time.Time
	ask    func()
}

func (m *madeStore) query(_ context.Context, q string, args ...any) (driver.Rows, error) {
	var times []time.Time
	for _, a := range args {
		if n, ok := a.(driver.NamedValue).Value.(int64); ok {
			times = append(times, time.UnixMilli(n).UTC())
		}
	}
	switch {
	case strings.HasPrefix(q, "SELECT "+traceColumns):
		if m.ask != nil {
			m.ask()
		}
		// The moment of the statement comes first, then the range.
		from, to := times[1], times[2]
		m.ranges = append(m.ranges, [2]time.Time{from, to})
		if from.Before(m.heavy) {
			return nil, &clickhouse.Exception{Code: m.code}
		}
		out := &madeRows{}
		for id, at := range m.traces {
			if !at.Before(from) && at.Before(to) {
				out.rows = append(out.rows, traceRow(id, at))
			}
		}
		return out, nil
	case strings.Contains(q, "FROM {saga}.span"):
		if m.noHits != 0 {
			return nil, &clickhouse.Exception{Code: m.noHits}
		}
		out := &madeRows{}
		for id := range m.traces {
			if !m.gone[id] {
				out.rows = append(out.rows, []any{id, "a", "input", "text"})
			}
		}
		return out, nil
	}
	return &madeRows{}, nil
}

type queries func(ctx context.Context, q string, args ...any) (driver.Rows, error)

func (f queries) Query(ctx context.Context, q string, args ...any) (driver.Rows, error) {
	return f(ctx, q, args...)
}

func (m *madeStore) reader(clk *testkit.FakeClock) *Reader {
	return &Reader{Conn: func(context.Context) (Querier, error) { return queries(m.query), nil }, Tenant: "t",
		Limits: ReadLimits, Clock: clk}
}

var noon = time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

func day(before time.Duration) domain.Filter {
	return domain.Filter{From: noon.Add(-before), To: noon}
}

// Whatever ends a statement early (rows, time, a slow read, memory, bytes), the search is partial and not short.
func TestSearch_PastABound_SaysPartial(t *testing.T) {
	for _, code := range []int32{158, 159, 160, 241, 307, 396} {
		m := &madeStore{heavy: noon.Add(time.Hour), code: code}
		got, err := m.reader(testkit.Clock(noon)).Search(t.Context(), day(24*time.Hour), []string{"word"}, nil, 10)
		require.NoError(t, err, code)
		require.True(t, got.Partial, code)
		require.Empty(t, got.Found)
		// Nothing was found, and the search can still go on.
		require.NotNil(t, got.Next, code)
		require.Less(t, len(m.ranges), 10, "the bound was tried again and again")
	}
	// Any other refusal is one: no answer is made of it.
	m := &madeStore{heavy: noon.Add(time.Hour), code: 62}
	_, err := m.reader(testkit.Clock(noon)).Search(t.Context(), day(24*time.Hour), []string{"word"}, nil, 10)
	require.True(t, errs.Is(err, "store_unavailable"), "%v", err)
}

// What was found before the bound is answered, and the search goes on where it ended.
func TestSearch_PastABound_KeepsWhatItFound(t *testing.T) {
	heavy := noon.Add(-10 * time.Hour)
	m := &madeStore{heavy: heavy, code: 158, traces: map[string]time.Time{"new": noon.Add(-2 * time.Hour), "old": noon.Add(-20 * time.Hour)}}
	r := m.reader(testkit.Clock(noon))
	got, err := r.Search(t.Context(), day(24*time.Hour), []string{"word"}, nil, 10)
	require.NoError(t, err)
	require.Len(t, got.Found, 1)
	require.Equal(t, "new", got.Found[0].Trace.Trace)
	require.True(t, got.Partial)
	require.NotNil(t, got.Next)
	require.False(t, got.Next.At.Before(heavy.Add(-leastPiece)), "more than the least piece was passed over")
	require.True(t, got.Next.At.Before(noon.Add(-8*time.Hour)), "a shorter range was not tried: %s", got.Next.At)

	m.heavy, m.ranges = time.Time{}, nil
	got, err = r.Search(t.Context(), day(24*time.Hour), []string{"word"}, got.Next, 10)
	require.NoError(t, err)
	require.Len(t, got.Found, 1)
	require.Equal(t, "old", got.Found[0].Trace.Trace)
	require.False(t, got.Partial)
	require.Nil(t, got.Next)
}

// The places of the words can be more than the store may read. The traces are answered then, and that it is not all.
func TestSearch_HitsPastABound_SaysPartial(t *testing.T) {
	m := &madeStore{traces: map[string]time.Time{"tr": noon.Add(-time.Minute)}, noHits: 241}
	got, err := m.reader(testkit.Clock(noon)).Search(t.Context(), day(time.Hour), []string{"word"}, nil, 10)
	require.NoError(t, err)
	require.True(t, got.Partial)
	require.Len(t, got.Found, 1)
	require.Equal(t, []Hit{}, got.Found[0].Hits)
	m.noHits = 62
	_, err = m.reader(testkit.Clock(noon)).Search(t.Context(), day(time.Hour), []string{"word"}, nil, 10)
	require.Error(t, err)
}

// The range is looked at from its end to its beginning with no gap, and no further than the page needs.
func TestSearch_NewestFirst_StopsWhenThePageIsFull(t *testing.T) {
	m := &madeStore{}
	r := m.reader(testkit.Clock(noon))
	_, err := r.Search(t.Context(), day(400*24*time.Hour), []string{"word"}, nil, 10)
	require.NoError(t, err)
	edge := noon
	for _, w := range m.ranges {
		require.Equal(t, edge, w[1])
		edge = w[0]
	}
	require.Equal(t, noon.Add(-400*24*time.Hour), edge)
	require.Less(t, len(m.ranges), 20)

	m = &madeStore{traces: map[string]time.Time{"a": noon.Add(-time.Minute), "b": noon.Add(-time.Minute)}}
	got, err := m.reader(testkit.Clock(noon)).Search(t.Context(), day(400*24*time.Hour), []string{"word"}, nil, 1)
	require.NoError(t, err)
	require.Len(t, got.Found, 1)
	require.NotNil(t, got.Next)
	require.False(t, got.Partial, "a full page is not a search that was ended")
	require.Len(t, m.ranges, 1)
}

// The time is that of the whole search, however many statements it takes.
func TestSearch_TimeIsForAllStatements(t *testing.T) {
	clk := testkit.Clock(noon)
	m := &madeStore{ask: func() { clk.Add(5 * time.Second) }}
	got, err := m.reader(clk).Search(t.Context(), day(400*24*time.Hour), []string{"word"}, nil, 10)
	require.NoError(t, err)
	require.True(t, got.Partial)
	require.NotNil(t, got.Next)
	require.Len(t, m.ranges, 3)
}

// Content can end, or a span be written again, between the two statements. Then the trace is not answered.
func TestSearch_NoLongerHoldsTheWords_LeftOut(t *testing.T) {
	m := &madeStore{traces: map[string]time.Time{"stays": noon.Add(-time.Minute), "ended": noon.Add(-time.Minute)},
		gone: map[string]bool{"ended": true}}
	got, err := m.reader(testkit.Clock(noon)).Search(t.Context(), day(time.Hour), []string{"word"}, nil, 10)
	require.NoError(t, err)
	require.Len(t, got.Found, 1)
	require.Equal(t, "stays", got.Found[0].Trace.Trace)
}

// The first moment of a trace can change while the search goes from one piece of the range to the next.
func TestSearch_MovedBetweenPieces_FoundOnce(t *testing.T) {
	m := &madeStore{traces: map[string]time.Time{"moves": noon.Add(-time.Minute)}}
	m.ask = func() {
		if len(m.ranges) == 1 {
			m.traces["moves"] = noon.Add(-2 * time.Hour)
		}
	}
	got, err := m.reader(testkit.Clock(noon)).Search(t.Context(), day(24*time.Hour), []string{"word"}, nil, 10)
	require.NoError(t, err)
	require.Greater(t, len(m.ranges), 1)
	require.Len(t, got.Found, 1)
}

// A caller who leaves is not a bound.
func TestSearch_CallerLeaves_NoAnswer(t *testing.T) {
	ctx, leave := context.WithCancel(t.Context())
	r := &Reader{Conn: func(context.Context) (Querier, error) {
		return queries(func(ctx context.Context, _ string, _ ...any) (driver.Rows, error) {
			leave()
			return nil, ctx.Err()
		}), nil
	}, Tenant: "t", Limits: ReadLimits, Clock: testkit.Clock(noon)}
	_, err := r.Search(ctx, day(time.Hour), []string{"word"}, nil, 10)
	require.Error(t, err)
}
