package chq

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/instance"
	"github.com/iRavenIO/odin/pkg/logx"
)

// Querier runs a reading statement. A *ch.Conn is one.
type Querier interface {
	Query(ctx context.Context, query string, args ...any) (driver.Rows, error)
}

// Limits bound every reading statement: how long it runs, how many rows it reads and how much memory it takes.
// Bytes bounds what it reads of the columns, unpacked; 0 is no such bound.
type Limits struct {
	Time                time.Duration
	Rows, Memory, Bytes uint64
	// more are further settings of the store.
	more clickhouse.Settings
}

// ReadLimits are the bounds of the routes..
var ReadLimits = Limits{Time: 20 * time.Second, Rows: 200_000_000, Memory: 1 << 30}

// Reader reads for the routes of the query service. Every statement of it names the tenant of the installation,
// sends every value as a parameter of its own, apart from the text, and runs under Limits.
type Reader struct {
	// Conn gives the connection to the trace store that is set now.
	Conn   func(ctx context.Context) (Querier, error)
	Tenant string
	// In is the installation, whose database is read.
	In     instance.Name
	Limits Limits
	// Bounds bound the statements of a search; without them SearchLimits do.
	Bounds *Limits
	// Clock says what time it is when a statement asks which rows and which content have ended.
	Clock clock.Clock
}

// args collects the parameters of one statement.
type args []any

// text, number and list add a parameter and give the place it has in the statement.
func (a *args) add(value any, form string) string {
	name := fmt.Sprintf("p%d", len(*a)+1)
	*a = append(*a, clickhouse.Named(name, value))
	return "{" + name + ":" + form + "}"
}

func (a *args) text(v string) string   { return a.add(v, "String") }
func (a *args) number(v uint64) string { return a.add(v, "UInt64") }
func (a *args) list(v []string) string { return a.add(v, "Array(String)") }
func (a *args) real(v float64) string  { return a.add(v, "Float64") }

// instant compares with a DateTime64(3): the time is sent in milliseconds, so that no part of a second is lost.
func (a *args) instant(t time.Time) string {
	return "fromUnixTimestamp64Milli(" + a.add(t.UnixMilli(), "Int64") + ")"
}

// pastBounds are the numbers of ClickHouse for a statement that a bound ended: too many rows, too long, too slow,
// too much memory, too many bytes, and too large a result.
var pastBounds = []int32{158, 159, 160, 241, 307, 396}

// errPastBound says of a failed read that a bound of the statement ended it, or that the store was silent for longer
// than the statement had.
var errPastBound = errors.New("chq: a bound of the statement was reached")

// unavailable is what a failed read becomes. What ClickHouse says is dropped here: it can hold the values of the
// statement, so it goes neither to the caller nor to a log.
func unavailable(ctx context.Context, err error) error {
	kind, number, past := logx.Word("refused"), 0, false
	var said *clickhouse.Exception
	switch {
	case errors.As(err, &said):
		number, past = int(said.Code), slices.Contains(pastBounds, said.Code)
	case errors.Is(err, context.Canceled):
		kind = "caller_left"
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		kind, past = "too_long", true
	}
	// The number is ClickHouse's own for the kind of refusal.
	logx.Event(ctx, "trace_store.read_failed", logx.ErrorKind(kind), logx.Count(number))
	answer := errs.New("store_unavailable", map[string]any{"store": "trace"})
	if past {
		return fmt.Errorf("%w: %w", errPastBound, answer)
	}
	return answer
}

// each runs a statement and gives every row to row, which scans it.
func (r *Reader) each(ctx context.Context, query string, a args, row func(driver.Rows) error) error {
	return r.run(ctx, r.Limits, query, a, row)
}

// run is each with other limits and further options of the statement.
func (r *Reader) run(ctx context.Context, l Limits, query string, a args, row func(driver.Rows) error, more ...clickhouse.QueryOption) error {
	conn, err := r.Conn(ctx)
	if err != nil {
		return unavailable(ctx, err)
	}
	// The server ends the statement at its limit. The wait here is a little longer, for a server that is silent.
	ctx, cancel := context.WithTimeout(ctx, l.Time+2*time.Second)
	defer cancel()
	settings := clickhouse.Settings{
		"max_execution_time": l.Time.Seconds(),
		"max_rows_to_read":   l.Rows,
		"max_memory_usage":   l.Memory,
		// At a bound the server refuses. It never answers with what it has, whatever its own settings say.
		"read_overflow_mode": "throw", "timeout_overflow_mode": "throw", "result_overflow_mode": "throw",
	}
	if l.Bytes > 0 {
		settings["max_bytes_to_read"] = l.Bytes
	}
	maps.Copy(settings, l.more)
	rows, err := conn.Query(clickhouse.Context(ctx, append(more, clickhouse.WithSettings(settings))...), strings.TrimSpace(Statement(r.In, query)), a...)
	if err != nil {
		return unavailable(ctx, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := row(rows); err != nil {
			return unavailable(ctx, err)
		}
	}
	if err := rows.Err(); err != nil {
		return unavailable(ctx, err)
	}
	return nil
}
