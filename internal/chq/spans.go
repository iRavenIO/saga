package chq

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/instance"
	"github.com/iRavenIO/saga/internal/domain"
)

// Row is one row of saga.span: a span and what the writer adds to it.
type Row struct {
	*domain.Span
	Level string
	// Owner is whose the trace is, as OwnerOf gives it.
	Owner                             string
	WrittenAt, ContentUntil, RowUntil time.Time
}

// The columns that this version writes. An insert names them, so that it goes on working when a later version adds a
// column. The code that makes the values stands below each list and has the same order and the same lines.
var (
	spanInto = []string{"tenant", "trace", "span", "parent", "session", "kind", "name", "source", "at", "ms", "first_ms",
		"status", "code", "user", "groups", "key", "client", "caller", "model_name", "model", "provider", "route",
		"door", "rule", "policy", "cached", "stream", "tries", "guards", "prompt_name",
		"prompt_version", "input_token", "cached_input_token", "cache_write_token", "output_token", "reasoning_token", "image",
		"audio_second", "video_second", "character", "request", "credits", "guard_credits", "tags", "meta",
		"input", "output", "media", "cut", "level", "written_at", "content_until", "row_until",
		"held_credits", "ceiling_kind", "ceiling_window", "withheld", "stands_for", "owner"}
	mediaInto = []string{"sha", "type", "bytes", "until"}
)

// Columns are the names of the columns that Insert, Files and Scores write, by table. A test holds them against the
// tables.
func Columns() map[string][]string {
	return map[string][]string{"span": spanInto, "media": mediaInto, "score": scoreInto}
}

// values gives a value for each name of spanInto. Text goes in a native column and is never part of a statement.
func (r Row) values() []any {
	flag := func(b bool) uint8 {
		if b {
			return 1
		}
		return 0
	}
	list := func(l []string) []string { return append([]string{}, l...) }
	pairs := func(p map[string]string) map[string]string {
		if p == nil {
			return map[string]string{}
		}
		return p
	}
	s, u := r.Span, r.Usage
	var ceiling domain.Ceiling
	if s.Ceiling != nil {
		ceiling = *s.Ceiling
	}
	return []any{s.Tenant, s.Trace, s.Facts.Span, s.Parent, s.Session, s.Kind, s.Name, s.Source, s.At, s.Ms, s.FirstMs,
		s.Status, s.Code, s.User, list(s.Groups), s.Key, s.Client, s.Caller, s.ModelName, s.Model, s.Provider, s.Route,
		s.Door, s.Rule, s.Policy, flag(s.Cached), flag(s.Stream), string(s.Tries), string(s.Guards), s.PromptName,
		s.PromptVersion, u.InputToken, u.CachedInputToken, u.CacheWriteToken, u.OutputToken, u.ReasoningToken, u.Image,
		u.AudioSecond, u.VideoSecond, u.Character, u.Request, s.Credits, s.GuardCredits, pairs(s.Tags), pairs(s.Meta),
		s.Input, s.Output, list(s.Media), list(s.Cut), r.Level, r.WrittenAt, r.ContentUntil, r.RowUntil,
		s.HeldCredits, ceiling.Kind, ceiling.Window, flag(s.Withheld), s.StandsFor, r.Owner}
}

// Spans writes and reads spans in the trace store.
type Spans struct {
	Conn *ch.Conn
	// In is the installation, whose database is written and read.
	In instance.Name
}

func (s Spans) table(name string) string { return Statement(s.In, "{saga}."+name) }

func (s Spans) exec(ctx context.Context, text string, args ...any) error {
	return s.Conn.Exec(ctx, Statement(s.In, text), args...)
}

func (s Spans) query(ctx context.Context, text string, args ...any) (driver.Rows, error) {
	return s.Conn.Query(ctx, Statement(s.In, text), args...)
}

// Insert sends the rows in one batch.
func (s Spans) Insert(ctx context.Context, rows []Row) error {
	values := make([][]any, len(rows))
	for i, r := range rows {
		values[i] = r.values()
	}
	return s.Conn.InsertInto(ctx, s.table("span"), spanInto, values)
}

// File is one row of saga.media: a file that a span refers to, and until when.
type File struct {
	SHA, Type string
	Bytes     uint64
	Until     time.Time
}

// values gives a value for each name of mediaInto.
func (f File) values() []any { return []any{f.SHA, f.Type, f.Bytes, f.Until} }

// Files sends the rows of saga.media in one batch.
func (s Spans) Files(ctx context.Context, files []File) error {
	values := make([][]any, len(files))
	for i, f := range files {
		values[i] = f.values()
	}
	return s.Conn.InsertInto(ctx, s.table("media"), mediaInto, values)
}

// chunk keeps the text of one statement under what the server reads.
const chunk = 1000

// traceRows makes the row of each trace from its spans. FINAL counts a span that was written twice once.
//
// The call whose path the row says is the first call that failed, and else the first call.
//
// The tokens and the credits are those of the calls, which Huginn measured. What a program reports can be anything, and
// an instrumented one reports the same calls again.
//
// The user is that of the span that was written first, as the owner is, and not that of the earliest time.
//
// The root is the earliest span without a parent, and while it has not arrived the earliest span there is. The
// row that wins is the one with the highest written_at, and that must be the one made from the most spans: it is
// the latest written_at of the spans and one millisecond for each of them, which grows with every new span
// whatever the clocks of the copies say, and not the time of this statement.
const traceRows = `INSERT INTO {saga}.trace (tenant, trace, first_at, last_at, root_name, root_kind, user, session, spans, calls,
	errors, ms, input_token, output_token, credits, names, models, providers, tags, written_at, row_until, codes, call_source,
	call_code, call_rule, call_cached, call_tries, call_guards, call_ceiling_kind, call_ceiling_window, call_held, stands_for)
SELECT tenant, trace, min(at), max(addMilliseconds(at, ms)),
	argMin(name, (parent != '', at, span)), argMin(kind, (parent != '', at, span)),
	argMinIf(user, (written_at, span), user != ''), argMinIf(session, (parent != '', at, span), session != ''),
	toUInt32(count()), toUInt32(countIf(kind = 'call')), toUInt32(countIf(status = 'error')),
	toUInt32(least(dateDiff('millisecond', min(at), max(addMilliseconds(at, ms))), 4294967295)),
	sumIf(input_token, kind = 'call'), sumIf(output_token, kind = 'call'), sumIf(credits, kind = 'call'),
	arraySort(groupUniqArray(100)(name)), arraySort(groupUniqArrayIf(100)(model, model != '')),
	arraySort(groupUniqArrayIf(100)(provider, provider != '')),
	argMinIf(tags, (parent != '', at, span), notEmpty(tags)),
	addMilliseconds(max(written_at), count()), max(row_until),
	arraySort(groupUniqArrayIf(100)(code, status = 'error' AND code != '')),
	argMinIf(source, (status != 'error', at, span), kind = 'call'),
	argMinIf(if(status = 'error', code, ''), (status != 'error', at, span), kind = 'call'),
	argMinIf(rule, (status != 'error', at, span), kind = 'call'),
	argMinIf(cached, (status != 'error', at, span), kind = 'call'),
	argMinIf(toUInt32(length(JSONExtractArrayRaw(tries))), (status != 'error', at, span), kind = 'call'),
	argMinIf(arraySort(arrayDistinct(arrayMap(g -> concat(JSONExtractString(g, 'stage'), ':',
		JSONExtractString(g, 'action'), ':', JSONExtractString(g, 'verdict')), JSONExtractArrayRaw(guards)))),
		(status != 'error', at, span), kind = 'call'),
	argMinIf(ceiling_kind, (status != 'error', at, span), kind = 'call'),
	argMinIf(ceiling_window, (status != 'error', at, span), kind = 'call'),
	argMinIf(held_credits, (status != 'error', at, span), kind = 'call'),
	argMinIf(stands_for, (status != 'error', at, span), kind = 'call')
FROM {saga}.span FINAL WHERE tenant = ? AND trace IN (?) GROUP BY tenant, trace`

// Traces writes the rows of saga.trace for these traces. It reads the spans of these traces and no others.
func (s Spans) Traces(ctx context.Context, tenant string, traces []string) error {
	for part := range slices.Chunk(traces, chunk) {
		if err := s.exec(ctx, traceRows, tenant, part); err != nil {
			return err
		}
	}
	return nil
}

// Full returns, as trace, user and key, each caller that already has most spans or more in one of the traces.
// The bound is counted for each caller, so that nobody takes another's room in a trace.
func (s Spans) Full(ctx context.Context, tenant string, traces []string, most int) ([][3]string, error) {
	var out [][3]string
	for part := range slices.Chunk(traces, chunk) {
		rows, err := s.query(ctx, "SELECT trace, user, key FROM {saga}.span WHERE tenant = ? AND trace IN (?)"+
			" GROUP BY trace, user, key HAVING uniqExact(span) >= ?", tenant, part, most)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var r [3]string
			if err := rows.Scan(&r[0], &r[1], &r[2]); err != nil {
				_ = rows.Close()
				return nil, err
			}
			out = append(out, r)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Stored returns which of these spans of these traces are there already, as pairs of trace and span.
func (s Spans) Stored(ctx context.Context, tenant string, traces, spans []string) (map[[2]string]bool, error) {
	out := map[[2]string]bool{}
	for part := range slices.Chunk(spans, chunk) {
		rows, err := s.pairs(ctx, "SELECT DISTINCT trace, span FROM {saga}.span WHERE tenant = ? AND trace IN (?)"+
			" AND span IN (?)", tenant, traces, part)
		if err != nil {
			return nil, err
		}
		for _, r := range rows {
			out[r] = true
		}
	}
	return out, nil
}

// pairs reads two columns of text.
func (s Spans) pairs(ctx context.Context, query string, args ...any) ([][2]string, error) {
	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out [][2]string
	for rows.Next() {
		var r [2]string
		if err := rows.Scan(&r[0], &r[1]); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
