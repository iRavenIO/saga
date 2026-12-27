package chq

import (
	"context"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/iRavenIO/saga/internal/domain"
)

// Trace is a row of saga.trace as the routes answer it.
type Trace struct {
	Trace       string            `json:"trace"`
	FirstAt     time.Time         `json:"first_at"`
	LastAt      time.Time         `json:"last_at"`
	RootName    string            `json:"root_name"`
	RootKind    string            `json:"root_kind"`
	User        string            `json:"user"`
	Session     string            `json:"session"`
	Spans       uint32            `json:"spans"`
	Calls       uint32            `json:"calls"`
	Errors      uint32            `json:"errors"`
	Ms          uint32            `json:"ms"`
	InputToken  uint64            `json:"input_token"`
	OutputToken uint64            `json:"output_token"`
	Credits     uint64            `json:"credits"`
	Names       []string          `json:"names"`
	Models      []string          `json:"models"`
	Tags        map[string]string `json:"tags"`
	Scores      []Value           `json:"scores"`
	// Call is the path of one call of the trace, the first that failed or else the first; nil when there is no
	// call, or the row was written before this was kept.
	Call *Call `json:"call"`
}

// Call is what the stations of a call's path need.
type Call struct {
	Source      string          `json:"source"`
	Code        string          `json:"code"`
	Rule        string          `json:"rule"`
	Cached      bool            `json:"cached"`
	Tries       uint32          `json:"tries"`
	Guards      []Guard         `json:"guards"`
	Ceiling     *domain.Ceiling `json:"ceiling,omitempty"`
	HeldCredits uint64          `json:"held_credits"`
	StandsFor   uint32          `json:"stands_for"`
}

// Guard is what a guard of a call did: on which side, and how it went.
type Guard struct {
	Stage   string `json:"stage"`
	Action  string `json:"action"`
	Verdict string `json:"verdict"`
}

// Value is a score of a trace in a list: its value is a number, or a text for a category.
type Value struct {
	Name  string `json:"name"`
	Value any    `json:"value"`
}

const traceColumns = "trace, first_at, last_at, root_name, root_kind, user, session, spans, calls, errors, ms, " +
	"input_token, output_token, credits, names, models, tags, call_source, call_code, call_rule, call_cached, " +
	"call_tries, call_guards, call_ceiling_kind, call_ceiling_window, call_held, stands_for"

func (t *Trace) scan(rows driver.Rows) error {
	t.Scores = []Value{}
	c := &Call{Guards: []Guard{}}
	var cached uint8
	var guards []string
	var ceiling domain.Ceiling
	err := rows.Scan(&t.Trace, &t.FirstAt, &t.LastAt, &t.RootName, &t.RootKind, &t.User, &t.Session, &t.Spans, &t.Calls,
		&t.Errors, &t.Ms, &t.InputToken, &t.OutputToken, &t.Credits, &t.Names, &t.Models, &t.Tags, &c.Source, &c.Code,
		&c.Rule, &cached, &c.Tries, &guards, &ceiling.Kind, &ceiling.Window, &c.HeldCredits, &c.StandsFor)
	if c.Source == "" {
		return err
	}
	c.Cached = cached == 1
	for _, g := range guards {
		stage, rest, _ := strings.Cut(g, ":")
		action, verdict, _ := strings.Cut(rest, ":")
		c.Guards = append(c.Guards, Guard{stage, action, verdict})
	}
	if ceiling.Kind != "" {
		c.Ceiling = &ceiling
	}
	t.Call = c
	return err
}

// Counts are the traces that pass a filter, for the ready views: all, those that failed, those that were
// refused, and those that took SlowMs or more.
type Counts struct {
	All     uint64 `json:"all"`
	Failed  uint64 `json:"failed"`
	Refused uint64 `json:"refused"`
	Slow    uint64 `json:"slow"`
}

// SlowMs is what the view of slow traces starts at.
const SlowMs = 10_000

// Counts counts in one statement. The status of the filter is what the views differ in, so it is not looked at.
func (r *Reader) Counts(ctx context.Context, f domain.Filter) (Counts, error) {
	f.Status = ""
	var a args
	q := "SELECT count(), countIf(" + failed(&a) + "), countIf(" + refused(&a) + "), countIf(ms >= " +
		a.number(SlowMs) + ") FROM {saga}.trace FINAL WHERE " + where(&a, r.Tenant, r.Clock.Now(), f)
	var c Counts
	err := r.each(ctx, q, a, func(rows driver.Rows) error { return rows.Scan(&c.All, &c.Failed, &c.Refused, &c.Slow) })
	return c, err
}

// After is the place in a list sorted by a time and an id, newest first: what follows it is older.
type After struct {
	At time.Time
	ID string
	// Piece is how much of the range a search looked at last in one statement, when a bound ended it; 0 otherwise.
	Piece time.Duration
}

// listed is the condition of the traces that a caller may read, pass the filter and come after the place. The list and
// the search have it from here, so a search lists nothing that the list does not.
func listed(a *args, tenant string, now time.Time, f domain.Filter, after *After) string {
	c := where(a, tenant, now, f)
	if after != nil {
		c += " AND (first_at, trace) < (" + a.instant(after.At) + ", " + a.text(after.ID) + ")"
	}
	return c
}

// Traces gives the traces that pass the filter, newest first, at most limit, after the place if one is given.
func (r *Reader) Traces(ctx context.Context, f domain.Filter, after *After, limit int) ([]Trace, error) {
	var a args
	q := "SELECT " + traceColumns + " FROM {saga}.trace FINAL WHERE " + listed(&a, r.Tenant, r.Clock.Now(), f, after) +
		" ORDER BY first_at DESC, trace DESC LIMIT " + a.number(uint64(limit))
	out, err := r.traces(ctx, q, a)
	if err != nil {
		return nil, err
	}
	return out, r.values(ctx, out)
}

func (r *Reader) traces(ctx context.Context, q string, a args) ([]Trace, error) {
	out := []Trace{}
	err := r.each(ctx, q, a, func(rows driver.Rows) error {
		var t Trace
		err := t.scan(rows)
		out = append(out, t)
		return err
	})
	return out, err
}

// mostScores is the most score rows one answer is made from.
const mostScores = 2000

// values puts the scores of the listed traces into them.
func (r *Reader) values(ctx context.Context, traces []Trace) error {
	if len(traces) == 0 {
		return nil
	}
	at := map[string]*Trace{}
	ids := make([]string, len(traces))
	for i := range traces {
		at[traces[i].Trace], ids[i] = &traces[i], traces[i].Trace
	}
	var a args
	q := "SELECT trace, name, value_number, value_text FROM {saga}.score FINAL WHERE tenant = " + a.text(r.Tenant) +
		" AND trace IN " + a.list(ids) + " AND removed = 0 ORDER BY trace, name, at, id LIMIT " + a.number(mostScores)
	return r.each(ctx, q, a, func(rows driver.Rows) error {
		var trace, name, text string
		var number float64
		if err := rows.Scan(&trace, &name, &number, &text); err != nil {
			return err
		}
		v := Value{name, number}
		if text != "" {
			v.Value = text
		}
		if t := at[trace]; t != nil {
			t.Scores = append(t.Scores, v)
		}
		return nil
	})
}

// Span is one span of a trace as the routes answer it. Content is nil for a caller who may not read it, and
// for a span whose content had no room in the answer, which ContentLeftOut then says. Its fields are then not
// in the answer.
type Span struct {
	domain.Facts
	Level        string    `json:"level"`
	WrittenAt    time.Time `json:"written_at"`
	ContentUntil time.Time `json:"content_until"`
	RowUntil     time.Time `json:"row_until"`
	*Content
	ContentLeftOut bool `json:"content_left_out,omitempty"`
}

// Content is what a span holds beyond its facts.
type Content struct {
	Input  string   `json:"input"`
	Output string   `json:"output"`
	Media  []string `json:"media"`
	Cut    []string `json:"cut"`
}

// Score is a score of a trace or of one of its spans.
type Score struct {
	ID          string  `json:"id"`
	Trace       string  `json:"trace"`
	Span        string  `json:"span"`
	Config      string  `json:"config"`
	Name        string  `json:"name"`
	ValueNumber float64 `json:"value_number"`
	ValueText   string  `json:"value_text"`
	Source      string  `json:"source"`
	Author      string  `json:"author"`
	// App is the application that wrote the score for its user, and empty for everybody else.
	App   string `json:"app"`
	Judge string `json:"judge"`
	// Comment can quote the conversation: it is nil, and not read, for a caller who may not read content.
	Comment *string   `json:"comment,omitempty"`
	At      time.Time `json:"at"`
}

// MostSpans is the most spans one answer holds.
const MostSpans = 2000

// MostContent is the most bytes of input and output one answer of a trace holds. 2,000 spans can hold about a
// gigabyte.
const MostContent = 32 << 20

// Tree is one trace with its spans, each of which names its parent.
type Tree struct {
	Trace     Trace   `json:"trace"`
	Spans     []Span  `json:"spans"`
	Scores    []Score `json:"scores"`
	Content   bool    `json:"content"`
	Truncated bool    `json:"truncated,omitempty"`
}

// The columns of the facts of a span. Those of its content are named only in contentColumns.
const spanColumns = "tenant, trace, span, parent, session, kind, name, source, at, ms, first_ms, status, code, user, " +
	"groups, key, client, caller, model_name, model, provider, route, door, rule, policy, cached, stream, tries, guards, " +
	"prompt_name, prompt_version, input_token, cached_input_token, cache_write_token, output_token, reasoning_token, " +
	"image, audio_second, video_second, character, request, credits, guard_credits, tags, meta, level, written_at, " +
	"content_until, row_until, held_credits, ceiling_kind, ceiling_window, withheld, stands_for"

// Trace gives one trace, or nil when there is none. With only, the trace comes with that one span, and is nil
// when it has no such span. Without content neither content nor a comment of a score is read.
func (r *Reader) Trace(ctx context.Context, id, only string, content bool) (*Tree, error) {
	now := r.Clock.Now()
	var a args
	found, err := r.traces(ctx, "SELECT "+traceColumns+" FROM {saga}.trace FINAL WHERE tenant = "+a.text(r.Tenant)+
		" AND trace = "+a.text(id)+" AND row_until > "+a.instant(now)+" LIMIT 1", a)
	if err != nil || len(found) == 0 {
		return nil, err
	}
	if err := r.values(ctx, found); err != nil {
		return nil, err
	}
	tree, err := r.tree(ctx, id, only, now, asked{content: content})
	if err != nil || only != "" && len(tree.Spans) == 0 {
		return nil, err
	}
	tree.Trace = found[0]
	return tree, nil
}

// asked is what of a trace is read. With a time in written or given, what was written or given later is not.
type asked struct {
	content        bool
	written, given time.Time
}

// tree gives the spans of a trace and its scores.
func (r *Reader) tree(ctx context.Context, id, only string, now time.Time, ask asked) (*Tree, error) {
	content := ask.content
	tree := &Tree{Spans: []Span{}, Scores: []Score{}, Content: content}

	// First the facts, and how large the content of each span is.
	var a args
	columns := spanColumns
	if content {
		columns += ", if(content_until > " + a.instant(now) + ", length(input) + length(output), 0)"
	}
	q := "SELECT " + columns + " FROM {saga}.span FINAL WHERE " + r.spansOf(&a, id, now, ask.written)
	if only != "" {
		q += " AND span = " + a.text(only)
	}
	q += " ORDER BY at, span LIMIT " + a.number(MostSpans+1)
	var sizes []uint64
	err := r.each(ctx, q, a, func(rows driver.Rows) error {
		var size uint64
		var more []any
		if content {
			more = []any{&size}
		}
		s, err := scanSpan(rows, more...)
		tree.Spans, sizes = append(tree.Spans, s), append(sizes, size)
		return err
	})
	if err != nil {
		return nil, err
	}
	if len(tree.Spans) == 0 && (only != "" || !ask.written.IsZero()) {
		return tree, nil
	}
	if len(tree.Spans) > MostSpans {
		tree.Spans, tree.Truncated = tree.Spans[:MostSpans], true
	}
	if content {
		if err := r.content(ctx, id, now, ask.written, tree.Spans, sizes); err != nil {
			return nil, err
		}
	}

	a = nil
	columns = "id, trace, span, config, name, value_number, value_text, source, author, judge, at, app"
	if content {
		columns += ", if(comment_until > " + a.instant(now) + ", comment, '')"
	}
	q = "SELECT " + columns + " FROM {saga}.score FINAL WHERE tenant = " + a.text(r.Tenant) + " AND trace = " + a.text(id) +
		" AND removed = 0"
	if !ask.given.IsZero() {
		q += " AND at <= " + a.instant(ask.given)
	}
	q += " ORDER BY at, id LIMIT " + a.number(mostScores)
	err = r.each(ctx, q, a, func(rows driver.Rows) error {
		var s Score
		into := []any{&s.ID, &s.Trace, &s.Span, &s.Config, &s.Name, &s.ValueNumber, &s.ValueText, &s.Source, &s.Author,
			&s.Judge, &s.At, &s.App}
		if content {
			s.Comment = new(string)
			into = append(into, s.Comment)
		}
		err := rows.Scan(into...)
		tree.Scores = append(tree.Scores, s)
		return err
	})
	if err != nil {
		return nil, err
	}
	return tree, nil
}

// spansOf is the condition of the spans of one trace that have not ended at now and, with a time in written, were not
// written later than that.
func (r *Reader) spansOf(a *args, trace string, now, written time.Time) string {
	c := "tenant = " + a.text(r.Tenant) + " AND trace = " + a.text(trace) + " AND row_until > " + a.instant(now)
	if !written.IsZero() {
		c += " AND written_at <= " + a.instant(written)
	}
	return c
}

// content reads the content of those spans that have room in MostContent together, taken in the order of the
// answer. sizes holds the bytes of each. A span that gets none is marked as left out.
func (r *Reader) content(ctx context.Context, trace string, now, written time.Time, spans []Span, sizes []uint64) error {
	at := map[string]*Span{}
	var fit []string
	room := uint64(MostContent)
	for i := range spans {
		spans[i].ContentLeftOut = true
		if sizes[i] <= room {
			room -= sizes[i]
			fit, at[spans[i].Facts.Span] = append(fit, spans[i].Facts.Span), &spans[i]
		}
	}
	if len(fit) == 0 {
		return nil
	}
	var a args
	live := "content_until > " + a.instant(now)
	q := "SELECT span, if(" + live + ", input, ''), if(" + live + ", output, ''), if(" + live +
		", media, emptyArrayString()), cut FROM {saga}.span FINAL WHERE " + r.spansOf(&a, trace, now, written) +
		" AND span IN " + a.list(fit)
	// The bound is held here too: a span may have been written again, and larger, since its size was read.
	room = MostContent
	return r.each(ctx, q, a, func(rows driver.Rows) error {
		var id string
		c := &Content{}
		if err := rows.Scan(&id, &c.Input, &c.Output, &c.Media, &c.Cut); err != nil {
			return err
		}
		if size := uint64(len(c.Input) + len(c.Output)); size <= room && at[id] != nil {
			room -= size
			at[id].Content, at[id].ContentLeftOut = c, false
		}
		return nil
	})
}

// scanSpan reads spanColumns, and after them what more asks for.
func scanSpan(rows driver.Rows, more ...any) (Span, error) {
	var s Span
	var cached, stream, withheld uint8
	var tries, guards string
	var ceiling domain.Ceiling
	f, u := &s.Facts, &s.Usage
	into := []any{&f.Tenant, &f.Trace, &f.Span, &f.Parent, &f.Session, &f.Kind, &f.Name, &f.Source, &f.At, &f.Ms,
		&f.FirstMs, &f.Status, &f.Code, &f.User, (*[]string)(&f.Groups), &f.Key, &f.Client, &f.Caller, &f.ModelName,
		&f.Model, &f.Provider, &f.Route, &f.Door, &f.Rule, &f.Policy, &cached, &stream, &tries, &guards, &f.PromptName,
		&f.PromptVersion, &u.InputToken, &u.CachedInputToken, &u.CacheWriteToken, &u.OutputToken, &u.ReasoningToken,
		&u.Image, &u.AudioSecond, &u.VideoSecond, &u.Character, &u.Request, &f.Credits, &f.GuardCredits,
		(*map[string]string)(&f.Tags), (*map[string]string)(&f.Meta), &s.Level, &s.WrittenAt, &s.ContentUntil, &s.RowUntil,
		&f.HeldCredits, &ceiling.Kind, &ceiling.Window, &withheld, &f.StandsFor}
	err := rows.Scan(append(into, more...)...)
	f.Cached, f.Stream, f.Withheld = cached == 1, stream == 1, withheld == 1
	if ceiling.Kind != "" {
		f.Ceiling = &ceiling
	}
	f.Tries, f.Guards = domain.Structured(tries), domain.Structured(guards)
	return s, err
}
