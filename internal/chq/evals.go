package chq

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/iRavenIO/saga/internal/domain"
)

// whereSpan gives the condition of a filter on the rows of saga.span, as domain.Filter.Match has it: the status, the time
// and the cost are the span's own. A score is one of its trace. Q is not looked at.
func whereSpan(a *args, tenant string, now time.Time, f domain.Filter) string {
	c := []string{"tenant = " + a.text(tenant), "row_until > " + a.instant(now)}
	add := func(parts ...string) { c = append(c, strings.Join(parts, "")) }
	if !f.From.IsZero() {
		add("at >= ", a.instant(f.From))
	}
	if !f.To.IsZero() {
		add("at < ", a.instant(f.To))
	}
	for _, v := range []struct{ column, value string }{{"user", f.User}, {"session", f.Session}, {"kind", f.Kind}} {
		if v.value != "" {
			add(v.column, " = ", a.text(v.value))
		}
	}
	for _, v := range []struct {
		column string
		list   []string
	}{{"name", f.Name}, {"model", f.Model}, {"provider", f.Provider}} {
		if len(v.list) > 0 {
			add("has(", a.list(v.list), ", ", v.column, ")")
		}
	}
	switch f.Status {
	case "ok":
		add("status != 'error'")
	case "error":
		add("status = 'error'")
	case domain.StatusRefused:
		add("status = 'error' AND has(", a.list(domain.Refusals), ", code)")
	case domain.StatusFailed:
		add("status = 'error' AND NOT has(", a.list(domain.Refusals), ", code)")
	}
	if len(f.Code) > 0 {
		add("status = 'error' AND has(", a.list(f.Code), ", code)")
	}
	for _, name := range slices.Sorted(maps.Keys(f.Tags)) {
		key := a.text(name)
		add("mapContains(tags, ", key, ") AND tags[", key, "] = ", a.text(f.Tags[name]))
	}
	for _, v := range []struct {
		than  string
		value *uint64
	}{{"credits >= ", f.MinCredits}, {"credits <= ", f.MaxCredits}, {"ms >= ", f.MinMs}, {"ms <= ", f.MaxMs}} {
		if v.value != nil {
			add(v.than, a.number(*v.value))
		}
	}
	if f.Score != nil {
		add(scored(a, tenant, *f.Score))
	}
	return strings.Join(c, " AND ")
}

// Fresh gives the traces that pass the filter, are in the sample, and were written after one time and not after another,
// in the order in which they were written. It gives at least limit when there are more, and all that were written at the
// same moment as the last. upTo is then that moment, and otherwise the end of the range.
func (r *Reader) Fresh(ctx context.Context, f domain.Filter, after, to time.Time, sample, limit int) (traces []string, upTo time.Time, err error) {
	var a args
	q := "SELECT trace, written_at FROM {saga}.trace FINAL WHERE " + where(&a, r.Tenant, r.Clock.Now(), f) + " AND written_at > " + a.instant(after) +
		" AND written_at <= " + a.instant(to) + " AND cityHash64(trace) % 100 < " + a.number(uint64(sample)) +
		" ORDER BY written_at LIMIT " + a.number(uint64(limit)) + " WITH TIES"
	upTo = to
	var last time.Time
	err = r.each(ctx, q, a, func(rows driver.Rows) error {
		var trace string
		err := rows.Scan(&trace, &last)
		traces = append(traces, trace)
		return err
	})
	if len(traces) >= limit {
		upTo = last
	}
	return traces, upTo, err
}

// Place is where a judge stands among the spans in the order in which they were written.
type Place struct {
	At          time.Time
	Trace, Span string
}

// Text is what a judge reads of a span.
type Text struct {
	Place
	Input, Output string
}

// judgeChars is the bound of what is read of one side of a span for a judge, in characters.
const judgeChars = 20_000

// ToJudge gives the calls after a place, not written after to, that pass the filter and are in the sample. A call of Saga
// itself, which carries the tag saga, is never one of them, nor one without content.
func (r *Reader) ToJudge(ctx context.Context, f domain.Filter, after Place, to time.Time, sample, limit int) ([]Text, error) {
	var a args
	now := r.Clock.Now()
	q := "SELECT written_at, trace, span, substringUTF8(input, 1, " + a.number(judgeChars) + "), substringUTF8(output, 1, " + a.number(judgeChars) + ")" +
		" FROM {saga}.span FINAL WHERE " + whereSpan(&a, r.Tenant, now, f) + " AND kind = 'call' AND NOT mapContains(tags, 'saga')" +
		" AND written_at >= " + a.instant(after.At) + " AND written_at <= " + a.instant(to) +
		" AND (written_at, trace, span) > (" + a.instant(after.At) + ", " + a.text(after.Trace) + ", " + a.text(after.Span) + ")" +
		" AND content_until > " + a.instant(now) + " AND input != '' AND cityHash64(span) % 100 < " + a.number(uint64(sample)) +
		" ORDER BY written_at, trace, span LIMIT " + a.number(uint64(limit))
	var out []Text
	err := r.each(ctx, q, a, func(rows driver.Rows) error {
		var t Text
		err := rows.Scan(&t.At, &t.Trace, &t.Span, &t.Input, &t.Output)
		out = append(out, t)
		return err
	})
	return out, err
}

// SpanText gives the content of one span. found is false when there is no such span; the texts are empty when its content
// is not kept or has ended.
func (r *Reader) SpanText(ctx context.Context, trace, span string) (t Text, found bool, err error) {
	var a args
	now := r.Clock.Now()
	live := "content_until > " + a.instant(now)
	q := "SELECT if(" + live + ", substringUTF8(input, 1, " + a.number(judgeChars) + "), ''), if(" + live + ", substringUTF8(output, 1, " + a.number(judgeChars) +
		"), '') FROM {saga}.span FINAL WHERE " + r.spansOf(&a, trace, now, time.Time{}) + " AND span = " + a.text(span) + " LIMIT 1"
	err = r.each(ctx, q, a, func(rows driver.Rows) error {
		found = true
		return rows.Scan(&t.Input, &t.Output)
	})
	t.Trace, t.Span = trace, span
	return t, found, err
}

// Has tells whether a trace is there, and with a span whether it has that one.
func (r *Reader) Has(ctx context.Context, trace, span string) (yes bool, err error) {
	var a args
	q := "SELECT count() FROM {saga}.span FINAL WHERE " + r.spansOf(&a, trace, r.Clock.Now(), time.Time{})
	if span != "" {
		q += " AND span = " + a.text(span)
	}
	err = r.each(ctx, q, a, func(rows driver.Rows) error {
		var n uint64
		err := rows.Scan(&n)
		yes = n > 0
		return err
	})
	return yes, err
}

// Mean is the average of the scores of one name, and how many there are.
type Mean struct {
	Name    string  `json:"name"`
	Average float64 `json:"average"`
	Count   uint64  `json:"count"`
}

// PromptScores gives the averages of the scores on the calls that were made with one version of a prompt: those on the
// call and those on its whole trace. A category has no average.
func (r *Reader) PromptScores(ctx context.Context, name string, version int64) ([]Mean, error) {
	var a args
	calls := "FROM {saga}.span FINAL WHERE tenant = " + a.text(r.Tenant) + " AND row_until > " + a.instant(r.Clock.Now()) +
		" AND prompt_name = " + a.text(name) + " AND prompt_version = " + a.number(uint64(version))
	q := "SELECT name, avg(value_number), count() FROM {saga}.score FINAL WHERE tenant = " + a.text(r.Tenant) + " AND removed = 0 AND value_text = ''" +
		" AND ((trace, span) IN (SELECT trace, span " + calls + ") OR span = '' AND trace IN (SELECT trace " + calls + "))" +
		" GROUP BY name ORDER BY name LIMIT 200"
	return r.means(ctx, q, a)
}

func (r *Reader) means(ctx context.Context, q string, a args) ([]Mean, error) {
	out := []Mean{}
	err := r.each(ctx, q, a, func(rows driver.Rows) error {
		var m Mean
		err := rows.Scan(&m.Name, &m.Average, &m.Count)
		out = append(out, m)
		return err
	})
	return out, err
}

// Item is an item of a dataset. Version is the one it came with. The texts are JSON or plain text.
type Item struct {
	ID                    string
	Version               uint32
	Input, Expected, Meta string
	FromTrace, FromSpan   string
	AddedAt               time.Time
	// Group is domain.Group, and empty in a row from before the groups until FillGroups has been there.
	Group string
	// Person is a hash of whom somebody gave with the item, or empty.
	Person string
}

// Pick selects items by the part of their group: those in In, and those not in Out. The zero value takes all. An item
// that has no group is selected too, so that whoever reads it sees that its part is not known: it is never left out unseen.
type Pick struct{ In, Out *domain.Parts }

// Has tells whether an item of this group is really one of the pick. Whoever uses items of a pick asks it for each: an item
// without a group is given too, and its group can come between two statements.
func (p Pick) Has(dataset, group string) bool {
	return group != "" && (p.In == nil || p.In.Has(dataset, group)) && (p.Out == nil || !p.Out.Has(dataset, group))
}

func (p Pick) where() string {
	part := func(p *domain.Parts, in string) string {
		take := make([]string, len(p.Take))
		for i, n := range p.Take {
			take[i] = strconv.Itoa(n)
		}
		// domain.PartOf in the words of the store. It reads the bytes from the lowest on.
		return " (reinterpretAsUInt64(reverse(substring(SHA256(concat(dataset, '\\n', item_group)), 1, 8))) % " + strconv.Itoa(p.Of) + ")" + in + "(" + strings.Join(take, ", ") + ")"
	}
	out := ""
	if p.In != nil {
		out += " AND (item_group = '' OR" + part(p.In, " IN ") + ")"
	}
	if p.Out != nil {
		out += " AND (item_group = '' OR" + part(p.Out, " NOT IN ") + ")" // the store reads NOT (x) IN (y) as not(x) IN (y)
	}
	return out
}

// inVersion is the condition of the items of a version. The row of an item is the last one written: a removed one has the
// version that removed it, and in added the one it came with.
func (r *Reader) inVersion(a *args, dataset string, version int64) string {
	v := a.number(uint64(version))
	return "tenant = " + a.text(r.Tenant) + " AND dataset = " + a.text(dataset) + " AND added <= " + v + " AND (removed_at IS NULL OR version > " + v + ")"
}

// Items gives the picked items of a version of a dataset in the order of their ids, after one of them, at most limit and at most
// MostContent bytes, but at least one. more says that others follow.
func (r *Reader) Items(ctx context.Context, dataset string, version int64, pick Pick, after string, limit int) (items []Item, more bool, err error) {
	var a args
	var fit []string
	var room uint64 = MostContent
	q := "SELECT item, length(input) + length(expected) + length(meta) FROM {saga}.dataset_item FINAL WHERE " + r.inVersion(&a, dataset, version) + pick.where() +
		" AND item > " + a.text(after) + " ORDER BY item LIMIT " + a.number(uint64(limit)+1)
	err = r.each(ctx, q, a, func(rows driver.Rows) error {
		var id string
		var size uint64
		if err := rows.Scan(&id, &size); err != nil {
			return err
		}
		if more || len(fit) == limit || len(fit) > 0 && size > room {
			more = true
			return nil
		}
		room -= min(size, room)
		fit = append(fit, id)
		return nil
	})
	items = []Item{}
	if err != nil || len(fit) == 0 {
		return items, false, err
	}
	a = nil
	q = "SELECT item, added, input, expected, meta, from_trace, from_span, added_at, item_group, person FROM {saga}.dataset_item FINAL WHERE " + r.inVersion(&a, dataset, version) +
		" AND item IN " + a.list(fit) + " ORDER BY item"
	err = r.each(ctx, q, a, func(rows driver.Rows) error {
		var i Item
		err := rows.Scan(&i.ID, &i.Version, &i.Input, &i.Expected, &i.Meta, &i.FromTrace, &i.FromSpan, &i.AddedAt, &i.Group, &i.Person)
		items = append(items, i)
		return err
	})
	return items, more, err
}

// CountItems counts the picked items of a version of a dataset, and those of them that came with it.
func (r *Reader) CountItems(ctx context.Context, dataset string, version int64, pick Pick) (all, came int64, err error) {
	var a args
	q := "SELECT toInt64(count()), toInt64(countIf(added = " + a.number(uint64(version)) + ")) FROM {saga}.dataset_item FINAL WHERE " + r.inVersion(&a, dataset, version) + pick.where()
	err = r.each(ctx, q, a, func(rows driver.Rows) error { return rows.Scan(&all, &came) })
	return all, came, err
}

// HasItem tells whether an item is in a dataset now.
func (r *Reader) HasItem(ctx context.Context, dataset, item string) (yes bool, err error) {
	var a args
	q := "SELECT count() FROM {saga}.dataset_item FINAL WHERE tenant = " + a.text(r.Tenant) + " AND dataset = " + a.text(dataset) + " AND item = " + a.text(item) +
		" AND removed_at IS NULL"
	err = r.each(ctx, q, a, func(rows driver.Rows) error {
		var n uint64
		err := rows.Scan(&n)
		yes = n > 0
		return err
	})
	return yes, err
}

// StillKept tells whether any version of an item is stored. The removal of a deleted user takes all of them, a person
// who edits a dataset none.
func (r *Reader) StillKept(ctx context.Context, item string) (yes bool, err error) {
	var a args
	q := "SELECT count() FROM {saga}.dataset_item WHERE tenant = " + a.text(r.Tenant) + " AND item = " + a.text(item)
	err = r.each(ctx, q, a, func(rows driver.Rows) error {
		var n uint64
		err := rows.Scan(&n)
		yes = n > 0
		return err
	})
	return yes, err
}

// FromTraces gives the traces that these items of a dataset were made from.
func (r *Reader) FromTraces(ctx context.Context, dataset string, items []string) (out []string, err error) {
	if len(items) == 0 {
		return nil, nil
	}
	var a args
	quoted := make([]string, len(items))
	q := "SELECT DISTINCT from_trace FROM {saga}.dataset_item WHERE tenant = " + a.text(r.Tenant) + " AND dataset = " + a.text(dataset) + " AND item IN ("
	for i, item := range items {
		quoted[i] = a.text(item)
	}
	q += strings.Join(quoted, ", ") + ") AND from_trace != ''"
	err = r.each(ctx, q, a, func(rows driver.Rows) error {
		var v string
		err := rows.Scan(&v)
		out = append(out, v)
		return err
	})
	return out, err
}

var itemInto = []string{"tenant", "dataset", "item", "version", "input", "expected", "meta", "from_trace", "from_span", "added_at", "removed_at", "added", "item_group", "person"}

// Tagged tells of each of these calls, a trace and a span, that is stored whether it carries a tag.
func (r *Reader) Tagged(ctx context.Context, calls [][2]string, tag string) (map[[2]string]bool, error) {
	out := map[[2]string]bool{}
	if len(calls) == 0 {
		return out, nil
	}
	traces, spans := make([]string, len(calls)), make([]string, len(calls))
	for i, c := range calls {
		traces[i], spans[i] = c[0], c[1]
	}
	var a args
	q := "SELECT trace, span, mapContains(tags, " + a.text(tag) + ") FROM {saga}.span FINAL WHERE tenant = " + a.text(r.Tenant) + " AND trace IN " + a.list(traces) +
		" AND span IN " + a.list(spans)
	err := r.each(ctx, q, a, func(rows driver.Rows) error {
		var at [2]string
		var has bool
		err := rows.Scan(&at[0], &at[1], &has)
		out[at] = has
		return err
	})
	return out, err
}

// AddItems writes new items of a dataset, all with this version.
func (s Spans) AddItems(ctx context.Context, tenant, dataset string, version int64, items []Item) error {
	rows := make([][]any, len(items))
	for i, v := range items {
		rows[i] = []any{tenant, dataset, v.ID, uint32(version), v.Input, v.Expected, v.Meta, v.FromTrace, v.FromSpan, v.AddedAt, nil, uint32(version), v.Group, v.Person}
	}
	return s.Conn.InsertInto(ctx, s.table("dataset_item"), itemInto, rows)
}

// RemoveItem writes an item again as one that this version took away. The versions before it still have it.
func (s Spans) RemoveItem(ctx context.Context, tenant, dataset, item string, version int64, now time.Time) error {
	return s.exec(ctx, "INSERT INTO {saga}.dataset_item ("+strings.Join(itemInto, ", ")+") SELECT tenant, dataset, item, toUInt32(?), input, expected, meta,"+
		" from_trace, from_span, added_at, fromUnixTimestamp64Milli(?), added, item_group, person FROM {saga}.dataset_item FINAL"+
		" WHERE tenant = ? AND dataset = ? AND item = ? AND removed_at IS NULL AND version < ?", version, now.UnixMilli(), tenant, dataset, item, version)
}

// whoOf gives, for each trace of a span condition, its session and its user by the rules of traceRows.
const whoOf = "SELECT trace, argMinIf(user, (written_at, span), user != '') AS u, argMinIf(session, (parent != '', at, span), session != '') AS s FROM {saga}.span FINAL WHERE "

// AddSpans puts the calls that pass the filter into a dataset. The store copies the content from table to table: it never
// comes here. A span that is an item already stays as it is, so that the older versions stay what they were. One that came
// with this version is not taken again either, also when somebody has removed it since. A call of Saga itself, which
// carries the tag saga, is no case. The group is domain.Group in the words of the store. A call that was stored while the
// statement ran can lack its trace there: it gets no group, and FillGroups gives it one.
func (s Spans) AddSpans(ctx context.Context, tenant, dataset string, version int64, f domain.Filter, limit int, now time.Time) error {
	var a args
	set, v := a.text(dataset), a.number(uint64(version))
	calls := func() string {
		return whereSpan(&a, tenant, now, f) + " AND kind = 'call' AND NOT mapContains(tags, 'saga') AND input != '' AND content_until > " + a.instant(now)
	}
	q := "INSERT INTO {saga}.dataset_item (" + strings.Join(itemInto, ", ") + ") SELECT c.tenant, " + set + ", c.id, toUInt32(" + v + "), c.input, c.output, '{}', c.trace, c.span, " +
		a.instant(now) + ", NULL, toUInt32(" + v + "), if(w.trace = '', '', lower(hex(substring(SHA256(concat(" + set +
		", '\\n', if(w.s != '', 'session', 'trace'), '\\n', w.u, '\\n', if(w.s != '', w.s, c.trace), '\\n')), 1, 16)))), ''" +
		" FROM (SELECT tenant, trace, span, input, output, concat('dsi_', leftPad(lower(hex(cityHash64(trace, span))), 26, '0')) AS id" +
		" FROM {saga}.span FINAL WHERE " + calls() +
		" AND id NOT IN (SELECT item FROM {saga}.dataset_item FINAL WHERE tenant = " + a.text(tenant) + " AND dataset = " + set +
		" AND (removed_at IS NULL OR added = " + v + "))" +
		" ORDER BY at DESC, trace, span LIMIT " + a.number(uint64(limit)) + ") AS c" +
		" LEFT JOIN (" + whoOf + "tenant = " + a.text(tenant) + " AND trace IN (SELECT trace FROM {saga}.span FINAL WHERE " + calls() + ") GROUP BY trace) AS w ON w.trace = c.trace"
	l := ReadLimits
	return s.exec(clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"max_execution_time": l.Time.Seconds(),
		"max_rows_to_read": l.Rows, "max_memory_usage": l.Memory, "read_overflow_mode": "throw", "timeout_overflow_mode": "throw"})), q, a...)
}

// DropDataset removes every item of a dataset, and DropExperiment every row of an experiment.
func (s Spans) DropDataset(ctx context.Context, tenant, dataset string) error {
	return s.exec(ctx, "DELETE FROM {saga}.dataset_item WHERE tenant = ? AND dataset = ?", tenant, dataset)
}

// DropExperiment removes every row of an experiment.
func (s Spans) DropExperiment(ctx context.Context, tenant, experiment string) error {
	return s.exec(ctx, "DELETE FROM {saga}.experiment_row WHERE tenant = ? AND experiment = ?", tenant, experiment)
}

// ExperimentRow is what one item came to in an experiment. Trace is empty when no call was made.
type ExperimentRow struct {
	Experiment, Item, Trace, Output, Error string
	Ms                                     uint32
	Credits                                uint64
	At                                     time.Time
}

// AddRow writes the row of an item. One that is written again replaces it.
func (s Spans) AddRow(ctx context.Context, tenant string, v ExperimentRow) error {
	return s.Conn.InsertInto(ctx, s.table("experiment_row"), []string{"tenant", "experiment", "item", "trace", "output", "ms", "credits", "error", "at"},
		[][]any{{tenant, v.Experiment, v.Item, v.Trace, v.Output, v.Ms, v.Credits, v.Error, v.At}})
}

// ItemsBegun gives the items of an experiment that have a row, with its error and its time alone.
func (r *Reader) ItemsBegun(ctx context.Context, experiment string) (map[string]ExperimentRow, error) {
	var a args
	out := map[string]ExperimentRow{}
	err := r.each(ctx, "SELECT item, error, at FROM {saga}.experiment_row FINAL WHERE tenant = "+a.text(r.Tenant)+" AND experiment = "+a.text(experiment), a,
		func(rows driver.Rows) error {
			var v ExperimentRow
			err := rows.Scan(&v.Item, &v.Error, &v.At)
			out[v.Item] = v
			return err
		})
	return out, err
}

// Rows gives rows of an experiment in the order of the items, after one of them. The credits are those of the trace, when
// it is stored. Without content no output is read.
func (r *Reader) Rows(ctx context.Context, experiment, after string, limit int, content bool) ([]ExperimentRow, error) {
	var a args
	output := "''"
	if content {
		// A page of outputs has a bound for each, which is more than a table shows.
		output = "substringUTF8(r.output, 1, " + a.number(judgeChars) + ")"
	}
	q := "SELECT r.item, r.trace, " + output + ", r.ms, greatest(r.credits, t.credits), r.error, r.at FROM (SELECT * FROM {saga}.experiment_row FINAL WHERE tenant = " + a.text(r.Tenant) +
		" AND experiment = " + a.text(experiment) + " AND item > " + a.text(after) + " ORDER BY item LIMIT " + a.number(uint64(limit)) + ") AS r" +
		" LEFT JOIN (SELECT trace, credits FROM {saga}.trace FINAL WHERE tenant = " + a.text(r.Tenant) + " AND trace IN (SELECT trace FROM {saga}.experiment_row WHERE tenant = " +
		a.text(r.Tenant) + " AND experiment = " + a.text(experiment) + ")) AS t ON t.trace = r.trace ORDER BY r.item"
	out := []ExperimentRow{}
	err := r.each(ctx, q, a, func(rows driver.Rows) error {
		v := ExperimentRow{Experiment: experiment}
		err := rows.Scan(&v.Item, &v.Trace, &v.Output, &v.Ms, &v.Credits, &v.Error, &v.At)
		out = append(out, v)
		return err
	})
	return out, err
}

// Values gives the scores of these traces, by trace.
func (r *Reader) Values(ctx context.Context, ids []string) (map[string][]Value, error) {
	traces := make([]Trace, 0, len(ids))
	for _, id := range ids {
		if id != "" {
			traces = append(traces, Trace{Trace: id, Scores: []Value{}})
		}
	}
	err := r.values(ctx, traces)
	out := map[string][]Value{}
	for _, t := range traces {
		out[t.Trace] = t.Scores
	}
	return out, err
}

// Totals is what the rows of an experiment come to.
type Totals struct {
	Rows, Errors, Credits uint64
	Ms                    float64
}

// Totals gives the sums of an experiment. Ms is the average of the rows without an error.
func (r *Reader) Totals(ctx context.Context, experiment string) (Totals, error) {
	var a args
	rows := "{saga}.experiment_row FINAL WHERE tenant = " + a.text(r.Tenant) + " AND experiment = " + a.text(experiment)
	q := "SELECT count(), countIf(error != ''), if(countIf(error = '') = 0, 0, avgIf(ms, error = '')), toUInt64(ifNull((SELECT sum(credits) FROM {saga}.trace FINAL WHERE tenant = " +
		a.text(r.Tenant) + " AND trace IN (SELECT trace FROM " + rows + " AND trace != '')), 0)) FROM " + rows
	var t Totals
	err := r.each(ctx, q, a, func(rows driver.Rows) error { return rows.Scan(&t.Rows, &t.Errors, &t.Ms, &t.Credits) })
	return t, err
}

// ExperimentScores gives the averages of the scores of an experiment.
func (r *Reader) ExperimentScores(ctx context.Context, experiment string) ([]Mean, error) {
	var a args
	q := "SELECT name, avg(value_number), count() FROM {saga}.score FINAL WHERE tenant = " + a.text(r.Tenant) + " AND removed = 0 AND value_text = ''" +
		" AND trace IN (SELECT trace FROM {saga}.experiment_row FINAL WHERE tenant = " + a.text(r.Tenant) + " AND experiment = " + a.text(experiment) +
		" AND trace != '') GROUP BY name ORDER BY name LIMIT 200"
	return r.means(ctx, q, a)
}

// Differing gives, for each item whose scores are not the same in all of these experiments, the scores in each of them.
// It gives at most limit items, by id. A score that one of them lacks is a difference.
func (r *Reader) Differing(ctx context.Context, experiments []string, limit int) (items []string, scores map[string]map[string][]Value, err error) {
	if len(experiments) < 2 {
		return nil, nil, errors.New("chq: nothing to compare")
	}
	var a args
	rows := "(SELECT experiment, item, trace FROM {saga}.experiment_row FINAL WHERE tenant = " + a.text(r.Tenant) + " AND experiment IN " + a.list(experiments) + ")"
	// One text for all scores of an item in an experiment, then the items that have more than one such text.
	each := "SELECT r.item AS item, r.experiment AS experiment, arraySort(groupArrayIf((s.name, s.value_number, s.value_text), s.id != '')) AS list FROM " + rows +
		" AS r LEFT JOIN (SELECT id, trace, name, value_number, value_text FROM {saga}.score FINAL WHERE tenant = " + a.text(r.Tenant) +
		" AND removed = 0 AND trace IN (SELECT trace FROM " + rows + ")) AS s ON s.trace = r.trace GROUP BY r.item, r.experiment"
	q := "SELECT item, groupArray(experiment), groupArray(arrayMap(v -> toString(v.1), list)), groupArray(arrayMap(v -> v.2, list)), groupArray(arrayMap(v -> v.3, list))" +
		" FROM (" + each + ") GROUP BY item HAVING uniqExact(toString(list)) > 1 ORDER BY item LIMIT " + strconv.Itoa(limit)
	scores = map[string]map[string][]Value{}
	err = r.each(ctx, q, a, func(rows driver.Rows) error {
		var item string
		var of []string
		var names, texts [][]string
		var numbers [][]float64
		if err := rows.Scan(&item, &of, &names, &numbers, &texts); err != nil {
			return err
		}
		items, scores[item] = append(items, item), map[string][]Value{}
		for i, e := range of {
			list := make([]Value, len(names[i]))
			for n := range list {
				list[n] = Value{names[i][n], numbers[i][n]}
				if texts[i][n] != "" {
					list[n].Value = texts[i][n]
				}
			}
			scores[item][e] = list
		}
		return nil
	})
	return items, scores, err
}
