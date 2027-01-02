package chq

import (
	"context"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// Size is how much a part of a dataset holds.
type Size struct {
	Items  int64 `json:"items"`
	Groups int64 `json:"groups"`
}

// Ungrouped counts the items of a version that have no group yet.
func (r *Reader) Ungrouped(ctx context.Context, dataset string, version int64) (n int64, err error) {
	var a args
	q := "SELECT toInt64(count()) FROM {saga}.dataset_item FINAL WHERE " + r.inVersion(&a, dataset, version) + " AND item_group = ''"
	err = r.each(ctx, q, a, func(rows driver.Rows) error { return rows.Scan(&n) })
	return n, err
}

// SizeOf gives how much the picked part of a version holds.
func (r *Reader) SizeOf(ctx context.Context, dataset string, version int64, pick Pick) (s Size, err error) {
	var a args
	q := "SELECT toInt64(count()), toInt64(uniqExact(item_group)) FROM {saga}.dataset_item FINAL WHERE " + r.inVersion(&a, dataset, version) + pick.where()
	err = r.each(ctx, q, a, func(rows driver.Rows) error { return rows.Scan(&s.Items, &s.Groups) })
	return s, err
}

// ToGroup is an item that has no group yet. Input is empty for one that was made from a trace.
type ToGroup struct {
	Dataset, Item, Trace, Input string
}

// WithoutGroup gives items of all datasets and versions that have no group, in order and after one of them: at most limit,
// and at most MostContent bytes, but at least one while there is one.
func (r *Reader) WithoutGroup(ctx context.Context, dataset, item string, limit int) ([]ToGroup, error) {
	var a args
	var out []ToGroup
	var room uint64 = MostContent
	full := false
	of := "FROM {saga}.dataset_item FINAL WHERE tenant = " + a.text(r.Tenant) + " AND item_group = '' AND (dataset, item) > (" + a.text(dataset) + ", " + a.text(item) + ")"
	err := r.each(ctx, "SELECT dataset, item, from_trace, if(from_trace = '', length(input), 0) "+of+" ORDER BY dataset, item LIMIT "+a.number(uint64(limit)), a,
		func(rows driver.Rows) error {
			var g ToGroup
			var size uint64
			if err := rows.Scan(&g.Dataset, &g.Item, &g.Trace, &size); err != nil {
				return err
			}
			if full = full || len(out) > 0 && size > room; !full {
				room -= min(size, room)
				out = append(out, g)
			}
			return nil
		})
	if err != nil || len(out) == 0 {
		return nil, err
	}
	at, ids := map[[2]string]int{}, []string{}
	for i, g := range out {
		if g.Trace == "" {
			at[[2]string{g.Dataset, g.Item}], ids = i, append(ids, g.Item)
		}
	}
	if len(ids) == 0 {
		return out, nil
	}
	a = nil
	err = r.each(ctx, "SELECT dataset, item, input FROM {saga}.dataset_item FINAL WHERE tenant = "+a.text(r.Tenant)+" AND from_trace = '' AND item IN "+a.list(ids), a,
		func(rows driver.Rows) error {
			var g ToGroup
			err := rows.Scan(&g.Dataset, &g.Item, &g.Input)
			if i, there := at[[2]string{g.Dataset, g.Item}]; there {
				out[i].Input = g.Input
			}
			return err
		})
	return out, err
}

// Who is whose a trace is, and in which session it was.
type Who struct{ User, Session string }

// WhoOf gives the user and the session of these traces, by the rules by which AddSpans has them. A trace that is not
// stored any more is not in the answer.
func (r *Reader) WhoOf(ctx context.Context, traces []string) (map[string]Who, error) {
	var a args
	out := map[string]Who{}
	err := r.each(ctx, whoOf+"tenant = "+a.text(r.Tenant)+" AND trace IN "+a.list(traces)+" GROUP BY trace", a, func(rows driver.Rows) error {
		var trace string
		var w Who
		err := rows.Scan(&trace, &w.User, &w.Session)
		out[trace] = w
		return err
	})
	return out, err
}

// Grouped is an item with its group.
type Grouped struct{ Dataset, Item, Group string }

// SetGroups writes the groups of items that have none, and returns when the store has done it. The rows are changed where
// they are: a row that is written again could bring back one that is being removed for a deleted user.
func (s Spans) SetGroups(ctx context.Context, tenant string, items []Grouped) error {
	var commands []command
	for len(items) > 0 {
		var ids, groups []string
		set := items[0].Dataset
		for len(items) > 0 && items[0].Dataset == set {
			ids, groups, items = append(ids, items[0].Item), append(groups, items[0].Group), items[1:]
		}
		commands = append(commands, command{"UPDATE item_group = transform(item, ?, ?, '')", "tenant = ? AND dataset = ? AND item IN (?) AND item_group = ''",
			[]any{ids, groups, tenant, set, ids}})
	}
	return s.mutate(ctx, "dataset_item", "groups", commands, nil, nil)
}

// OwnScore is a score that a judge or a check of an experiment gave to one of its traces. By is the judge, or the kind of the check.
type OwnScore struct {
	Trace, By string
	Value     float64
}

func (r *Reader) tracesIn(a *args, experiments []string) string {
	return "trace IN (SELECT trace FROM {saga}.experiment_row FINAL WHERE tenant = " + a.text(r.Tenant) + " AND experiment IN " + a.list(experiments) + " AND trace != '')"
}

// OwnScores gives the scores of one config that these judges and kinds of checks gave to the calls of these experiments. What a person or a
// program wrote on the same traces is not among them.
func (r *Reader) OwnScores(ctx context.Context, experiments []string, config string, judges, checks []string) ([]OwnScore, error) {
	var a args
	var out []OwnScore
	q := "SELECT trace, if(source = 'check', author, judge) AS giver, argMax(value_number, (at, id)) FROM {saga}.score FINAL WHERE tenant = " + a.text(r.Tenant) + " AND removed = 0 AND span = ''" +
		" AND config = " + a.text(config) + " AND (source = 'judge' AND has(" + a.list(judges) + ", judge) OR source = 'check' AND has(" + a.list(checks) + ", author)) AND " + r.tracesIn(&a, experiments) + " GROUP BY trace, giver"
	err := r.each(ctx, q, a, func(rows driver.Rows) error {
		var s OwnScore
		err := rows.Scan(&s.Trace, &s.By, &s.Value)
		out = append(out, s)
		return err
	})
	return out, err
}

// Outcome is what an item came to in an experiment: a call that can have a score, or an error.
type Outcome struct{ Trace, Error string }

// Outcomes gives, for each experiment, what each of its items came to.
func (r *Reader) Outcomes(ctx context.Context, experiments []string) (map[string]map[string]Outcome, error) {
	var a args
	out := map[string]map[string]Outcome{}
	err := r.each(ctx, "SELECT experiment, item, trace, error FROM {saga}.experiment_row FINAL WHERE tenant = "+a.text(r.Tenant)+" AND experiment IN "+a.list(experiments), a,
		func(rows driver.Rows) error {
			var experiment, item string
			var o Outcome
			if err := rows.Scan(&experiment, &item, &o.Trace, &o.Error); err != nil {
				return err
			}
			if out[experiment] == nil {
				out[experiment] = map[string]Outcome{}
			}
			out[experiment][item] = o
			return nil
		})
	return out, err
}

// GroupsOf gives the groups of the items that these experiments on a dataset ran.
func (r *Reader) GroupsOf(ctx context.Context, dataset string, experiments []string) (map[string]string, error) {
	var a args
	out := map[string]string{}
	q := "SELECT item, item_group FROM {saga}.dataset_item FINAL WHERE tenant = " + a.text(r.Tenant) + " AND dataset = " + a.text(dataset) +
		" AND item IN (SELECT item FROM {saga}.experiment_row FINAL WHERE tenant = " + a.text(r.Tenant) + " AND experiment IN " + a.list(experiments) + ")"
	err := r.each(ctx, q, a, func(rows driver.Rows) error {
		var item, group string
		err := rows.Scan(&item, &group)
		out[item] = group
		return err
	})
	return out, err
}

// AnswerChars gives the mean length of the answers of these experiments in characters, and 0 without any.
func (r *Reader) AnswerChars(ctx context.Context, experiments []string) (chars float64, err error) {
	var a args
	q := "SELECT if(count() = 0, 0, avg(lengthUTF8(output))) FROM {saga}.experiment_row FINAL WHERE tenant = " + a.text(r.Tenant) + " AND experiment IN " + a.list(experiments) + " AND error = ''"
	err = r.each(ctx, q, a, func(rows driver.Rows) error { return rows.Scan(&chars) })
	return chars, err
}
