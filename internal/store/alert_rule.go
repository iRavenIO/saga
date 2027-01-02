package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/saga/internal/domain"
)

// MostAlertRules is the most alert rules an installation has.
const MostAlertRules = 100

var (
	// ErrTooManyRules says that there are MostAlertRules rules already.
	ErrTooManyRules = errors.New("store: too many alert rules")
	// ErrNoRule says that there is no such rule.
	ErrNoRule = errors.New("store: no such alert rule")
)

// AlertRule is a row of saga_alert_rule: what was set, and what the judgements have come to.
type AlertRule struct {
	ID string
	domain.AlertRule
	Version int64
	State   domain.AlertState
	// Failures counts the judgements that failed since the last good one; before NextAt the rule is not tried. Fault is
	// why it cannot be judged, and empty when it can.
	Failures int64
	NextAt   time.Time
	Fault    string
}

// AlertNews is something to be told of a rule: that its alert was raised or cleared, that it cannot be judged, or that
// somebody made, changed or deleted it. It is told under its ID. That of a judgement is made of the rule, of what is told and of the window, so
// it stays the same however often this is written or sent, and the hourly repeat of an open alert has another.
type AlertNews struct {
	ID, Rule, What, Severity, Data string
	Actor                          queue.Actor
}

// AlertRules reads and writes the alert rules, what is still to be told of them, and the lease of their worker.
type AlertRules struct {
	DB     *rq.DB
	Tenant string
	// Clock dates the rows. Nothing is decided by it: the worker brings the time of the trace store.
	Clock clock.Clock
}

// moment is a time as it is stored, and at the time it stands for. 0 is never.
func moment(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func at(ms int64) time.Time {
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}

func (s *AlertRules) read(ctx context.Context, where string, args ...any) ([]AlertRule, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, title, measure, filter, window_minutes, for_minutes, op, threshold, severity," +
		" enabled, version, firing, result, coalesce(value, 0), value IS NOT NULL, judged_to, since, skipped, told_at, failures, next_at, fault" +
		" FROM saga_alert_rule WHERE tenant_id = ?" + where + " ORDER BY created_at, id", Args: append([]any{s.Tenant}, args...)})
	if err != nil {
		return nil, err
	}
	out := []AlertRule{}
	for rows.Next() {
		var r AlertRule
		var filter string
		var window, wait, enabled, firing, known, judged, since, told, next int64
		var value float64
		if err := rows.Scan(&r.ID, &r.Title, &r.Measure, &filter, &window, &wait, &r.Op, &r.Threshold, &r.Severity, &enabled, &r.Version,
			&firing, &r.State.Result, &value, &known, &judged, &since, &r.State.Skipped, &told, &r.Failures, &next, &r.Fault); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(filter), &r.Filter); err != nil {
			return nil, errors.New("store: the filter of an alert rule cannot be read")
		}
		r.Window, r.For, r.Enabled, r.State.Firing = int(window), int(wait), enabled != 0, firing != 0
		if known != 0 {
			r.State.Value = &value
		}
		r.State.Judged, r.State.Since, r.State.Told, r.NextAt = at(judged), at(since), at(told), at(next)
		out = append(out, r)
	}
	return out, nil
}

// List gives every rule, the oldest first.
func (s *AlertRules) List(ctx context.Context) ([]AlertRule, error) { return s.read(ctx, "") }

// Get gives one rule, or ErrNoRule.
func (s *AlertRules) Get(ctx context.Context, id string) (AlertRule, error) {
	list, err := s.read(ctx, " AND id = ?", id)
	if err != nil {
		return AlertRule{}, err
	}
	if len(list) == 0 {
		return AlertRule{}, ErrNoRule
	}
	return list[0], nil
}

// known is the condition that a rule of the tenant is there and more.
type known struct {
	sql  string
	args []any
}

func (s *AlertRules) rule(id, more string, args ...any) known {
	return known{"EXISTS (SELECT 1 FROM saga_alert_rule WHERE tenant_id = ? AND id = ?" + more + ")", append([]any{s.Tenant, id}, args...)}
}

// note writes something to be told, if the condition holds in the same transaction.
func (s *AlertRules) note(n AlertNews, when known) rq.Stmt {
	now := s.Clock.Now().UnixMilli()
	if n.ID == "" {
		n.ID = ids.New("aln")
	}
	return rq.Stmt{SQL: "INSERT INTO saga_alert_news (id, rule, what, severity, data, actor_kind, actor_id, tenant_id, created_at, updated_at)" +
		" SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ? WHERE " + when.sql + " ON CONFLICT (id) DO NOTHING",
		Args: append([]any{n.ID, n.Rule, n.What, n.Severity, n.Data, n.Actor.Kind, n.Actor.ID, s.Tenant, now, now}, when.args...)}
}

const alertsOf = " FROM saga_alert_news WHERE tenant_id = ? AND rule = ? AND what IN ('raised','cleared')"

// change writes that an alert opened or ended. While nobody can be told, at most two of a rule wait: with a third the
// two before it go, since only the last says how it is. What the last one says already is not said twice.
func (s *AlertRules) change(n AlertNews, when known) []rq.Stmt {
	when.sql += " AND coalesce((SELECT what" + alertsOf + " ORDER BY seq DESC LIMIT 1), '') <> ?"
	when.args = append(when.args, s.Tenant, n.Rule, n.What)
	return []rq.Stmt{{SQL: "DELETE" + alertsOf + " AND " + when.sql + " AND (SELECT count(*)" + alertsOf + ") >= 2",
		Args: slices.Concat([]any{s.Tenant, n.Rule}, when.args, []any{s.Tenant, n.Rule})}, s.note(n, when)}
}

// about is the data of a message on a rule: its id, and the names of fields.
func about(id string, fields []string) string {
	data := map[string]any{"rule": id}
	if len(fields) > 0 {
		data["fields"] = fields
	}
	b, _ := json.Marshal(data) // texts alone
	return string(b)
}

// Create writes a new rule and gives it with its id.
func (s *AlertRules) Create(ctx context.Context, r domain.AlertRule, by queue.Actor) (AlertRule, error) {
	filter, err := json.Marshal(r.Filter)
	if err != nil {
		return AlertRule{}, err
	}
	id, now := ids.New("arl"), s.Clock.Now().UnixMilli()
	// The count is part of the insert, so that two requests at once cannot both take the last place.
	err = makesRow(ctx, s.DB, "saga_alert_rule", id, rq.Stmt{SQL: "INSERT INTO saga_alert_rule (id, title, measure, filter, window_minutes, for_minutes, op, threshold," +
		" severity, enabled, tenant_id, created_at, updated_at) SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?" +
		" WHERE (SELECT count(*) FROM saga_alert_rule WHERE tenant_id = ?) < ? ON CONFLICT (id) DO NOTHING",
		Args: []any{id, r.Title, r.Measure, string(filter), r.Window, r.For, r.Op, r.Threshold, r.Severity, r.Enabled, s.Tenant, now, now,
			s.Tenant, MostAlertRules}},
		s.note(AlertNews{Rule: id, What: "created", Data: about(id, nil), Actor: by}, s.rule(id, "")))
	if err != nil {
		return AlertRule{}, err
	}
	// Read back: a statement that was sent twice says of the second time that it changed nothing.
	made, err := s.Get(ctx, id)
	if errors.Is(err, ErrNoRule) {
		err = ErrTooManyRules
	}
	return made, err
}

// differs gives the names of the fields in which two rules differ.
func differs(a, b domain.AlertRule) []string {
	filtered := a
	filtered.Filter = b.Filter
	var out []string
	for _, f := range []struct {
		name string
		same bool
	}{{"title", a.Title == b.Title}, {"measure", a.Measure == b.Measure}, {"filter", a.SameQuestion(filtered)},
		{"window_minutes", a.Window == b.Window}, {"for_minutes", a.For == b.For}, {"op", a.Op == b.Op},
		{"threshold", a.Threshold == b.Threshold}, {"severity", a.Severity == b.Severity}, {"enabled", a.Enabled == b.Enabled}} {
		if !f.same {
			out = append(out, f.name)
		}
	}
	return out
}

// Change alters a rule that is at the given version. When it asks something else from then on, an open alert ends and
// the judgements begin anew.
func (s *AlertRules) Change(ctx context.Context, id string, version int64, edit func(*domain.AlertRule) error, by queue.Actor) (AlertRule, error) {
	was, err := s.Get(ctx, id)
	if err != nil {
		return AlertRule{}, err
	}
	conflict := func(r AlertRule) error { return errs.New("version_conflict", map[string]any{"version": r.Version}) }
	if was.Version != version {
		return AlertRule{}, conflict(was)
	}
	r := was.AlertRule
	if err := edit(&r); err != nil {
		return AlertRule{}, err
	}
	filter, err := json.Marshal(r.Filter)
	if err != nil {
		return AlertRule{}, err
	}
	stmts := []rq.Stmt{s.note(AlertNews{Rule: id, What: "changed", Data: about(id, differs(was.AlertRule, r)), Actor: by},
		s.rule(id, " AND version = ?", version))}
	anew := ""
	if !r.SameQuestion(was.AlertRule) {
		anew = ", firing = 0, result = '', value = NULL, judged_to = 0, since = 0, skipped = 0, told_at = 0, failures = 0, next_at = 0, fault = ''"
		stmts = append(stmts, s.change(AlertNews{Rule: id, What: domain.Cleared, Severity: was.Severity, Data: about(id, nil)},
			s.rule(id, " AND version = ? AND firing = 1", version))...)
	}
	stmts = append(stmts, rq.Stmt{SQL: "UPDATE saga_alert_rule SET title = ?, measure = ?, filter = ?, window_minutes = ?, for_minutes = ?, op = ?," +
		" threshold = ?, severity = ?, enabled = ?, updated_at = ?, version = version + 1" + anew + " WHERE tenant_id = ? AND id = ? AND version = ?",
		Args: []any{r.Title, r.Measure, string(filter), r.Window, r.For, r.Op, r.Threshold, r.Severity, r.Enabled, s.Clock.Now().UnixMilli(),
			s.Tenant, id, version}})
	if _, err := s.DB.Exec(ctx, stmts...); err != nil {
		return AlertRule{}, err
	}
	now, err := s.Get(ctx, id)
	if err != nil {
		return AlertRule{}, err
	}
	if now.Version != version+1 || len(differs(now.AlertRule, r)) > 0 {
		return AlertRule{}, conflict(now)
	}
	return now, nil
}

// Delete removes a rule and ends its alert.
func (s *AlertRules) Delete(ctx context.Context, id string, by queue.Actor) error {
	was, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	if err := forget(ctx, s.DB, s.Clock, id); err != nil {
		return err
	}
	stmts := []rq.Stmt{s.note(AlertNews{Rule: id, What: "deleted", Data: about(id, nil), Actor: by}, s.rule(id, ""))}
	stmts = append(stmts, s.change(AlertNews{Rule: id, What: domain.Cleared, Severity: was.Severity, Data: about(id, nil)},
		s.rule(id, " AND firing = 1"))...)
	_, err = s.DB.Exec(ctx, append(stmts, rq.Stmt{SQL: "DELETE FROM saga_alert_rule WHERE tenant_id = ? AND id = ?", Args: []any{s.Tenant, id}})...)
	return err
}

// lease is the name of the worker's lease.
const lease = "alert_rules"

// Claim takes the lease of the worker, or keeps it, for this long from now, which is the time of the trace store. fence
// is the number that Save and Fail ask for: it grows with each new holder, also when the same copy lost the lease in
// between. A lease that lasts longer than any can was written while that store's own clock was wrong, and is over.
func (s *AlertRules) Claim(ctx context.Context, holder string, now time.Time, life time.Duration) (fence int64, mine bool, err error) {
	const over = "(saga_lease.until <= excluded.updated_at OR saga_lease.until > excluded.until + ?)"
	skew := domain.Skew.Milliseconds()
	_, err = s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO saga_lease (name, holder, fence, until, tenant_id, created_at, updated_at)" +
		" VALUES (?, ?, 1, ?, ?, ?, ?) ON CONFLICT (tenant_id, name) DO UPDATE SET" +
		" fence = saga_lease.fence + (saga_lease.holder <> excluded.holder OR " + over + ")," +
		" holder = excluded.holder, until = excluded.until, updated_at = excluded.updated_at" +
		" WHERE saga_lease.holder = excluded.holder OR " + over,
		Args: []any{lease, holder, now.Add(life).UnixMilli(), s.Tenant, now.UnixMilli(), now.UnixMilli(), skew, skew}})
	if err != nil {
		return 0, false, err
	}
	var by string
	err = s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT fence, holder FROM saga_lease WHERE tenant_id = ? AND name = ?",
		Args: []any{s.Tenant, lease}}, &fence, &by)
	return fence, by == holder, err
}

// Release gives the lease back, if this holder still has it.
func (s *AlertRules) Release(ctx context.Context, holder string) error {
	_, err := s.DB.Exec(ctx, rq.Stmt{SQL: "UPDATE saga_lease SET until = 0 WHERE tenant_id = ? AND name = ? AND holder = ?",
		Args: []any{s.Tenant, lease, holder}})
	return err
}

// judged is the condition of a write of the worker: the lease is still that of fence and lasts at now, and the rule is
// still the one that was read, with the last judgement that was read.
func (s *AlertRules) judged(fence int64, now time.Time, r AlertRule) known {
	return known{"tenant_id = ? AND id = ? AND version = ? AND enabled = 1 AND judged_to = ?" +
		" AND EXISTS (SELECT 1 FROM saga_lease WHERE tenant_id = ? AND name = ? AND fence = ? AND until > ?)",
		[]any{s.Tenant, r.ID, r.Version, moment(r.State.Judged), s.Tenant, lease, fence, moment(now)}}
}

// there turns the condition on a row of the rules into one that such a row is there.
func (k known) there() known {
	return known{"EXISTS (SELECT 1 FROM saga_alert_rule WHERE " + k.sql + ")", k.args}
}

// Save writes what a judgement of r, as it was read, has come to, and in the same transaction what is to be told of
// it. It is false and writes nothing when the lease is another's or is over at now, when the rule was changed, deleted
// or judged since it was read, or when a time of it would go back. Then the rule has to be read again.
func (s *AlertRules) Save(ctx context.Context, fence int64, now time.Time, r AlertRule, next domain.AlertState, news, data string) (bool, error) {
	when := s.judged(fence, now, r)
	// A count that ended has no beginning, which is no time that goes back.
	when.sql += " AND judged_to < ? AND told_at <= ? AND (since <= ? OR ? = 0)"
	when.args = append(when.args, moment(next.Judged), moment(next.Told), moment(next.Since), moment(next.Since))
	var stmts []rq.Stmt
	if news != "" {
		stmts = s.change(AlertNews{ID: fmt.Sprintf("%s:%s:%d", r.ID, news, moment(next.Judged)), Rule: r.ID, What: news, Severity: r.Severity, Data: data},
			when.there())
	}
	var value any
	if next.Value != nil {
		value = *next.Value
	}
	res, err := s.DB.Exec(ctx, append(stmts, rq.Stmt{SQL: "UPDATE saga_alert_rule SET firing = ?, result = ?, value = ?, judged_to = ?, since = ?," +
		" skipped = ?, told_at = ?, failures = 0, next_at = 0, fault = '' WHERE " + when.sql,
		Args: append([]any{next.Firing, next.Result, value, moment(next.Judged), moment(next.Since), next.Skipped, moment(next.Told)}, when.args...)})...)
	return err == nil && res[len(res)-1].RowsAffected == 1, err
}

// Fail notes that a judgement failed and why, and that the rule is not tried before next. The first failure since the
// rule could be judged is told. The news has the id of the rule at its version, so one of them waits at most.
func (s *AlertRules) Fail(ctx context.Context, fence int64, now time.Time, r AlertRule, fault string, next time.Time) error {
	when := s.judged(fence, now, r)
	first := known{when.sql + " AND fault = ''", when.args}
	data, _ := json.Marshal(map[string]string{"rule": r.ID, "reason": fault}) // texts alone
	_, err := s.DB.Exec(ctx, s.note(AlertNews{ID: fmt.Sprintf("%s:%s:%d", r.ID, domain.NotJudged, r.Version), Rule: r.ID, What: domain.NotJudged,
		Data: string(data)}, first.there()),
		rq.Stmt{SQL: "UPDATE saga_alert_rule SET failures = ?, next_at = ?, fault = ? WHERE " + when.sql,
			Args: append([]any{r.Failures + 1, moment(next), fault}, when.args...)})
	return err
}

// Untold tells whether anything waits to be told.
func (s *AlertRules) Untold(ctx context.Context) (bool, error) {
	var n int64
	err := s.DB.QueryOne(ctx, rq.Weak, rq.Stmt{SQL: "SELECT EXISTS (SELECT 1 FROM saga_alert_news WHERE tenant_id = ?)", Args: []any{s.Tenant}}, &n)
	return n != 0, err
}

// News gives what waits to be told, in its order.
func (s *AlertRules) News(ctx context.Context, limit int) ([]AlertNews, error) {
	rows, err := s.DB.Query(ctx, rq.Weak, rq.Stmt{SQL: "SELECT id, rule, what, severity, data, actor_kind, actor_id FROM saga_alert_news" +
		" WHERE tenant_id = ? ORDER BY seq LIMIT ?", Args: []any{s.Tenant, limit}})
	if err != nil {
		return nil, err
	}
	var out []AlertNews
	for rows.Next() {
		var n AlertNews
		if err := rows.Scan(&n.ID, &n.Rule, &n.What, &n.Severity, &n.Data, &n.Actor.Kind, &n.Actor.ID); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, nil
}

// Told takes away what was told. When it is gone already, another copy told it, perhaps long ago and with other news
// since: then the present state of the alert is told once more, so that the last word is the right one.
func (s *AlertRules) Told(ctx context.Context, n AlertNews) error {
	res, err := s.DB.Exec(ctx, rq.Stmt{SQL: "DELETE FROM saga_alert_news WHERE tenant_id = ? AND id = ?", Args: []any{s.Tenant, n.ID}})
	if err != nil || res[0].RowsAffected > 0 || n.What != domain.Raised && n.What != domain.Cleared {
		return err
	}
	now := s.Clock.Now().UnixMilli()
	_, err = s.DB.Exec(ctx, rq.Stmt{SQL: "INSERT INTO saga_alert_news (id, rule, what, severity, data, tenant_id, created_at, updated_at)" +
		" SELECT ?, ?, CASE WHEN r.firing = 1 THEN 'raised' ELSE 'cleared' END, ?, CASE WHEN r.firing = 1" +
		" THEN json_object('rule', r.id, 'value', r.value, 'threshold', r.threshold) ELSE json_object('rule', ?) END, ?, ?, ?" +
		" FROM (SELECT 1) LEFT JOIN saga_alert_rule AS r ON r.tenant_id = ? AND r.id = ?" +
		" WHERE NOT EXISTS (SELECT 1" + alertsOf + ")",
		Args: []any{ids.New("aln"), n.Rule, n.Severity, n.Rule, s.Tenant, now, now, s.Tenant, n.Rule, s.Tenant, n.Rule}})
	return err
}
