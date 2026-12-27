//go:build integration

package app

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/query"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
)

// alerting is the alert rules on the development stores. Time is the test's own, and so is what is told.
type alerting struct {
	*reading
	clock *testkit.FakeClock
	rules *store.AlertRules
	judge *query.Judge
	told  *named
	admin string
}

// named is the queue with the ids that it was given.
type named struct {
	*testkit.FakeQueue
	ids []string
}

func (q *named) PublishAs(ctx context.Context, subject, id string, actor queue.Actor, data any) error {
	q.ids = append(q.ids, id)
	return q.Publish(ctx, subject, actor, data)
}

func alerts(t *testing.T) *alerting {
	t.Helper()
	r := queryService(t)
	a := &alerting{reading: r, clock: testkit.Clock(r.now.Truncate(time.Minute)), admin: r.token(t, "admin")}
	a.rules = &store.AlertRules{DB: r.s.db, Tenant: r.s.stack.Tenant, Clock: a.clock}
	a.told = &named{FakeQueue: testkit.Queue(r.s.stack.Tenant, a.clock)}
	a.judge = a.copy("cpy_a")
	r.queries.Rules, r.queries.Configs = a.rules, &store.ScoreConfigs{DB: r.s.db, Tenant: r.s.stack.Tenant}
	return a
}

// copy is one copy of the worker.
func (a *alerting) copy(holder string) *query.Judge {
	return &query.Judge{Rules: a.rules, Traces: a.readsBy(a.reader()), Queue: a.told, Clock: a.clock, Holder: holder,
		Waiting: func(context.Context) (queue.Waiting, error) { return queue.Waiting{}, nil }}
}

func (a *alerting) rounds(t *testing.T, n int) {
	t.Helper()
	for range n {
		require.NoError(t, a.judge.Round(t.Context()))
		a.clock.Add(time.Minute)
	}
}

// heard gives what was told of alerts since the last call.
func (a *alerting) heard(t *testing.T) []string {
	t.Helper()
	var out []string
	for _, s := range a.told.Sent("") {
		var d struct {
			Key, Rule string
		}
		require.NoError(t, json.Unmarshal(s.Data, &d))
		out = append(out, strings.TrimPrefix(s.Subject, "odin.saga.")+" "+strings.TrimPrefix(d.Key, "saga.rule.")+d.Rule)
	}
	a.told = &named{FakeQueue: testkit.Queue(a.s.stack.Tenant, a.clock)}
	a.judge.Queue = a.told
	return out
}

func (a *alerting) rule(t *testing.T, change func(*domain.AlertRule)) store.AlertRule {
	t.Helper()
	r := domain.AlertRule{Title: "a rule", Measure: domain.ErrorRate, Window: 10, For: 1, Op: "above", Threshold: 0.2, Severity: "warning",
		Enabled: true}
	if change != nil {
		change(&r)
	}
	made, err := a.rules.Create(t.Context(), r, queue.Actor{Kind: "user", ID: "usr_admin"})
	require.NoError(t, err)
	require.True(t, ids.Valid(made.ID, "arl"), made.ID)
	return made
}

func (a *alerting) state(t *testing.T, id string) store.AlertRule {
	t.Helper()
	r, err := a.rules.Get(t.Context(), id)
	require.NoError(t, err)
	return r
}

// config makes a score config of the installation.
func (a *alerting) config(t *testing.T, id, name, kind string) {
	t.Helper()
	_, err := a.s.db.Exec(t.Context(), rq.Stmt{SQL: "INSERT INTO saga_score_config (id, name, type, tenant_id, created_at, updated_at)" +
		" VALUES (?, ?, ?, ?, 1, 1)", Args: []any{id, name, kind, a.s.stack.Tenant}})
	require.NoError(t, err)
}

// prepared writes four calls that a rule of chat, m1, p1 and prod looks at in the window that is judged now, and beside
// them one call for each reason not to look at it. Each of those would change every measure.
func (a *alerting) prepared(t *testing.T) {
	t.Helper()
	to := a.clock.Now().Add(-query.Settle)
	// call is a call that ended at the given time before the end of the window.
	call := func(id string, ended time.Duration, ms uint32, change func(*domain.Span)) chq.Row {
		row := a.span("tr_"+id, id, 0, func(s *domain.Span) {
			s.At, s.Ms, s.Name, s.Model, s.Provider = to.Add(-ended-time.Duration(ms)*time.Millisecond), ms, "chat", "m1", "p1"
			s.Tags, s.Credits, s.GuardCredits = domain.Pairs{"env": "prod"}, 1000, 500
		})
		if change != nil {
			change(row.Span)
		}
		return row
	}
	wrong := func(id string, change func(*domain.Span)) chq.Row {
		return call(id, 5*time.Minute, 40_000_000, func(s *domain.Span) {
			s.Status, s.Credits, s.FirstMs = "error", 1_000_000, 9000
			change(s)
		})
	}
	ended := wrong("ended", func(*domain.Span) {})
	ended.RowUntil = a.clock.Now().Add(-time.Hour)
	before := wrong("four", func(*domain.Span) {})
	four := call("four", 9*time.Minute, 3_600_000, func(s *domain.Span) { s.Status = "error" })
	before.At, before.WrittenAt = four.At, a.now.Add(-time.Minute)
	a.write(t, before)
	a.write(t,
		call("one", time.Minute, 100, func(s *domain.Span) { s.FirstMs = 10 }),
		call("two", 2*time.Minute, 200, func(s *domain.Span) { s.FirstMs = 20 }),
		call("three", 10*time.Minute, 300, func(s *domain.Span) { s.FirstMs = 30 }), // just inside
		four, // began long before the window and ended in it
		ended,
		wrong("foreign", func(s *domain.Span) { s.Tenant = "other" }),
		wrong("name", func(s *domain.Span) { s.Name = "embed" }),
		wrong("model", func(s *domain.Span) { s.Model = "m2" }),
		wrong("provider", func(s *domain.Span) { s.Provider = "p2" }),
		wrong("tag", func(s *domain.Span) { s.Tags = domain.Pairs{"env": "test"} }),
		wrong("untagged", func(s *domain.Span) { s.Tags = nil }),
		wrong("step", func(s *domain.Span) { s.Kind, s.Source = "step", "api" }),
		wrong("early", func(s *domain.Span) { s.At = s.At.Add(-5*time.Minute - time.Millisecond) }),
		wrong("late", func(s *domain.Span) { s.At = s.At.Add(5 * time.Minute) }))

	score := func(id, config string, value float64, at time.Time, text string, removed bool) chq.NewScore {
		return chq.NewScore{ID: "scr_" + id, Trace: "tr_" + id, Config: config, Name: "quality", Number: value, Text: text, Source: "api", At: at,
			CommentUntil: a.now.Add(time.Hour), CommentMost: a.now.Add(time.Hour), Removed: removed}
	}
	spans := chq.Spans{Conn: a.s.trace.Conn, In: here}
	in := to.Add(-5 * time.Minute)
	require.NoError(t, spans.Scores(t.Context(), a.s.stack.Tenant, []chq.NewScore{score("again", "scc_n", 900, in.Add(-time.Second), "", false)}))
	require.NoError(t, spans.Scores(t.Context(), a.s.stack.Tenant, []chq.NewScore{score("again", "scc_n", 3, in, "", false),
		score("first", "scc_n", 1, to.Add(-10*time.Minute), "", false), score("other", "scc_m", 900, in, "", false),
		score("gone", "scc_n", 900, in, "", true), score("text", "scc_n", 0, in, "kind", false),
		score("early", "scc_n", 900, to.Add(-10*time.Minute-time.Millisecond), "", false), score("late", "scc_n", 900, to, "", false)}))
	require.NoError(t, spans.Scores(t.Context(), "other", []chq.NewScore{score("foreign", "scc_n", 900, in, "", false)}))
}

// Each measure has the value of the prepared rows and of no other, opens its alert once and closes it once.
func TestRule_RaisesAndClears(t *testing.T) {
	a := alerts(t)
	a.config(t, "scc_n", "quality", "number")
	a.prepared(t)
	measures := map[string]struct {
		threshold, value float64
	}{
		domain.ErrorRate: {0.2, 0.25}, domain.LatencyP95: {3_000_000, 300 + 0.85*(3_600_000-300)}, domain.FirstByteP95: {25, 29},
		domain.CostPerHour: {30_000, 36_000}, domain.CallsPerMinute: {0.3, 0.4}, domain.ScoreAverage: {1.5, 2},
	}
	made := map[string]store.AlertRule{}
	for measure, c := range measures {
		made[measure] = a.rule(t, func(r *domain.AlertRule) {
			r.Measure, r.Threshold = measure, c.threshold
			r.Filter = domain.AlertFilter{Name: []string{"chat", "talk"}, Model: []string{"m1"}, Provider: []string{"p1"}, Tags: domain.Pairs{"env": "prod"}}
			if measure == domain.ScoreAverage {
				r.Filter = domain.AlertFilter{Config: "scc_n"}
			}
		})
	}
	// The rows stand where they are while the clock goes on, so the first judgement is the one with exact values.
	a.rounds(t, 1)
	for measure, c := range measures {
		s := a.state(t, made[measure].ID).State
		require.NotNil(t, s.Value, measure)
		require.InEpsilon(t, c.value, *s.Value, 0.001, measure)
		require.Equal(t, domain.Holds, s.Result, measure)
		require.False(t, s.Firing, "%s: one window alone opens nothing", measure)
	}
	a.heard(t)
	// A minute later a call that ended at the edge is inside, and every measure is over its threshold still.
	a.rounds(t, 1)
	opened := a.heard(t)
	a.clock.Add(20 * time.Minute)
	a.rounds(t, 7)
	ended := a.heard(t)
	for measure := range measures {
		t.Run(measure, func(t *testing.T) {
			id := made[measure].ID
			require.Equal(t, 1, count(opened, "alert.raised "+id), "%v", opened)
			require.Equal(t, 1, count(ended, "alert.cleared "+id), "%v", ended)
			require.Zero(t, count(ended, "alert.raised "+id))
			s := a.state(t, id).State
			require.False(t, s.Firing)
			if measure == domain.CostPerHour || measure == domain.CallsPerMinute {
				require.Equal(t, domain.HoldsNot, s.Result)
				require.Zero(t, *s.Value)
			} else {
				require.Equal(t, domain.NoData, s.Result, "nothing to measure is not zero")
				require.Nil(t, s.Value)
			}
		})
	}
}

func count(list []string, want string) int {
	n := 0
	for _, v := range list {
		if v == want {
			n++
		}
	}
	return n
}

func TestRule_NoRows_NoValue_Clears(t *testing.T) {
	a := alerts(t)
	r := a.rule(t, nil)
	a.rounds(t, 3)
	require.Equal(t, []string{"alert_rule.created " + r.ID}, a.heard(t), "no calls open nothing")
	require.Equal(t, domain.NoData, a.state(t, r.ID).State.Result)

	to := a.clock.Now().Add(-query.Settle)
	a.write(t, a.span("tr", "a", 0, func(s *domain.Span) { s.At, s.Status = to.Add(-time.Second), "error" }))
	a.rounds(t, 11)
	require.Equal(t, []string{"alert.raised " + r.ID}, a.heard(t), "one call that failed is all of them")
	require.Equal(t, domain.NoData, a.state(t, r.ID).State.Result)
	require.True(t, a.state(t, r.ID).State.Firing, "one empty window ends no alert")
	a.rounds(t, 8)
	require.Equal(t, []string{"alert.cleared " + r.ID}, a.heard(t))
}

func TestRule_Limit100(t *testing.T) {
	a := alerts(t)
	_, err := a.s.db.Exec(t.Context(), foreign("arl_other")) // a rule of another tenant takes no place
	require.NoError(t, err)
	for range store.MostAlertRules - 1 {
		a.rule(t, nil)
	}
	// The last place goes to one of those who ask at once.
	var wg sync.WaitGroup
	full := make([]error, 5)
	for i := range full {
		wg.Go(func() {
			_, full[i] = a.rules.Create(t.Context(), domain.AlertRule{Title: "x", Measure: domain.ErrorRate, Window: 1, For: 1, Op: "above",
				Severity: "info"}, queue.Actor{})
		})
	}
	wg.Wait()
	slices.SortFunc(full, func(x, y error) int { return strings.Compare(fmt.Sprint(x), fmt.Sprint(y)) })
	require.NoError(t, full[0])
	for _, err := range full[1:] {
		require.ErrorIs(t, err, store.ErrTooManyRules)
	}
	status, body := a.do(t, a.admin, "POST", "/saga/v1/alert-rules", newRule)
	require.Equal(t, http.StatusBadRequest, status, body)
	require.Contains(t, body, `"field":"alert_rules"`)
	list, err := a.rules.List(t.Context())
	require.NoError(t, err)
	require.Len(t, list, store.MostAlertRules)
	require.Equal(t, []string{"100"}, read(t, a.s.db, "SELECT CAST(count(*) AS TEXT) FROM saga_alert_news"), "what was refused is not told either")
}

const newRule = `{"title":"errors of chat","measure":"error_rate","filter":{"name":["chat"],"tags":{"env":"prod"}},"window_minutes":15,` +
	`"op":"above","threshold":0.2,"severity":"critical"}`

// foreign is a rule of another tenant, written by a copy from before the columns of 0003: it names none of them.
func foreign(id string) rq.Stmt {
	return rq.Stmt{SQL: "INSERT INTO saga_alert_rule (id, title, measure, filter, window_minutes, op, threshold, severity, enabled, firing," +
		" tenant_id, created_at, updated_at) VALUES (?, 'hushforeign', 'error_rate', '{}', 5, 'above', 0.1, 'warning', 1, 1, 'other', 1, 1)", Args: []any{id}}
}

func TestRules_Routes(t *testing.T) {
	a := alerts(t)
	a.config(t, "scc_"+strings.Repeat("0", 26), "quality", "number")
	a.config(t, "scc_"+strings.Repeat("1", 26), "tone", "category")
	other := ids.New("arl")
	_, err := a.s.db.Exec(t.Context(), foreign(other))
	require.NoError(t, err)
	const all = "/saga/v1/alert-rules"

	status, body := a.do(t, a.admin, "POST", all, newRule)
	require.Equal(t, http.StatusCreated, status, body)
	var rule struct {
		ID      string
		Version int64
	}
	require.NoError(t, json.Unmarshal([]byte(body), &rule))
	require.JSONEq(t, `{"id":"`+rule.ID+`","title":"errors of chat","measure":"error_rate","filter":{"name":["chat"],"tags":{"env":"prod"}},
		"window_minutes":15,"for_minutes":2,"op":"above","threshold":0.2,"severity":"critical","enabled":true,"version":1,
		"firing":false,"result":"none","value":null,"judged_until":null,"skipped":0,"failures":0,"fault":null}`, body)
	one := all + "/" + rule.ID

	t.Run("rights", func(t *testing.T) {
		for _, c := range [][3]string{{"POST", all, newRule}, {"PATCH", one, `{"version":1,"enabled":false}`}, {"DELETE", one, ""}} {
			for _, who := range []string{a.see, a.dev, a.issuer.Key(t, "saga.traces.read", "saga.content.read", "saga.ingest")} {
				status, body := a.do(t, who, c[0], c[1], c[2])
				require.Equal(t, http.StatusForbidden, status, "%s %s", c[0], body)
			}
			status, _ := a.do(t, "", c[0], c[1], c[2])
			require.Equal(t, http.StatusUnauthorized, status)
		}
		for _, path := range []string{all, one} {
			status, _ := a.do(t, a.see, "GET", path, "")
			require.Equal(t, http.StatusOK, status, "a reader sees the rules")
			status, _ = a.do(t, "", "GET", path, "")
			require.Equal(t, http.StatusUnauthorized, status)
			status, _ = a.do(t, a.issuer.Key(t, "saga.traces.read", "saga.content.read"), "GET", path, "")
			require.Equal(t, http.StatusForbidden, status)
		}
	})
	t.Run("another tenant", func(t *testing.T) {
		_, body := a.do(t, a.admin, "GET", all, "")
		require.NotContains(t, body, "hushforeign")
		require.Equal(t, []string{rule.ID}, column(t, body, "rules", "id"))
		for _, id := range []string{other, ids.New("arl"), "x"} {
			for _, c := range [][2]string{{"GET", ""}, {"PATCH", `{"version":1,"title":"mine"}`}, {"DELETE", ""}} {
				status, body := a.do(t, a.admin, c[0], all+"/"+id, c[1])
				require.Equal(t, http.StatusNotFound, status, "%s %s %s", c[0], id, body)
			}
		}
		a.rounds(t, 2)
		require.Equal(t, []string{"hushforeign 1 0"}, read(t, a.s.db,
			"SELECT title || ' ' || version || ' ' || judged_to FROM saga_alert_rule WHERE tenant_id = 'other'"), "neither changed nor judged")
	})
	t.Run("refused", func(t *testing.T) {
		with := func(old, now string) string {
			require.Contains(t, newRule, old)
			return strings.Replace(newRule, old, now, 1)
		}
		filter := `{"name":["chat"],"tags":{"env":"prod"}}`
		score := func(filter string) string {
			return strings.Replace(with(`"error_rate"`, `"score_average"`), `{"name":["chat"],"tags":{"env":"prod"}}`, filter, 1)
		}
		for _, c := range [][2]string{
			{with(`"errors of chat"`, `""`), "title"}, {with(`"error_rate"`, `"count() -- hush"`), "measure"}, {with(`15`, `0`), "window_minutes"},
			{with(`"above"`, `"hush"`), "op"}, {with(`0.2`, `2`), "threshold"}, {with(`"critical"`, `"hush"`), "severity"},
			{with(`"title"`, `"for_minutes":0,"title"`), "for_minutes"},
			// Nothing of a person, of a conversation or of the content can be asked.
			{with(filter, `{"user":"usr_hush"}`), "filter"}, {with(filter, `{"session":"hush"}`), "filter"}, {with(filter, `{"q":"hush"}`), "filter"},
			{with(filter, `{"score":{"name":"hush","op":"above","value":1}}`), "filter"}, {with(filter, `{"code":["hush"]}`), "filter"},
			{with(filter, `{"tags":{"hush hush":"x"}}`), "filter"}, {with(filter, `{"name":"hush"}`), "filter"},
			{with(filter, `{"config":"scc_hush"}`), "filter"}, {score(`{}`), "filter"}, {score(`{"config":"scc_hush"}`), "filter"},
			{score(`{"config":"` + ids.New("scc") + `"}`), "filter"}, {score(`{"config":"scc_` + strings.Repeat("1", 26) + `"}`), "filter"},
		} {
			status, body := a.do(t, a.admin, "POST", all, c[0])
			require.Equal(t, http.StatusBadRequest, status, "%s %s", c[0], body)
			require.Contains(t, body, `"field":"`+c[1]+`"`, c[0])
			require.NotContains(t, body, "hush")
		}
		status, body := a.do(t, a.admin, "POST", all, with(`"title"`, `"hush":1,"title"`))
		require.Equal(t, http.StatusBadRequest, status)
		require.NotContains(t, body, "hush")
		status, body = a.do(t, a.admin, "POST", all, strings.Replace(score(`{"config":"scc_`+strings.Repeat("0", 26)+`"}`), "0.2", "-5", 1))
		require.Equal(t, http.StatusCreated, status, body)
	})
	t.Run("changed", func(t *testing.T) {
		status, body := a.do(t, a.admin, "PATCH", one, `{"title":"x"}`)
		require.Equal(t, http.StatusBadRequest, status, body)
		status, body = a.do(t, a.admin, "PATCH", one, `{"version":1,"threshold":7}`)
		require.Equal(t, http.StatusBadRequest, status, body)
		status, body = a.do(t, a.admin, "PATCH", one, `{"version":1,"measure":"score_average"}`)
		require.Equal(t, http.StatusBadRequest, status, body)
		status, body = a.do(t, a.admin, "PATCH", one, `{"version":1,"threshold":0.4,"filter":{"model":["m1"]},"for_minutes":9}`)
		require.Equal(t, http.StatusOK, status, body)
		require.Contains(t, body, `"version":2`)
		require.Contains(t, body, `"filter":{"model":["m1"]}`)
		status, body = a.do(t, a.admin, "PATCH", one, `{"version":1,"threshold":0.5}`)
		require.Equal(t, http.StatusConflict, status, body)
		status, body = a.do(t, a.see, "GET", one, "")
		require.Equal(t, http.StatusOK, status)
		require.Contains(t, body, `"threshold":0.4`)
		require.Contains(t, body, `"for_minutes":9`)
	})
	t.Run("deleted", func(t *testing.T) {
		status, _ := a.do(t, a.admin, "DELETE", one, "")
		require.Equal(t, http.StatusNoContent, status)
		status, _ = a.do(t, a.admin, "GET", one, "")
		require.Equal(t, http.StatusNotFound, status)
	})
	// The history is in the stream of events, with who did it and no value.
	a.heard(t)
	a.rule(t, nil)
	require.NoError(t, a.judge.Round(t.Context()))
	status, body = a.do(t, a.admin, "POST", all, newRule)
	require.Equal(t, http.StatusCreated, status, body)
	require.NoError(t, json.Unmarshal([]byte(body), &rule))
	a.do(t, a.admin, "PATCH", all+"/"+rule.ID, `{"version":1,"title":"hush","window_minutes":20,"severity":"critical"}`)
	a.do(t, a.admin, "DELETE", all+"/"+rule.ID, "")
	require.NoError(t, a.judge.Round(t.Context()))
	var history []string
	for _, s := range a.told.Sent("") {
		if !strings.Contains(string(s.Data), rule.ID) {
			continue
		}
		require.NotNil(t, s.Actor)
		require.Equal(t, "user", s.Actor.Kind)
		require.True(t, ids.Valid(s.Actor.ID, "usr"))
		history = append(history, s.Subject+" "+string(s.Data))
	}
	require.Equal(t, []string{`odin.saga.alert_rule.created {"rule":"` + rule.ID + `"}`,
		`odin.saga.alert_rule.changed {"fields":["title","window_minutes"],"rule":"` + rule.ID + `"}`,
		`odin.saga.alert_rule.deleted {"rule":"` + rule.ID + `"}`}, history)
}

// opened is a rule with an open alert that was told.
func (a *alerting) opened(t *testing.T) store.AlertRule {
	t.Helper()
	r := a.rule(t, nil)
	fence := a.claimed(t, a.judge.Holder, time.Minute)
	v := 0.5
	done, err := a.rules.Save(t.Context(), fence, a.clock.Now(), r, domain.AlertState{Firing: true, Result: domain.Holds, Value: &v, Judged: a.clock.Now(),
		Told: a.clock.Now()}, domain.Raised, `{"rule":"`+r.ID+`"}`)
	require.NoError(t, err)
	require.True(t, done)
	return a.state(t, r.ID)
}

// Whoever ends or changes the question of a rule ends its alert, and nobody is left with one that never closes.
func TestRules_ChangedOrDeleted_AlertEnds(t *testing.T) {
	a := alerts(t)
	by := queue.Actor{Kind: "user", ID: "usr_admin"}
	for name, c := range map[string]struct {
		do   func(r store.AlertRule) error
		told []string
	}{
		"title": {func(r store.AlertRule) error {
			_, err := a.rules.Change(t.Context(), r.ID, r.Version, func(r *domain.AlertRule) error { r.Title = "b"; return nil }, by)
			return err
		}, []string{"alert_rule.changed"}},
		"threshold": {func(r store.AlertRule) error {
			_, err := a.rules.Change(t.Context(), r.ID, r.Version, func(r *domain.AlertRule) error { r.Threshold = 0.9; return nil }, by)
			return err
		}, []string{"alert_rule.changed", "alert.cleared"}},
		"switched off": {func(r store.AlertRule) error {
			_, err := a.rules.Change(t.Context(), r.ID, r.Version, func(r *domain.AlertRule) error { r.Enabled = false; return nil }, by)
			return err
		}, []string{"alert_rule.changed", "alert.cleared"}},
		"deleted": {func(r store.AlertRule) error { return a.rules.Delete(t.Context(), r.ID, by) }, []string{"alert_rule.deleted", "alert.cleared"}},
	} {
		t.Run(name, func(t *testing.T) {
			r := a.opened(t)
			require.True(t, r.State.Firing)
			require.NoError(t, a.judge.Round(t.Context()))
			a.heard(t)
			require.NoError(t, c.do(r))
			if name == "title" {
				require.True(t, a.state(t, r.ID).State.Firing, "a new title changes nothing of the alert")
			}
			require.NoError(t, a.judge.Round(t.Context()))
			var want []string
			for _, w := range c.told {
				want = append(want, w+" "+r.ID)
			}
			require.Equal(t, want, a.heard(t))
			if name == "threshold" || name == "switched off" {
				s := a.state(t, r.ID).State
				require.False(t, s.Firing)
				require.Zero(t, s.Told)
			}
		})
	}
}

// Two copies never judge as one: the lease has a number that grows with each holder, and the store takes a judgement
// only with the number of now.
func TestRules_LeaseAndFence(t *testing.T) {
	a := alerts(t)
	r := a.rule(t, nil)
	_, err := a.s.db.Exec(t.Context(), rq.Stmt{SQL: "DELETE FROM saga_alert_news"})
	require.NoError(t, err)
	claim := func(rules *store.AlertRules, holder string) (int64, bool) {
		t.Helper()
		fence, mine, err := rules.Claim(t.Context(), holder, a.clock.Now(), time.Minute)
		require.NoError(t, err)
		return fence, mine
	}
	news := func() []string {
		return read(t, a.s.db, "SELECT what || ' ' || rule FROM saga_alert_news ORDER BY seq")
	}
	other := &store.AlertRules{DB: a.s.db, Tenant: "other", Clock: a.clock}
	_, mine := claim(other, "cpy_z")
	require.True(t, mine)
	first, mine := claim(a.rules, "cpy_a")
	require.True(t, mine, "the lease of another tenant is another one")
	again, mine := claim(a.rules, "cpy_a")
	require.True(t, mine)
	require.Equal(t, first, again, "a holder that goes on keeps its number")
	_, mine = claim(a.rules, "cpy_b")
	require.False(t, mine)

	a.clock.Add(time.Minute)
	second, mine := claim(a.rules, "cpy_b")
	require.True(t, mine, "a lease ends by itself")
	require.Greater(t, second, first)
	open := domain.AlertState{Firing: true, Result: domain.Holds, Judged: a.clock.Now(), Told: a.clock.Now()}
	save := func(fence int64, r store.AlertRule, s domain.AlertState) bool {
		t.Helper()
		return a.save(t, fence, r, s)
	}
	require.False(t, save(first, r, open), "the one that slept writes nothing")
	a.fail(t, first, r)
	require.Zero(t, a.state(t, r.ID).Failures)
	require.False(t, a.state(t, r.ID).State.Firing)
	require.Empty(t, news(), "and tells nothing")

	stale := r
	stale.Version = 9
	require.False(t, save(second, stale, open), "a judgement of the rule as it was before a change")
	strange := &store.AlertRules{DB: a.s.db, Tenant: "other", Clock: a.clock}
	z, mine := claim(strange, "cpy_y")
	require.True(t, mine)
	done, err := strange.Save(t.Context(), z, a.clock.Now(), r, open, domain.Raised, "{}")
	require.NoError(t, err)
	require.False(t, done, "another tenant judges nothing of this one")
	require.Empty(t, news())

	require.True(t, save(second, r, open))
	require.False(t, save(second, r, open), "a window is judged once")
	later := open
	later.Judged = open.Judged.Add(time.Minute)
	require.False(t, save(second, r, later), "a newer window, judged from what was so before the last judgement")
	a.fail(t, second, r)
	require.Zero(t, a.state(t, r.ID).Failures, "nor does a failure count for a rule that another has judged since")
	require.Equal(t, []string{"raised " + r.ID}, news())
	got := a.state(t, r.ID)
	require.True(t, got.State.Firing)
	require.True(t, got.State.Judged.Equal(open.Judged))
	require.Nil(t, got.State.Value)
	require.Equal(t, r.Version, got.Version, "a judgement is no change by a person")

	list, err := strange.News(t.Context(), 10)
	require.NoError(t, err)
	require.Empty(t, list)
	waits, err := strange.Untold(t.Context())
	require.NoError(t, err)
	require.False(t, waits, "what waits is another tenant's")
	list, err = a.rules.News(t.Context(), 10)
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.NoError(t, strange.Told(t.Context(), list[0]))
	list, err = a.rules.News(t.Context(), 10)
	require.NoError(t, err)
	require.Len(t, list, 1, "another tenant takes away nothing of this one")
	require.NoError(t, a.rules.Release(t.Context(), "cpy_a"), "not its own any more")
	_, mine = claim(a.rules, "cpy_c")
	require.False(t, mine)
	require.NoError(t, a.rules.Release(t.Context(), "cpy_b"))
	third, mine := claim(a.rules, "cpy_c")
	require.True(t, mine, "a copy that ends leaves the work at once")
	require.Greater(t, third, second)
}

// While nobody can be told, only the newest pair of a rule is kept, so what is told in the end is how it is.
func TestRules_News_BoundedAndInOrder(t *testing.T) {
	a := alerts(t)
	r := a.rule(t, nil)
	_, err := a.s.db.Exec(t.Context(), rq.Stmt{SQL: "DELETE FROM saga_alert_news"})
	require.NoError(t, err)
	fence := a.claimed(t, "cpy_a", time.Hour)
	var state domain.AlertState
	change := func(news string) {
		t.Helper()
		a.clock.Add(time.Minute)
		r.State = state
		state.Firing, state.Judged = news == domain.Raised, a.clock.Now()
		done, err := a.rules.Save(t.Context(), fence, a.clock.Now(), r, state, news, `{"n":`+strconv.FormatInt(a.clock.Now().UnixMilli(), 10)+`}`)
		require.NoError(t, err)
		require.True(t, done)
	}
	waiting := func() []string {
		t.Helper()
		list, err := a.rules.News(t.Context(), 100)
		require.NoError(t, err)
		var out []string
		for _, n := range list {
			out = append(out, n.What)
		}
		return out
	}
	change(domain.Raised)
	change(domain.Raised) // a reminder of what nobody heard yet is none
	require.Equal(t, []string{"raised"}, waiting())
	change(domain.Cleared)
	require.Equal(t, []string{"raised", "cleared"}, waiting())
	for range 10 {
		change(domain.Raised)
		require.Equal(t, []string{"raised"}, waiting())
		change(domain.Cleared)
		require.Equal(t, []string{"raised", "cleared"}, waiting())
	}
	change(domain.Raised)

	// A copy that slept may tell what another has told long ago. It finds that out, and what is so now is told after it.
	list, err := a.rules.News(t.Context(), 100)
	require.NoError(t, err)
	require.NoError(t, a.rules.Told(t.Context(), list[0]))
	require.Empty(t, waiting())
	change(domain.Cleared)
	later, err := a.rules.News(t.Context(), 100)
	require.NoError(t, err)
	require.NoError(t, a.rules.Told(t.Context(), later[0]))
	require.NoError(t, a.rules.Told(t.Context(), list[0]))
	require.Equal(t, []string{"cleared"}, waiting())
	untold, err := a.rules.Untold(t.Context())
	require.NoError(t, err)
	require.True(t, untold)
}

// The program itself: two copies of the query service on the real stores and the real queue judge a rule that was set
// by its route, tell the stream of it, and give the lease back when they end.
func TestQuery_JudgesTheRules(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	r := queriesOn(t, s)
	nc, err := nats.Connect(s.stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	events, err := nc.SubscribeSync("odin.saga.alert_rule.created")
	require.NoError(t, err)
	require.NoError(t, nc.Flush())
	r.write(t, r.span("tr", "a", 10*time.Minute, func(s *domain.Span) { s.Status = "error" }))
	start := func(service, public string) (stop func()) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), s.program, service)
		cmd.Env = append(slices.Clone(s.env), "ODIN_BASE_URL="+r.issuer.Base, "ODIN_HTTP_ADDR="+public, "ODIN_INTERNAL_ADDR="+freeAddress(t))
		pipe, err := cmd.StdoutPipe()
		require.NoError(t, err)
		var log strings.Builder
		cmd.Stderr = &log
		require.NoError(t, cmd.Start())
		t.Cleanup(func() { _ = cmd.Process.Kill() })
		lines := bufio.NewScanner(pipe)
		for !strings.Contains(log.String(), `"service.ready"`) {
			require.True(t, lines.Scan(), "the service ended:\n%s", log.String())
			log.WriteString(lines.Text() + "\n")
		}
		return func() {
			require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
			for lines.Scan() {
				log.WriteString(lines.Text() + "\n")
			}
			require.NoError(t, cmd.Wait(), log.String())
			s.noSecretIn(t, log.String())
		}
	}
	// The writer says where it stands in the queue; without it no window is known to be whole.
	stops := []func(){start("ingest", freeAddress(t))}
	base := freeAddress(t)
	stops = append(stops, start("query", base), start("query", freeAddress(t)))

	req, err := http.NewRequestWithContext(t.Context(), "POST", "http://"+base+"/saga/v1/alert-rules", strings.NewReader(
		`{"title":"t","measure":"error_rate","window_minutes":60,"op":"above","threshold":0.5,"severity":"info"}`))
	require.NoError(t, err)
	req.Header.Set("Authorization", "Bearer "+r.issuer.Token(t, map[string]any{"role": "admin", "tid": s.stack.Tenant}))
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.NoError(t, res.Body.Close())
	require.Equal(t, http.StatusCreated, res.StatusCode)

	rules := &store.AlertRules{DB: s.db, Tenant: s.stack.Tenant, Clock: testkit.Clock(time.Now())}
	require.Eventually(t, func() bool {
		list, err := rules.List(t.Context())
		return err == nil && len(list) == 1 && list[0].State.Result == domain.Holds && *list[0].State.Value == 1
	}, 3*time.Minute, 100*time.Millisecond, "the running service judges nothing")
	wait, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for told := false; !told; {
		m, err := events.NextMsgWithContext(wait)
		require.NoError(t, err, "the stream was told nothing")
		told = strings.Contains(string(m.Data), s.stack.Tenant)
	}
	require.NotEmpty(t, read(t, s.db, "SELECT holder FROM saga_lease WHERE until > 0"))
	for _, stop := range stops {
		stop()
	}
	require.Empty(t, read(t, s.db, "SELECT holder FROM saga_lease WHERE until > 0"), "the lease of a copy that ended is free")
}
