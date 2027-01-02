//go:build integration

package app

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/once"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/ledger"
	"github.com/iRavenIO/saga/internal/ledger/ledgertest"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/iRavenIO/vor/tell"
)

// limits are those of a service: the Idempotency-Keys are in the cache and in rqlite.
func (s *setup) limits(t *testing.T) httpx.Limits {
	t.Helper()
	keys, err := once.Open(s.db, store.KeyPrefix, clock.System{})
	require.NoError(t, err)
	return httpx.Limits{Product: "saga", Cache: s.store, Clock: clock.System{}, Keys: keys}
}

// clearCache removes every answer that the cache keeps, and gives how many there were.
func (s *setup) clearCache(t *testing.T) int {
	t.Helper()
	v, err := s.store.Run(t.Context(), cache.NewScript("return redis.call('KEYS', 'saga:idem:*')"), nil)
	require.NoError(t, err)
	kept := v.([]any)
	for _, k := range kept {
		require.NoError(t, s.store.Del(t.Context(), k.(string)))
	}
	return len(kept)
}

// loseCache is clearCache after a request whose answer the cache has.
func (s *setup) loseCache(t *testing.T) {
	t.Helper()
	require.NotZero(t, s.clearCache(t))
}

// breakOff leaves things as a service does that stopped after its last write and before its answer, a minute later.
func (s *setup) breakOff(t *testing.T) {
	t.Helper()
	s.clearCache(t) // an answer that came from rqlite is not in the cache
	res, err := s.db.Exec(t.Context(), rq.Stmt{SQL: "UPDATE saga_request_key SET answer = NULL, claimed_until = 0 WHERE made <> ''"})
	require.NoError(t, err)
	require.NotZero(t, res[0].RowsAffected)
}

// again sends a request with a key and wants 201.
func again(t *testing.T, a *api, who, key, path, body string) string {
	t.Helper()
	status, answer := a.do(t, who, "POST", path, body, "Idempotency-Key", key)
	require.Equal(t, 201, status, answer)
	return answer
}

func TestRepeat_NothingIsMadeTwice(t *testing.T) {
	e := evalsOn(t)
	e.queries.Rules = &store.AlertRules{DB: e.s.db, Tenant: e.s.stack.Tenant, Clock: clock.System{}}
	person := ids.New("usr")
	who := e.issuer.Token(t, m{"sub": person, "role": "admin"})
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	e.ask(t, who, "POST", "/saga/v1/admin/prompts", `{"name":"p","kind":"text"}`, 201)
	for _, c := range []struct {
		name, path, body, there string
		api                     *api
	}{
		{"experiment", "/saga/v1/experiments", `{"name":"x","dataset":"` + set + `","target":{"name":"fast"}}`, "SELECT id FROM saga_experiment", e.a},
		{"version", "/saga/v1/admin/prompts/p/versions", `{"body":"hello"}`, "SELECT made_with FROM saga_prompt_version", e.a},
		{"view", "/saga/v1/views", `{"name":"v","page":"traces","filter":{}}`, "SELECT id FROM saga_view", e.api},
		{"rule", "/saga/v1/alert-rules", newRule, "SELECT id FROM saga_alert_rule", e.api},
	} {
		t.Run(c.name, func(t *testing.T) {
			first := again(t, c.api, who, c.name, c.path, c.body)
			there := read(t, e.s.db, c.there)
			require.Len(t, there, 1)
			e.s.loseCache(t)
			require.JSONEq(t, first, again(t, c.api, who, c.name, c.path, c.body))
			e.s.breakOff(t)
			require.JSONEq(t, first, again(t, c.api, who, c.name, c.path, c.body))
			require.Equal(t, there, read(t, e.s.db, c.there))
			again(t, c.api, who, c.name+"-other", c.path, c.body)
			require.Len(t, read(t, e.s.db, c.there), 2, "another key is another request")
		})
	}

	// The kept answers name who made a thing. They go with the account.
	mine := "SELECT place FROM saga_request_key WHERE user = '" + httpx.UserHash(person) + "'"
	require.NotEmpty(t, read(t, e.s.db, mine))
	_, err := (&store.Deletions{DB: e.s.db, Tenant: e.s.stack.Tenant, Clock: clock.System{}}).RemovePerson(t.Context(), person)
	require.NoError(t, err)
	require.Empty(t, read(t, e.s.db, mine))
}

// A thing with a name of its own is made once too, and when it is deleted no kept answer names it.
func TestRepeat_AfterTheDeletion(t *testing.T) {
	e := evalsOn(t)
	e.queries.Rules = &store.AlertRules{DB: e.s.db, Tenant: e.s.stack.Tenant, Clock: clock.System{}}
	who := e.issuer.Token(t, m{"sub": ids.New("usr"), "role": "admin"})
	set, config := e.make(t, "/saga/v1/datasets", `{"name":"d"}`), e.config(t, "quality")
	for _, c := range []struct {
		name, path, body string
		api              *api
	}{
		{"dataset", "/saga/v1/datasets", `{"name":"secret name"}`, e.a},
		{"config", "/saga/v1/score-configs", `{"name":"secret name","type":"boolean"}`, e.a},
		{"queue", "/saga/v1/review-queues", `{"name":"secret name","configs":["` + config + `"],"filter":{}}`, e.a},
		{"judge", "/saga/v1/judges", `{"name":"secret name","model_name":"fast","instruction":"i","config":"` + config + `","filter":{}}`, e.a},
		{"experiment", "/saga/v1/experiments", `{"name":"secret name","dataset":"` + set + `","target":{"name":"fast"}}`, e.a},
		{"view", "/saga/v1/views", `{"name":"secret name","page":"traces","filter":{}}`, e.api},
		{"rule", "/saga/v1/alert-rules", strings.Replace(newRule, `"title":"`, `"title":"secret name `, 1), e.api},
		{"prompt", "/saga/v1/admin/prompts", `{"name":"secret-name","kind":"text"}`, e.a},
	} {
		t.Run(c.name, func(t *testing.T) {
			first := again(t, c.api, who, c.name, c.path, c.body)
			e.s.breakOff(t)
			require.JSONEq(t, first, again(t, c.api, who, c.name, c.path, c.body))
			if c.name == "prompt" {
				return // it is never deleted
			}
			var made struct {
				ID string `json:"id"`
			}
			require.NoError(t, json.Unmarshal([]byte(first), &made))
			e.s.breakOff(t)
			again(t, c.api, who, c.name, c.path, c.body) // so that an answer is kept
			if c.name == "experiment" {
				status, answer := c.api.do(t, who, "POST", c.path+"/"+made.ID+"/stop", "")
				require.Equal(t, 200, status, answer)
			}
			status, answer := c.api.do(t, who, "DELETE", c.path+"/"+made.ID, "")
			require.Equal(t, 204, status, answer)
			require.Empty(t, read(t, e.s.db, "SELECT place FROM saga_request_key WHERE answer IS NOT NULL AND made = '"+made.ID+"'"))
			status, answer = c.api.do(t, who, "POST", c.path, c.body, "Idempotency-Key", c.name)
			require.Equal(t, 404, status, answer)
		})
	}
}

// A judge and a prompt change only when the ledger can be told of it first.
func TestLedger_JudgesAndPrompts(t *testing.T) {
	e := evalsOn(t)
	b := &ledgertest.Book{}
	e.h.Ledger = ledger.Ledger{Teller: b, Installation: e.s.stack.Tenant}
	config := e.config(t, "quality")
	id := e.judge(t, config, "")
	at, prompts := "/saga/v1/judges/"+id, "/saga/v1/admin/prompts"
	e.ask(t, e.dev, "POST", prompts, `{"name":"p","kind":"text"}`, 201)
	b.Refuse = errs.New(tell.NotRecorded)
	e.ask(t, e.dev, "PATCH", at, `{"version":1,"name":"other"}`, 503)
	e.ask(t, e.dev, "DELETE", at, "", 503)
	e.ask(t, e.dev, "POST", prompts+"/p/versions", `{"body":"hello"}`, 503)
	require.Empty(t, read(t, e.s.db, "SELECT made_with FROM saga_prompt_version"))
	b.Refuse = nil
	e.ask(t, e.dev, "POST", prompts+"/p/versions", `{"body":"hello"}`, 201)
	e.ask(t, e.dev, "PUT", prompts+"/p/labels/live", `{"version":1}`, 200)
	e.ask(t, e.dev, "PUT", prompts+"/p/labels/live", `{"version":9}`, 404)
	e.ask(t, e.dev, "DELETE", prompts+"/p/labels/live", "", 204)
	e.ask(t, e.dev, "PATCH", at, `{"version":1,"name":"other"}`, 200)
	e.ask(t, e.dev, "PATCH", at, `{"version":1,"name":"again"}`, 409)
	e.ask(t, e.dev, "DELETE", at, "", 204)
	e.ask(t, e.dev, "DELETE", at, "", 404)
	var told []string
	for _, a := range b.Acts() {
		text, err := ledgertest.Text(a.End)
		require.NoError(t, err)
		for _, secret := range []string{"hello", "other", "quality", "live"} {
			require.NotContains(t, text, secret)
		}
		got := regexp.MustCompile(`"(judge|prompt|made|changed|removed|version|label_set|label_removed)"`).FindAllString(text, -1)
		slices.Sort(got)
		told = append(told, strings.Join(got, " ")+map[bool]string{true: " failed"}[a.Err != nil])
	}
	require.Equal(t, []string{`"judge" "made" "version"`, `"prompt" "version" "version"`, `"label_set" "prompt" "version"`, `"label_set" "prompt" failed`,
		`"label_removed" "prompt"`, `"changed" "judge" "version"`, `"changed" "judge" failed`, `"judge" "removed"`}, told)
}

func TestRepeat_Experiment_AsksTheModelOnce(t *testing.T) {
	e := evalsOn(t)
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[{"input":"a"},{"input":"b"}]}`, 201)
	e.say(func(int64, string) string { return "fine" })
	send := func() (id string) {
		var out struct{ ID string }
		require.NoError(t, json.Unmarshal([]byte(again(t, e.a, e.dev, "k", "/saga/v1/experiments",
			`{"name":"x","dataset":"`+set+`","target":{"name":"fast"}}`)), &out))
		return out.ID
	}
	id := send()
	// The request broke off before its answer. The experiment is there, so it runs.
	e.s.breakOff(t)
	require.NoError(t, e.h.RunExperiment(t.Context(), id))
	require.EqualValues(t, 2, e.calls.Load())
	require.Equal(t, id, send())
	e.s.loseCache(t)
	require.Equal(t, id, send())
	waiting, err := e.h.Experiments.ToRun(t.Context())
	require.NoError(t, err)
	require.Empty(t, waiting)
	require.NoError(t, e.h.RunExperiment(t.Context(), id))
	require.EqualValues(t, 2, e.calls.Load())
}

// items gives the ids of the items of a dataset that are there now, once for each row of the store that counts.
func (e *judging) items(t *testing.T, set string) (out []string) {
	t.Helper()
	for _, row := range e.s.rows(t, "SELECT item, dataset FROM {saga}.dataset_item FINAL WHERE dataset = '"+set+"' AND removed_at IS NULL ORDER BY item") {
		out = append(out, row[0])
	}
	return out
}

// lose removes items as if the service had stopped before the store took them.
func (e *judging) lose(t *testing.T, items ...string) {
	t.Helper()
	require.NoError(t, e.s.trace.Exec(context.WithoutCancel(t.Context()), "DELETE FROM {saga}.dataset_item WHERE item IN ('"+strings.Join(items, "','")+"')"))
}

func TestRepeat_Items_EachIsThereOnce(t *testing.T) {
	e := evalsOn(t)
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	at := "/saga/v1/datasets/" + set
	send := func() string {
		return again(t, e.a, e.dev, "k", at+"/items", `{"items":[{"input":"one"},{"input":"two"},{"input":"three"}]}`)
	}
	first := send()
	var made struct {
		IDs     []string
		Version int64
	}
	require.NoError(t, json.Unmarshal([]byte(first), &made))
	require.ElementsMatch(t, made.IDs, e.items(t, set))
	e.s.loseCache(t)
	require.JSONEq(t, first, send())
	require.ElementsMatch(t, made.IDs, e.items(t, set))

	// It stopped when one of three was there. Somebody else then added one, and counted without the two.
	e.lose(t, made.IDs[1:]...)
	other := e.ask(t, e.dev, "POST", at+"/items", `{"items":[{"input":"four"}]}`, 201)
	require.EqualValues(t, made.Version+1, other["version"])
	require.Equal(t, 2.0, e.ask(t, e.dev, "GET", at, "", 200)["items"])
	e.s.breakOff(t)
	require.JSONEq(t, first, send())
	require.ElementsMatch(t, append(made.IDs, other["ids"].([]any)[0].(string)), e.items(t, set))
	now := e.ask(t, e.dev, "GET", at, "", 200)
	require.Equal(t, []any{4.0, other["version"]}, []any{now["items"], now["version"]})

	// What somebody removed meanwhile does not come back.
	e.ask(t, e.dev, "DELETE", at+"/items/"+made.IDs[0], "", 204)
	e.s.breakOff(t)
	require.JSONEq(t, first, send())
	require.Len(t, e.items(t, set), 3)
	require.NotContains(t, e.items(t, set), made.IDs[0])
}

// afterEach is the trace store with something that happens after it has answered.
type afterEach struct {
	chq.Querier
	then func()
}

func (a afterEach) Query(ctx context.Context, q string, args ...any) (driver.Rows, error) {
	rows, err := a.Querier.Query(ctx, q, args...)
	a.then()
	return rows, err
}

// One write counts the items of the next version before they are there, and writes its number after the right one.
func TestDataset_LateCountDoesNotStay(t *testing.T) {
	e := evalsOn(t)
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	spans, err := e.h.Write(t.Context())
	require.NoError(t, err)
	reader, asked, next := *e.reader, 0, store.ItemWrite{}
	reader.Conn = func(context.Context) (chq.Querier, error) {
		return afterEach{e.sent, func() {
			switch asked++; asked {
			case 1:
				next, err = e.h.Datasets.NextVersion(t.Context(), set)
				require.NoError(t, err)
			case 2:
				require.NoError(t, spans.AddItems(t.Context(), e.s.stack.Tenant, set, next.Version,
					[]chq.Item{{ID: next.Item(0), Input: "two", Meta: "{}", AddedAt: next.At}}))
				require.NoError(t, e.h.Datasets.Counted(t.Context(), set, next.Version, 2))
			}
		}}, nil
	}
	e.h.Traces = &reader
	e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[{"input":"one"}]}`, 201)
	require.Greater(t, asked, 2)
	require.Equal(t, 2.0, e.ask(t, e.dev, "GET", "/saga/v1/datasets/"+set, "", 200)["items"])
}

func TestRepeat_ItemsFromTraces_NoMoreThanTheLimit(t *testing.T) {
	e := evalsOn(t)
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	e.chats(t, 6, nil)
	send := func() string {
		return again(t, e.a, e.dev, "k", "/saga/v1/datasets/"+set+"/items/from-traces", `{"filter":{},"limit":4}`)
	}
	first, there := send(), e.items(t, set)
	require.Contains(t, first, `"added":4`)
	require.Len(t, there, 4)
	e.s.loseCache(t)
	require.JSONEq(t, first, send())
	require.Equal(t, there, e.items(t, set))
	for _, lost := range []int{0, 2, 4} { // everything was there, or a part, or nothing
		t.Run(fmt.Sprint(lost), func(t *testing.T) {
			if lost > 0 {
				e.lose(t, there[:lost]...)
			}
			// A call that came later is not in the range of the request.
			late := e.span(fmt.Sprintf("late%d", lost), "a", 0, func(s *domain.Span) {
				s.Input, s.At = `{"messages":[]}`, e.clock.Now().Add(time.Minute)
			})
			e.write(t, late)
			e.clock.Add(2 * time.Minute)
			e.s.breakOff(t)
			require.JSONEq(t, first, send())
			require.Equal(t, there, e.items(t, set))
		})
	}
}
