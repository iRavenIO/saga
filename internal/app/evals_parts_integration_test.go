//go:build integration

package app

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
)

// itemsOf gives the items of a dataset, all or those of a query.
func (e *judging) itemsOf(t *testing.T, set, query string) (out []map[string]any) {
	t.Helper()
	for _, v := range e.ask(t, e.dev, "GET", "/saga/v1/datasets/"+set+"/items?limit=200"+query, "", 200)["items"].([]any) {
		out = append(out, v.(map[string]any))
	}
	return out
}

// Ten calls of an agent repeat one chat. They are one group, so the word that stands in all of them is on one side only.
func TestDataset_ASessionIsInOnePart(t *testing.T) {
	e := evalsOn(t)
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	const sessions, calls = 12, 10
	// The id of the dataset is new each time, so the part kept aside is that of the first session.
	part := func(n int) int {
		return domain.PartOf(set, domain.Group(set, domain.GroupSession, "usr_a", fmt.Sprintf("the-session-%d", n)), 3)
	}
	aside := part(0)
	others := fmt.Sprintf("%d,%d", (aside+1)%3, (aside+2)%3)
	e.ask(t, e.dev, "PATCH", "/saga/v1/datasets/"+set, fmt.Sprintf(`{"version":1,"held_out":{"of":3,"take":[%d]}}`, aside), 200)
	e.chats(t, sessions*calls, func(i int, s *domain.Span) {
		n := i / calls
		s.User, s.Session = "usr_a", fmt.Sprintf("the-session-%d", n)
		s.Input = fmt.Sprintf(`{"messages":[{"role":"user","content":"quabble%02d and call %d"}]}`, n, i)
	})
	require.EqualValues(t, sessions*calls, e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items/from-traces", `{"filter":{},"limit":1000}`, 201)["added"])

	status, whole := e.a.do(t, e.dev, "GET", "/saga/v1/datasets/"+set+"/items?limit=200", "")
	require.Equal(t, 200, status)
	require.NotContains(t, whole, "the-session")
	held, rest := e.itemsOf(t, set, fmt.Sprintf("&of=3&take=%d", aside)), e.itemsOf(t, set, "&of=3&take="+others)
	require.Equal(t, sessions*calls, len(held)+len(rest))
	require.NotEmpty(t, held)
	side := func(items []map[string]any, isHeld bool) (groups, words map[string]int) {
		groups, words = map[string]int{}, map[string]int{}
		for _, i := range items {
			group := i["group"].(string)
			groups[group]++
			words[fmt.Sprint(i["input"])[strings.Index(fmt.Sprint(i["input"]), "quabble"):][:9]]++
			require.Equal(t, isHeld, domain.PartOf(set, group, 3) == aside, "the store and the program cut alike")
		}
		return groups, words
	}
	a, inHeld := side(held, true)
	b, inRest := side(rest, false)
	require.Len(t, a, len(inHeld))
	require.Equal(t, sessions, len(a)+len(b))
	for _, n := range a {
		require.Equal(t, calls, n)
	}
	for word := range inHeld {
		require.NotContains(t, inRest, word)
	}
	for n := range sessions {
		group := domain.Group(set, domain.GroupSession, "usr_a", fmt.Sprintf("the-session-%d", n))
		require.Equal(t, calls, a[group]+b[group], "the group of the store is that of the program")
	}

	shown := e.ask(t, e.see, "GET", "/saga/v1/datasets/"+set, "", 200)
	require.Equal(t, m{"of": 3.0, "take": []any{float64(aside)}}, m(shown["held_out"].(map[string]any)))
	sizes := shown["sizes"].(map[string]any)
	for part, want := range map[string][]any{"held_out": {float64(len(held)), float64(len(a))}, "rest": {float64(len(rest)), float64(len(b))}} {
		got := sizes[part].(map[string]any)
		require.Equal(t, want, []any{got["items"], got["groups"]}, part)
		require.NotEmpty(t, got["shows"].(map[string]any)["sentences"], part)
	}
	require.NotContains(t, sizes, "all")
	for _, wrong := range []string{"&of=3", "&take=1", "&of=1&take=0", "&of=3&take=3", "&of=3&take=1,1", "&of=x&take=1"} {
		e.ask(t, e.dev, "GET", "/saga/v1/datasets/"+set+"/items?limit=200"+wrong, "", 400)
	}
}

func TestDataset_GroupsOfTraces(t *testing.T) {
	e := evalsOn(t)
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	e.chats(t, 5, func(i int, s *domain.Span) {
		s.User = []string{"usr_a", "usr_b", "usr_a", "", "usr_a"}[i]
		s.Session = []string{"main", "main", "", "", "main"}[i]
		if i == 4 {
			s.Tags = map[string]string{"saga": "experiment"}
		}
	})
	require.Equal(t, 4.0, e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items/from-traces", `{"filter":{},"limit":100}`, 201)["added"], "an answer of an experiment is no case")
	want := map[string]string{
		"c000": domain.Group(set, domain.GroupSession, "usr_a", "main"), "c001": domain.Group(set, domain.GroupSession, "usr_b", "main"),
		"c002": domain.Group(set, domain.GroupTrace, "usr_a", "c002"), "c003": domain.Group(set, domain.GroupTrace, "", "c003"),
	}
	groups := func() map[string]string {
		out := map[string]string{}
		for _, i := range e.itemsOf(t, set, "") {
			out[i["from_trace"].(string)] = i["group"].(string)
		}
		return out
	}
	require.Equal(t, want, groups())

	// Rows as an older copy wrote them, one of a trace that is not stored any more, and items that somebody sent.
	made := e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[{"input":"What  is it?"},{"input":"what is IT?"},{"input":"x","group":"one"},{"input":"y","group":"one"}]}`, 201)["ids"].([]any)
	byID := map[string]string{}
	for _, i := range e.itemsOf(t, set, "") {
		byID[i["id"].(string)] = i["group"].(string)
	}
	require.Equal(t, byID[made[0].(string)], byID[made[1].(string)])
	require.Equal(t, byID[made[2].(string)], byID[made[3].(string)])
	require.Equal(t, domain.Group(set, domain.GroupGiven, "", "one"), byID[made[2].(string)])
	e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[{"input":"x","group":""}]}`, 400)
	sync := " SETTINGS mutations_sync = 2"
	require.NoError(t, e.s.trace.Exec(t.Context(), "ALTER TABLE {saga}.dataset_item UPDATE item_group = '' WHERE dataset = '"+set+"' AND item NOT IN ('"+made[2].(string)+"','"+made[3].(string)+"')"+sync))
	require.NoError(t, e.s.trace.Exec(t.Context(), "ALTER TABLE {saga}.span DELETE WHERE trace = 'c001' AND tenant = '"+e.s.stack.Tenant+"'"+sync))
	want["c001"] = domain.Group(set, domain.GroupTrace, "", "c001")

	x := `{"name":"x","dataset":"` + set + `","target":{"name":"fast"}}`
	e.ask(t, e.dev, "POST", "/saga/v1/experiments", x, 503)
	require.NoError(t, e.h.FillGroups(t.Context()))
	filled := map[string]string{}
	for _, i := range e.itemsOf(t, set, "") {
		if trace := i["from_trace"].(string); trace != "" {
			filled[trace] = i["group"].(string)
		} else {
			require.Equal(t, byID[i["id"].(string)], i["group"], "the program gives what the route gave")
		}
	}
	require.Equal(t, want, filled)
	id := e.make(t, "/saga/v1/experiments", x)
	e.refuse(400, "invalid_request", nil)
	require.NoError(t, e.h.RunExperiment(t.Context(), id))
	require.Equal(t, 8.0, e.ask(t, e.see, "GET", "/saga/v1/experiments/"+id, "", 200)["failed"])
	calls := e.calls.Load()
	e.ask(t, e.dev, "POST", "/saga/v1/experiments/"+id+"/continue", "", 200)
	e.say(func(int64, string) string { return "fine" })

	// An item that loses its group before the run is not run in a part that it is not in. Nor is it forgotten that a person
	// had the failed rows done again.
	require.NoError(t, e.s.trace.Exec(t.Context(), "ALTER TABLE {saga}.dataset_item UPDATE item_group = '' WHERE item = '"+made[0].(string)+"'"+sync))
	require.Error(t, e.h.RunExperiment(t.Context(), id))
	require.Equal(t, calls, e.calls.Load())
	require.NoError(t, e.h.FillGroups(t.Context()))
	require.NoError(t, e.h.RunExperiment(t.Context(), id))
	require.Equal(t, calls+8, e.calls.Load())
	require.Equal(t, 0.0, e.ask(t, e.see, "GET", "/saga/v1/experiments/"+id, "", 200)["failed"])
}

func TestExperiment_Parts(t *testing.T) {
	e := evalsOn(t)
	list := make([]string, 30)
	for i := range list {
		list[i] = fmt.Sprintf(`{"input":"item %d"}`, i)
	}
	fill := func(name, more string) string {
		set := e.make(t, "/saga/v1/datasets", `{"name":"`+name+`"`+more+`}`)
		e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[`+strings.Join(list, ",")+`]}`, 201)
		return set
	}
	var mu sync.Mutex
	asked := map[string]bool{}
	e.say(func(_ int64, last string) string {
		mu.Lock()
		defer mu.Unlock()
		asked[last] = true
		return "fine"
	})
	const at = "/saga/v1/experiments"
	body := func(set, more string) string {
		return `{"name":"x","dataset":"` + set + `","target":{"name":"fast"}` + more + `}`
	}
	run := func(set, more string) (map[string]any, map[string]bool) {
		id := e.make(t, at, body(set, more))
		mu.Lock()
		clear(asked)
		mu.Unlock()
		require.NoError(t, e.h.RunExperiment(t.Context(), id))
		x, got := e.ask(t, e.see, "GET", at+"/"+id, "", 200), map[string]bool{}
		mu.Lock()
		defer mu.Unlock()
		for k := range asked {
			got[k] = true
		}
		require.Equal(t, []any{"finished", float64(len(got)), float64(len(got))}, []any{x["state"], x["total"], x["done"]})
		return x, got
	}
	inputs := func(set, query string) map[string]bool {
		out := map[string]bool{}
		for _, i := range e.itemsOf(t, set, query) {
			out[i["input"].(string)] = true
		}
		return out
	}

	set := fill("cut", `,"held_out":{"of":3,"take":[2]}`)
	held, rest := inputs(set, "&of=3&take=2"), inputs(set, "&of=3&take=0,1")
	require.NotEmpty(t, held)
	x, got := run(set, `,"parts":{"of":3,"take":[2]}`)
	require.Equal(t, held, got)
	require.Equal(t, []any{true, 0.0}, []any{x["held_out"], x["left_out"]})
	x, got = run(set, "")
	require.Equal(t, rest, got)
	require.Equal(t, []any{false, float64(len(held))}, []any{x["held_out"], x["left_out"]})
	x, got = run(set, `,"parts":{"of":3,"take":[0]}`)
	require.Equal(t, inputs(set, "&of=3&take=0"), got)
	require.Equal(t, false, x["held_out"])
	for _, mixed := range []string{`{"of":10,"take":[0]}`, `{"of":3,"take":[1,2]}`} {
		require.Equal(t, "held_out_mixed", e.code(t, "POST", at, body(set, `,"parts":`+mixed), 409))
	}
	e.ask(t, e.dev, "POST", at, body(set, `,"parts":{"of":1,"take":[0]}`), 400)

	// A copy of release 0.6 knows no parts. It can make no experiment on this dataset.
	_, err := e.s.db.Exec(t.Context(), rq.Stmt{SQL: "INSERT INTO saga_experiment (id, name, dataset, dataset_version, target, state, made_by, tenant_id, created_at, updated_at)" +
		" VALUES ('exp_old', 'x', ?, 1, '{}', 'queued', 'usr_a', ?, 1, 1)", Args: []any{set, e.s.stack.Tenant}})
	require.ErrorContains(t, err, "held-out")

	// The part is named once, and only while nothing of it was seen. Removing the experiment does not make it unseen.
	change := func(set, held string, want int) string {
		v := e.ask(t, e.dev, "GET", "/saga/v1/datasets/"+set, "", 200)["edit_version"]
		return e.code(t, "PATCH", "/saga/v1/datasets/"+set, fmt.Sprintf(`{"version":%v,"held_out":%s}`, v, held), want)
	}
	require.Equal(t, "held_out_fixed", change(set, `{"of":3,"take":[1]}`, 409))
	change(set, `{"of":3,"take":[2]}`, 200)
	change(set, "null", 200)
	require.Contains(t, e.ask(t, e.see, "GET", "/saga/v1/datasets/"+set, "", 200), "held_out")

	open := fill("open", "")
	x, _ = run(open, `,"parts":{"of":3,"take":[0,1]}`)
	require.Equal(t, "held_out_seen", change(open, `{"of":3,"take":[1]}`, 409))
	e.ask(t, e.dev, "DELETE", at+"/"+x["id"].(string), "", 204)
	require.Equal(t, "held_out_seen", change(open, `{"of":3,"take":[1]}`, 409))
	change(open, `{"of":3,"take":[2]}`, 200)

	all := fill("all", "")
	x, _ = run(all, "")
	e.ask(t, e.dev, "DELETE", at+"/"+x["id"].(string), "", 204)
	require.Equal(t, "held_out_seen", change(all, `{"of":3,"take":[2]}`, 409))
}

// A part cannot be named while an experiment that sees it is made: one of the two is refused.
func TestDataset_HeldOutAndExperimentAtOnce(t *testing.T) {
	e := evalsOn(t)
	held := &domain.Parts{Of: 3, Take: []int{2}}
	id := e.make(t, "/saga/v1/datasets", `{"name":"a"}`)
	x := store.Experiment{Name: "x", Dataset: id, Target: store.Target{Name: "fast"}, MadeBy: "usr_a"}
	// The experiment comes while the change has read the dataset and not written yet.
	_, err := e.h.Datasets.Change(t.Context(), id, 1, func(d *store.Dataset) error {
		_, err := e.h.Experiments.Create(t.Context(), x, d.HeldOut)
		require.NoError(t, err)
		d.HeldOut = held
		return nil
	})
	require.Error(t, err)
	d, err := e.h.Datasets.Get(t.Context(), id)
	require.NoError(t, err)
	require.Nil(t, d.HeldOut)
	// The other way round.
	x.Dataset = e.make(t, "/saga/v1/datasets", `{"name":"b"}`)
	_, err = e.h.Datasets.Change(t.Context(), x.Dataset, 1, func(d *store.Dataset) error { d.HeldOut = held; return nil })
	require.NoError(t, err)
	_, err = e.h.Experiments.Create(t.Context(), x, nil)
	require.ErrorIs(t, err, store.ErrNone)
}

// code sends a request as the developer, wants this status, and gives the code of a refusal.
func (e *judging) code(t *testing.T, method, path, body string, want int) string {
	t.Helper()
	refused, _ := e.ask(t, e.dev, method, path, body, want)["error"].(map[string]any)
	code, _ := refused["code"].(string)
	return code
}
