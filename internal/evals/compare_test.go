package evals

import (
	"fmt"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/evals/chance"
	"github.com/iRavenIO/saga/internal/store"
)

// played makes the outcome of experiments on items, each in a group of its own unless group says otherwise. A value of
// nil is a row without a score, and a text is an error.
type played struct {
	counting
}

func newPlayed(c store.ScoreConfig, lower bool) *played {
	return &played{counting{groups: map[string]string{}, rows: map[string]map[string]chq.Outcome{}, scores: map[string]float64{}, config: c, lower: lower}}
}

func (p *played) row(experiment, item string, value any) {
	if p.rows[experiment] == nil {
		p.rows[experiment] = map[string]chq.Outcome{}
	}
	if _, there := p.groups[item]; !there {
		p.groups[item] = "group of " + item
	}
	o := chq.Outcome{Trace: experiment + item}
	switch v := value.(type) {
	case float64:
		p.scores[o.Trace] = v
	case string:
		o.Error = v
	}
	p.rows[experiment][item] = o
}

func (p *played) ask(t *testing.T, before, after []string) chance.Asked {
	t.Helper()
	a, err := p.cases(before, after)
	require.NoError(t, err)
	a.OneIn, a.Source, a.LowerIsBetter = 20, chance.FromCheck, p.lower
	return a
}

var yesNo = store.ScoreConfig{Type: domain.ScoreBoolean}

func TestCases_ItemsOfOneGroupAreOneCase(t *testing.T) {
	p := newPlayed(yesNo, false)
	for i := range 10 {
		item := fmt.Sprint("i", i)
		p.groups[item] = "one"
		p.row("a", item, 0.0)
		p.row("b", item, float64(i%2))
	}
	require.Equal(t, []chance.Case{{Sum: 5, Over: 10}}, p.ask(t, []string{"a"}, []string{"b"}).Cases)
}

func TestCases_TriesAreAveraged(t *testing.T) {
	p := newPlayed(yesNo, false)
	p.row("a1", "i", 0.0)
	p.row("a2", "i", 1.0)
	p.row("b1", "i", 1.0)
	p.row("b2", "i", 1.0)
	a := p.ask(t, []string{"a1", "a2"}, []string{"b1", "b2"})
	require.Len(t, a.Cases, 1)
	require.Equal(t, 0.5, a.Cases[0].Diff())
}

// A version that says nothing where it is hard does not win by the cases that are left.
func TestCases_NoAnswerIsTheWorst(t *testing.T) {
	p := newPlayed(yesNo, false)
	for i := range 30 {
		item := fmt.Sprint("i", i)
		p.row("a", item, float64(min(1, i/6))) // good on 24, among them the 8 last
		if i >= 22 {
			p.row("b", item, noAnswer)
		} else {
			p.row("b", item, 1.0)
		}
	}
	got := chance.Judge(p.ask(t, []string{"a"}, []string{"b"}))
	require.Equal(t, []any{30, 6, 8, 0}, []any{got.Cases, got.Higher, got.Lower, got.LeftOut})
	require.NotEqual(t, chance.Better, got.Result)

	// Neither answered: the case says nothing about one of them.
	p = newPlayed(yesNo, false)
	p.row("a", "i", noAnswer)
	p.row("b", "i", noAnswer)
	require.Zero(t, p.ask(t, []string{"a"}, []string{"b"}).Cases[0].Diff())
}

func TestCases_WorstValue(t *testing.T) {
	least, most := -2.0, 9.0
	for name, c := range map[string]struct {
		config store.ScoreConfig
		lower  bool
		worst  float64
		seen   bool
	}{
		"yes is good":             {yesNo, false, 0, false},
		"yes is bad":              {yesNo, true, 1, false},
		"the lower bound":         {store.ScoreConfig{Type: domain.ScoreNumber, Min: &least, Max: &most}, false, -2, false},
		"the upper bound":         {store.ScoreConfig{Type: domain.ScoreNumber, Min: &least, Max: &most}, true, 9, false},
		"no bound":                {store.ScoreConfig{Type: domain.ScoreNumber, Max: &most}, false, 3, true},
		"no bound, lower is good": {store.ScoreConfig{Type: domain.ScoreNumber, Min: &least}, true, 7, true},
	} {
		p := newPlayed(c.config, c.lower)
		p.row("a", "i", 3.0)
		p.row("b", "i", 7.0)
		p.row("a", "j", 5.0)
		p.row("b", "j", noAnswer)
		value, seen := p.worst()
		require.Equal(t, []any{c.worst, c.seen}, []any{value, seen}, name)
		require.Equal(t, c.seen, p.ask(t, []string{"a"}, []string{"b"}).WorstSeen, name)
	}
}

func TestCases_WhatIsLeftOut(t *testing.T) {
	p := newPlayed(yesNo, false)
	for i := range 20 {
		item := fmt.Sprint("i", i)
		p.row("a", item, 0.0)
		switch i {
		case 0:
			p.row("b", item, callFailed)
		case 1:
			p.row("b", item, nil)
		case 2: // the rule of its target left it out
		default:
			p.row("b", item, 1.0)
		}
	}
	a := p.ask(t, []string{"a"}, []string{"b"})
	require.Equal(t, []int{17, 1, 1, 1}, []int{len(a.Cases), a.Failed, a.Unjudged, a.OneSided})
	require.Equal(t, chance.TooFew, chance.Judge(a).Result, "2 of 19 are more than 1 in 10")

	p.groups["i5"] = ""
	_, err := p.cases([]string{"a"}, []string{"b"})
	require.Error(t, err)
	delete(p.groups, "i5")
	require.Len(t, p.ask(t, []string{"a"}, []string{"b"}).Cases, 16, "an item of a deleted user is no case")
}

// A side whose calls fail where it is worse does not win by the items that are left of each case.
func TestCases_FailuresInsideACase(t *testing.T) {
	for name, lost := range map[string]any{"failed": callFailed, "unjudged": nil} {
		p := newPlayed(yesNo, false)
		for g := range 10 {
			for i := range 10 {
				item := fmt.Sprint(g, "-", i)
				p.groups[item] = fmt.Sprint(g)
				if i == 0 {
					p.row("a", item, 0.0)
					p.row("b", item, 1.0)
				} else {
					p.row("a", item, 1.0)
					p.row("b", item, lost)
				}
			}
		}
		got := chance.Judge(p.ask(t, []string{"a"}, []string{"b"}))
		require.Equal(t, []any{chance.TooFew, 0, 10}, []any{got.Result, got.Cases, got.LeftOut}, name)
	}
}

func TestCases_SkippedItemsAreNamed(t *testing.T) {
	p := newPlayed(yesNo, false)
	for i := range 3 {
		item := fmt.Sprint("i", i)
		p.groups[item] = "one"
		p.row("a", item, 1.0)
		if i > 0 {
			p.row("b", item, 1.0)
		}
	}
	a := p.ask(t, []string{"a"}, []string{"b"})
	require.Equal(t, 1, a.OneSided)
	require.Equal(t, []chance.Case{{Sum: 0, Over: 2}}, a.Cases)
}

// What rounding leaves of nothing is no difference, and the order of the items changes nothing.
func TestCases_RoundingIsNoDifference(t *testing.T) {
	number := store.ScoreConfig{Type: domain.ScoreNumber}
	for range 50 { // the order of a map is another each time
		p := newPlayed(number, false)
		for i, d := range []float64{0.1, 0.3, -0.4} {
			item := fmt.Sprint("i", i)
			p.groups[item] = "one"
			p.row("a", item, 0.0)
			p.row("b", item, d)
		}
		require.Zero(t, p.ask(t, []string{"a"}, []string{"b"}).Cases[0].Sum)
	}
	p := newPlayed(number, false)
	for i := range 5 {
		p.row("a1", fmt.Sprint("i", i), 0.0)
		p.row("a2", fmt.Sprint("i", i), 0.0)
		p.row("b1", fmt.Sprint("i", i), 0.5)
		p.row("b2", fmt.Sprint("i", i), 0.5)
	}
	for id, v := range map[string]float64{"a1": 0.1, "a2": 0.2, "b1": 0.3, "b2": 0} {
		p.row(id, "j", v)
	}
	got := chance.Judge(p.ask(t, []string{"a1", "a2"}, []string{"b1", "b2"}))
	require.Equal(t, []any{chance.TooFew, 5, 0, 1}, []any{got.Result, got.Higher, got.Lower, got.Same})
}

func TestCompared(t *testing.T) {
	const a, b, c, d = "exp_00000000000000000000000001", "exp_00000000000000000000000002", "exp_00000000000000000000000003", "exp_00000000000000000000000004"
	for query, want := range map[string]int{
		"ids=" + a + "," + b: 0, "before=" + a + "&after=" + b: 1, "before=" + a + "," + b + "&after=" + c + "," + d: 2,
		"": -1, "ids=" + a: -1, "ids=" + a + "," + a: -1, "before=" + a: -1, "after=" + a: -1, "before=" + a + "&after=" + a: -1,
		"before=" + a + "&after=" + b + "&ids=" + a + "," + b: -1, "ids=" + a + "," + b + "&score=x": -1, "before=x&after=" + b: -1,
		"before=" + a + ",&after=" + b: -1,
	} {
		list, before, err := compared(httptest.NewRequest("GET", "/?"+query, nil))
		if want < 0 {
			require.Error(t, err, query)
			continue
		}
		require.NoError(t, err, query)
		require.Equal(t, want, before, query)
		require.GreaterOrEqual(t, len(list), 2)
	}
}

func TestAlike(t *testing.T) {
	base := func(id, text string) store.Experiment {
		return store.Experiment{ID: id, Dataset: "dts_a", DatasetVersion: 2, Judges: []string{"jdg_a", "jdg_b"}, State: store.Finished,
			Target: store.Target{Name: "fast", System: text, SystemSHA256: text}}
	}
	require.NoError(t, alike([]store.Experiment{base("1", "x"), base("2", "x")}, []store.Experiment{base("3", "y"), base("4", "y")}))
	require.Error(t, alike([]store.Experiment{base("1", "x"), base("2", "x")}, []store.Experiment{base("3", "y")}))
	hot := 0.5
	for field, change := range map[string]func(*store.Experiment){
		"dataset":         func(e *store.Experiment) { e.Dataset = "dts_b" },
		"dataset_version": func(e *store.Experiment) { e.DatasetVersion = 3 },
		"parts":           func(e *store.Experiment) { e.Parts = &domain.Parts{Of: 3, Take: []int{1}} },
		"settings":        func(e *store.Experiment) { e.Settings.Temperature = &hot },
		"judges":          func(e *store.Experiment) { e.Judges = []string{"jdg_a"} },
		"state":           func(e *store.Experiment) { e.State = store.Stopped },
		"target":          func(e *store.Experiment) { e.Target.System = "z" },
	} {
		after := []store.Experiment{base("3", "y"), base("4", "y")}
		change(&after[1])
		require.Equal(t, notComparable(field), alike([]store.Experiment{base("1", "x"), base("2", "x")}, after), field)
	}
	order := base("3", "y")
	order.Judges = []string{"jdg_b", "jdg_a"}
	require.NoError(t, alike([]store.Experiment{base("1", "x")}, []store.Experiment{order}))
}

func TestShowsWith(t *testing.T) {
	require.Empty(t, showsWith(5).Rows)
	require.Equal(t, []string{"A comparison needs at least 6 cases that differ. This part cannot show any improvement."}, showsWith(5).Sentences)
	ten := showsWith(10)
	require.Len(t, ten.Rows, 2)
	require.EqualValues(t, 10, ten.Rows[1].Cases)
	require.Equal(t, "With 10 cases, and 2 tries a case, even a large improvement (from 7 to 9 good answers in 10) is shown about 1 time in 9.", ten.Sentences[1])
	require.Contains(t, showsWith(45).Sentences[0], "With 30 cases, the next smaller number that was worked out for these 45, and one try a case,")
	require.EqualValues(t, 100, showsWith(5000).Rows[0].Cases)
	for share, want := range map[float64]string{0: "almost never", 0.004: "almost never", 0.107: "about 1 time in 9", 0.495: "about 5 times in 10", 0.94: "about 9 times in 10", 0.99: "nearly always"} {
		require.Equal(t, want, often(share))
	}
}
