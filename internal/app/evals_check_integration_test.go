//go:build integration

package app

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A check scores the answers by plain code, and a comparison can rest on it without any judge.
func TestExperiment_Checks(t *testing.T) {
	e := evalsOn(t)
	config := e.make(t, "/saga/v1/score-configs", `{"name":"holds","type":"boolean"}`)
	number := e.config(t, "quality")
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	var list []string
	for i := range 12 {
		list = append(list, fmt.Sprintf(`{"input":"item %02d","expected":"The Word"}`, i))
	}
	list = append(list, `{"input":"item 99"}`)
	e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[`+strings.Join(list, ",")+`]}`, 201)
	at := "/saga/v1/experiments"
	body := func(name, checks string) string {
		return `{"name":"x","dataset":"` + set + `","target":{"name":"` + name + `"},"checks":` + checks + `}`
	}
	check := `{"config":"` + config + `","kind":"holds_expected"}`
	for _, wrong := range []string{`[{"config":"` + number + `","kind":"holds_expected"}]`, `[{"config":"` + config + `","kind":"other"}]`,
		`[{"config":"scc_none","kind":"holds_expected"}]`, `[` + check + `,` + check + `]`, `[{"config":"` + config + `"}]`} {
		e.ask(t, e.dev, "POST", at, body("fast", wrong), 400)
	}
	require.Zero(t, e.calls.Load())
	run := func(name, answer string) string {
		made := e.ask(t, e.dev, "POST", at, body(name, `[`+check+`]`), 201)
		require.Len(t, made["checks"], 1)
		e.say(func(int64, string) string { return answer })
		before := e.calls.Load()
		require.NoError(t, e.h.RunExperiment(t.Context(), made["id"].(string)))
		require.Equal(t, int64(13), e.calls.Load()-before, "one call for each item and no other")
		return made["id"].(string)
	}
	first, second := run("fast", "no such thing"), run("slow", "it is  the\nWORD")
	scores := e.scores(t)
	require.Len(t, scores, 24, "an item without an expected text has no score")
	values := map[string]int{}
	for _, s := range scores {
		values[s[1]]++
	}
	require.Equal(t, map[string]int{"check:holds_expected::0": 12, "check:holds_expected::1": 12}, values)
	sides := at + "/compare?before=" + first + "&after=" + second + "&better=higher&score=" + config
	for _, by := range []string{"", "&by=holds_expected"} {
		result := e.ask(t, e.see, "GET", sides+by, "", 200)["result"].(map[string]any)
		require.Equal(t, "better", result["result"])
		require.Equal(t, "check", result["source"])
		require.Equal(t, 12.0, result["higher"])
		require.Equal(t, 1.0, result["left_out"])
	}
	e.ask(t, e.see, "GET", sides+"&by=other", "", 400)
	other := e.ask(t, e.dev, "POST", at, `{"name":"x","dataset":"`+set+`","target":{"name":"slow"}}`, 201)["id"].(string)
	require.Empty(t, e.ask(t, e.see, "GET", at+"/"+other, "", 200)["checks"])
	require.NoError(t, e.h.RunExperiment(t.Context(), other))
	e.ask(t, e.see, "GET", at+"/compare?before="+first+"&after="+other+"&better=higher&score="+config, "", 400)
}
