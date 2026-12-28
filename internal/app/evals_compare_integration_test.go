//go:build integration

package app

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
)

// versions makes Huginn answer as the model that is called: "<model> says <item>", and a judge with what verdict makes of
// that answer. An empty answer is none.
func (e *judging) versions(answer func(model, item string) string, verdict func(model, item string) bool) {
	h := http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		b, _ := io.ReadAll(q.Body)
		var in struct {
			Model    string
			Messages []domain.Message
		}
		_ = json.Unmarshal(b, &in)
		last := in.Messages[len(in.Messages)-1].Content
		text := answer(in.Model, last)
		if q.Header.Get("odin-tag-saga") == "judge" {
			text = ""
			for _, model := range []string{"old", "new"} {
				if _, item, there := strings.Cut(last, model+" says "); there {
					item, _, _ = strings.Cut(item, ".")
					text = fmt.Sprintf(`{"value": %v}`, verdict(model, item))
				}
			}
		}
		w.Header().Set("odin-call-id", ids.New("cal"))
		_ = json.NewEncoder(w).Encode(m{"choices": []any{m{"message": m{"content": text}}}})
	})
	e.answer.Store(&h)
}

func TestExperiment_CompareInWords(t *testing.T) {
	e := evalsOn(t)
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	list := make([]string, 20)
	for i := range list {
		list[i] = fmt.Sprintf(`{"input":"item%02d"}`, i)
	}
	e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[`+strings.Join(list, ",")+`]}`, 201)
	config := e.make(t, "/saga/v1/score-configs", `{"name":"right","type":"boolean"}`)
	mood := e.make(t, "/saga/v1/score-configs", `{"name":"mood","type":"category","categories":["glad","sad"]}`)
	judge := e.judge(t, config, "")
	// The old version is wrong on the first eight cases, the new one never. The new one is silent on none.
	e.versions(func(model, item string) string { return model + " says " + item + "." },
		func(model, item string) bool { return model == "new" || item >= "item08" })
	const at = "/saga/v1/experiments"
	run := func(model, more string) string {
		id := e.make(t, at, `{"name":"`+model+`","dataset":"`+set+`","target":{"name":"`+model+`"},"judges":["`+judge+`"]`+more+`}`)
		require.NoError(t, e.h.RunExperiment(t.Context(), id))
		return id
	}
	before, after := run("old", ""), run("new", "")
	compare := func(query string, want int) map[string]any {
		t.Helper()
		return e.ask(t, e.dev, "GET", at+"/compare?"+query, "", want)
	}
	sides := "before=" + before + "&after=" + after
	score := "&score=" + config

	plain := compare(sides, 200)
	require.NotContains(t, plain, "result")
	require.Equal(t, compare("ids="+before+","+after, 200), plain, "without a score the answer is as before")

	good := compare(sides+score+"&better=higher", 200)
	got := m(good["result"].(map[string]any))
	require.Equal(t, []any{"better", "judge_unchecked", 20.0, 8.0, 0.0, 12.0, 0.0, 128.0, 20.0},
		[]any{got["result"], got["source"], got["cases"], got["higher"], got["lower"], got["same"], got["left_out"], got["one_in"], got["bar"]})
	require.Equal(t, []any{"Looks better by an unchecked judge. The second version scored higher on 8 cases, lower on 0 and the same on 12. If both were equally good, a result this far to one side or the other would come up about 1 time in 128.",
		"This is not a proof. Whoever compares often enough will see 'looks better' by chance."}, got["sentences"])
	require.Equal(t, plain["experiments"], good["experiments"], "the averages stay")
	require.Equal(t, []any{16.0, []any{before}}, []any{good["before"].(map[string]any)["answer_chars"], good["before"].(map[string]any)["experiments"]})
	require.Equal(t, "worse", compare(sides+score+"&better=lower", 200)["result"].(map[string]any)["result"])
	require.Equal(t, good, compare(sides+score+"&better=higher", 200), "the same each time")

	field := func(query string) any {
		refused := compare(query, 400)["error"].(map[string]any)
		details, _ := refused["details"].(map[string]any)
		return fmt.Sprint(refused["code"], " ", details["field"])
	}
	require.Equal(t, "invalid_request better", field(sides+score))
	require.Equal(t, "invalid_request score", field(sides+"&better=higher&score=scc_x"))
	require.Equal(t, "score_not_comparable <nil>", field(sides+"&better=higher&score="+mood))
	require.Equal(t, "invalid_request by", field(sides+score+"&better=higher&by=jdg_x"))
	compare(sides+score+"&better=higher&by="+judge, 200)

	// What a member writes on the traces of the experiments by hand changes the averages and not the result.
	rows, err := e.reader.Outcomes(t.Context(), []string{after})
	require.NoError(t, err)
	var byHand []chq.NewScore
	for _, o := range rows[after] {
		byHand = append(byHand, chq.NewScore{ID: ids.New("scr"), Trace: o.Trace, Config: config, Name: "right", Number: 0, Source: "user", Author: "usr_1",
			At: time.Now().Add(time.Hour), CommentUntil: time.Now().Add(time.Hour), CommentMost: time.Now().Add(time.Hour)})
	}
	require.Len(t, byHand, 20)
	spans := chq.Spans{Conn: e.s.trace.Conn, In: here}
	require.NoError(t, spans.Scores(t.Context(), e.s.stack.Tenant, byHand))
	again := compare(sides+score+"&better=higher", 200)
	require.Equal(t, good["result"], again["result"])
	require.NotEqual(t, good["experiments"], again["experiments"])

	// Two tries of each side, and what cannot be compared.
	second, third := run("old", ""), run("new", "")
	two := compare("before="+before+","+second+"&after="+after+","+third+score+"&better=higher", 200)["result"].(map[string]any)
	require.Equal(t, []any{"better", 20.0, 8.0}, []any{two["result"], two["cases"], two["higher"]})
	require.Equal(t, "not_comparable tries", field("before="+before+","+second+"&after="+after+score+"&better=higher"))
	require.Equal(t, "not_comparable target", field("before="+before+","+after+"&after="+second+","+third+score+"&better=higher"))
	waits := e.make(t, at, `{"name":"new","dataset":"`+set+`","target":{"name":"new"},"judges":["`+judge+`"]}`)
	require.Equal(t, "not_comparable state", field("before="+before+"&after="+waits+score+"&better=higher"))
	part := run("new", `,"parts":{"of":2,"take":[0,1]}`)
	require.Equal(t, "not_comparable parts", field("before="+before+"&after="+part+score+"&better=higher"))
	e.ask(t, e.a.token(t, evalsOnly), "GET", at+"/compare?"+sides+score+"&better=higher", "", 403)

	// A judge that is gone still counts by the scores it gave.
	e.ask(t, e.dev, "DELETE", "/saga/v1/judges/"+judge, "", 204)
	require.Equal(t, good["result"], compare(sides+score+"&better=higher", 200)["result"])

	shown := e.ask(t, e.see, "GET", "/saga/v1/datasets/"+set, "", 200)["sizes"].(map[string]any)["all"].(map[string]any)
	require.Equal(t, []any{20.0, 20.0}, []any{shown["items"], shown["groups"]})
	require.Len(t, shown["shows"].(map[string]any)["sentences"], 2)
}

// A model that gives no answer has answered with nothing. It is not asked again until something comes.
func TestExperiment_NoAnswerIsFinished(t *testing.T) {
	e := evalsOn(t)
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[{"input":"a"},{"input":"b"},{"input":"c"}]}`, 201)
	e.versions(func(_, item string) string {
		if item == "a" {
			return ""
		}
		return "fine"
	}, nil)
	id := e.make(t, "/saga/v1/experiments", `{"name":"x","dataset":"`+set+`","target":{"name":"fast"}}`)
	require.NoError(t, e.h.RunExperiment(t.Context(), id))
	at := "/saga/v1/experiments/" + id
	x := e.ask(t, e.see, "GET", at, "", 200)
	require.Equal(t, []any{"finished", 3.0, 1.0}, []any{x["state"], x["done"], x["failed"]})
	e.ask(t, e.dev, "POST", at+"/continue", "", 200)
	require.NoError(t, e.h.RunExperiment(t.Context(), id))
	require.EqualValues(t, 3, e.calls.Load())
	x = e.ask(t, e.see, "GET", at, "", 200)
	require.Equal(t, []any{"finished", 3.0, 1.0}, []any{x["state"], x["done"], x["failed"]})
}
