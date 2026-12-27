package evals

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/store"
)

// A call of a judge keeps no content, and names what was judged. A call of an experiment is kept as any other.
func TestCall_JudgeKeepsNoContent_NamesWhatItJudged(t *testing.T) {
	var got http.Header
	h := &Handlers{Huginn: gateway(t, "k", func(w http.ResponseWriter, r *http.Request) {
		got = r.Header
		says(`{"value": true}`)(w, r)
	})}
	yes := store.ScoreConfig{Name: "ok", Type: "boolean"}
	for _, c := range []struct {
		of                subject
		trace, span, item string
	}{
		{subject{Trace: "tr", Span: "sp"}, "tr", "sp", ""},
		{subject{Trace: "tr", Item: "itm_1"}, "tr", "", "itm_1"},
	} {
		_, err := h.try(t.Context(), store.Judge{ModelName: "m"}, yes, c.of, "in", "out", "")
		require.NoError(t, err)
		require.Equal(t, "judge", got.Get("odin-tag-saga"))
		require.Equal(t, "facts", got.Get("odin-trace"))
		require.Equal(t, "no-store", got.Get("odin-cache"))
		require.Equal(t, c.trace, got.Get("odin-tag-judged_trace"))
		require.Equal(t, c.span, got.Get("odin-tag-judged_span"))
		require.Equal(t, c.item, got.Get("odin-tag-judged_item"))
	}
	_, err := h.Huginn.Call(t.Context(), call{Purpose: "experiment", Body: map[string]any{}})
	require.NoError(t, err)
	require.Empty(t, got.Get("odin-trace"))
}

type written []chq.ExperimentRow

func (k *written) AddRow(_ context.Context, _ string, v chq.ExperimentRow) error {
	*k = append(*k, v)
	return nil
}
func (k *written) DropExperiment(context.Context, string, string) error { return nil }

// An item that was removed while its call ran leaves no output, and the row keeps the call.
func TestRow_ItemRemovedMeanwhile_NoOutput(t *testing.T) {
	rows := &written{}
	there := true
	x := &running{h: &Handlers{}, spans: rows, has: func(context.Context, string) (bool, error) { return there, nil }}
	row := chq.ExperimentRow{Item: "itm_1", Trace: "cal_1", Output: "their words"}
	require.True(t, x.write(t.Context(), row))
	there = false
	require.True(t, x.write(t.Context(), row))
	require.Equal(t, "their words", (*rows)[0].Output)
	require.Empty(t, (*rows)[1].Output)
	require.Equal(t, "cal_1", (*rows)[1].Trace)
}
