package evals

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFirstQuestion(t *testing.T) {
	for input, want := range map[string]string{
		"plain":           "plain",
		`{"city":"Oslo"}`: `{"city":"Oslo"}`,
		chat(sys):         chat(sys),
		chat(sys, `{"role":"user","content":"first"}`, answer, `{"role":"user","content":"second"}`):  "first",
		chat(`{"role":"user","content":[{"type":"text","text":"a "},{"type":"image"},{"text":"b"}]}`): "a b",
		chat(`{"role":"user","content":[{"type":"image","url":"x"}]}`):                                `[{"type":"image","url":"x"}]`,
	} {
		require.Equal(t, want, firstQuestion(input), input)
	}
}

func TestGroupOf(t *testing.T) {
	name, other := "case 1", "case 2"
	require.Equal(t, groupOf("dts_x", nil, chat(sys, `{"role":"user","content":"What is  IT?"}`)), groupOf("dts_x", nil, "what is it?"), "one question is one group")
	require.Equal(t, groupOf("dts_x", &name, "a"), groupOf("dts_x", &name, "b"))
	require.NotEqual(t, groupOf("dts_x", &name, "a"), groupOf("dts_x", &other, "a"))
	require.NotEqual(t, groupOf("dts_x", &name, "a"), groupOf("dts_x", nil, name))
}
