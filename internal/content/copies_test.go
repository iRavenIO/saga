package content

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The text "jane@corp.example" token by token, with three alternatives each and the numbers of its bytes.
func logprobs() string {
	var tokens []string
	for _, t := range []string{"jane", "@corp", ".example"} {
		var bytes []string
		for _, b := range []byte(t) {
			bytes = append(bytes, strconv.Itoa(int(b)))
		}
		one := `{"token":"` + t + `","logprob":-0.1,"bytes":[` + strings.Join(bytes, ",") + `]}`
		tokens = append(tokens, strings.TrimSuffix(one, "}")+`,"top_logprobs":[`+one+`,{"token":"joe"},`+one+`]}`)
	}
	return "[" + strings.Join(tokens, ",") + "]"
}

// Nothing of the address in any of its forms: a token, or the bytes of one.
func requireGone(t *testing.T, out string) {
	t.Helper()
	for _, v := range []string{"jane", "@corp", ".example", "106,97,110,101", "64,99,111,114,112", "joe"} {
		require.NotContains(t, out, v)
	}
}

func mailMask(t *testing.T) Masks { return compile(t, Mask{Detector: "email"}) }

func apply(t *testing.T, m Masks, text string, unfinished, streamed bool) string {
	t.Helper()
	out, _, readable := m.Apply(text, 1<<20, unfinished, streamed)
	require.True(t, readable)
	return out
}

func bodies() map[string]string {
	l := logprobs()
	return map[string]string{
		"chat": `{"choices":[{"index":0,"message":{"role":"assistant","content":"jane@corp.example"},` +
			`"logprobs":{"content":` + l + `,"refusal":` + l + `}}]}`,
		"responses": `{"output":[{"type":"message","content":[{"type":"output_text","text":"jane@corp.example",` +
			`"logprobs":` + l + `}]}]}`,
		"chat stream": "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"jane@corp.example\"},\"logprobs\":" +
			"{\"content\":" + l + "}}]}\n\ndata: [DONE]\n\n",
		"responses stream": "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\"," +
			"\"output_index\":0,\"delta\":\"jane@corp.example\",\"logprobs\":" + l + "}\n\n" +
			"data: {\"type\":\"response.output_text.done\",\"output_index\":0,\"text\":\"jane@corp.example\",\"logprobs\":" + l + "}\n\n",
	}
}

func TestLogprobs_NulledWhileAMaskIsOn(t *testing.T) {
	for name, body := range bodies() {
		out := apply(t, mailMask(t), body, false, strings.HasSuffix(name, "stream"))
		requireGone(t, out)
		require.Contains(t, out, `"logprobs":null`, name)
		require.Contains(t, out, "[email]", name)
		require.Equal(t, body, apply(t, Masks{}, body, false, false), "%s: with no mask on nothing changes", name)
	}
}

func TestLogprobs_BodyCutInTheMiddle(t *testing.T) {
	body := bodies()["chat"]
	start := strings.Index(body, `"logprobs"`)
	for _, at := range []int{start + len(`"logprobs":`), start + 30, start + 90, start + 200, len(body) - 3} {
		out := apply(t, mailMask(t), body[:at], true, false)
		requireGone(t, out)
	}
	// A body cut by the limit here, and not by the sender.
	long := `{"logprobs":{"content":[` + strings.Repeat(`{"token":"jane"},`, 2000)
	out, cut, _ := mailMask(t).Apply(long, 1<<10, false, false)
	require.True(t, cut)
	require.NotContains(t, out, "jane")
}

func TestTranscription_WordsAndTokens(t *testing.T) {
	body := `{"text":"jane@corp.example","words":[{"word":"jane","start":0},{"word":"@corp","start":1},` +
		`{"word":".example","start":2}],"segments":[{"id":0,"text":"jane@corp.example","tokens":[5011,2,3]}]}`
	out := apply(t, mailMask(t), body, false, false)
	requireGone(t, out)
	require.Contains(t, out, `"words":null`)
	require.Contains(t, out, `"tokens":null`)
	requireGone(t, apply(t, mailMask(t), body[:strings.Index(body, `"@corp"`)+4], true, false))
	// A list of another kind under these names stays.
	other := `{"words":["alpha","beta"],"tokens":["gamma"]}`
	require.Equal(t, other, apply(t, mailMask(t), other, false, false))
}

func TestTranscription_NumberOverTwoSegments(t *testing.T) {
	m := compile(t, Mask{Detector: "card"})
	body := `{"segments":[{"id":0,"text":" my card is 4111 1111"},{"id":1,"text":" 1111 1111 thanks"}]}`
	events := "data: {\"type\":\"transcript.text.segment\",\"text\":\" 4111 1111\"}\n\n" +
		"data: {\"type\":\"transcript.text.segment\",\"text\":\" 1111 1111\"}\n\n"
	for _, text := range []string{body, events} {
		out := apply(t, m, text, false, false)
		require.NotContains(t, out, "4111")
		require.NotContains(t, out, "1111")
		require.Contains(t, out, "[card]")
	}
}

// A field of that name inside a text, or in what a tool was called with, is not the model's token list.
func TestLogprobs_ContentOfThatNameStays(t *testing.T) {
	for _, body := range []string{
		`{"choices":[{"message":{"tool_calls":[{"function":{"name":"f","arguments":"{\"logprobs\":[1,2],\"words\":[{\"word\":\"a\"}]}"}}]}}]}`,
		`{"content":[{"type":"tool_use","name":"f","input":{"logprobs":[1,2],"tokens":[3]},"id":"t"}]}`,
		`{"messages":[{"role":"user","content":"what is \"logprobs\": [1] for?"}]}`,
		`not JSON, "logprobs": [1,2]`,
	} {
		require.Equal(t, body, apply(t, mailMask(t), body, false, false))
	}
}
