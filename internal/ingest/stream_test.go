package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/content"
	"github.com/stretchr/testify/require"
)

type j = map[string]any

func events(list ...j) string {
	var b strings.Builder
	for _, e := range list {
		line, err := json.Marshal(e)
		if err != nil {
			panic(err)
		}
		if t, ok := e["type"].(string); ok {
			b.WriteString("event: " + t + "\n")
		}
		b.WriteString("data: " + string(line) + "\n\n")
	}
	b.WriteString("data: [DONE]\n\n")
	return b.String()
}

// The doors, each as a list of the events that carry these pieces of one text.
var doors = map[string]func(pieces []string) []j{
	"chat":           chatField("content"),
	"chat reasoning": chatField("reasoning_content"),
	"chat tool": func(p []string) (out []j) {
		for _, v := range p {
			out = append(out, j{"id": "c1", "choices": []j{{"index": 0, "delta": j{"tool_calls": []j{{"index": 1,
				"function": j{"arguments": v}}}}}}})
		}
		return out
	},
	"messages":          messagesDelta("text_delta", "text", "text"),
	"messages thinking": messagesDelta("thinking_delta", "thinking", "thinking"),
	"messages tool":     messagesDelta("input_json_delta", "partial_json", "tool_use"),
	"responses":         responsesDelta("response.output_text.delta"),
	"responses tool":    responsesDelta("response.function_call_arguments.delta"),
	"responses thought": responsesDelta("response.reasoning_summary_text.delta"),
}

func chatField(field string) func([]string) []j {
	return func(p []string) (out []j) {
		for _, v := range p {
			out = append(out, j{"id": "c1", "object": "chat.completion.chunk",
				"choices": []j{{"index": 0, "delta": j{field: v}}}})
		}
		return out
	}
}

func messagesDelta(kind, field, block string) func([]string) []j {
	return func(p []string) (out []j) {
		// The first piece stands in the start of the block, which the console puts before the deltas.
		start := j{"type": block}
		if block != "tool_use" {
			start[field], p = p[0], p[1:]
		}
		out = append(out, j{"type": "content_block_start", "index": 0, "content_block": start})
		for _, v := range p {
			out = append(out, j{"type": "content_block_delta", "index": 0, "delta": j{"type": kind, field: v}})
		}
		return out
	}
}

func responsesDelta(kind string) func([]string) []j {
	return func(p []string) (out []j) {
		for n, v := range p {
			out = append(out, j{"type": kind, "output_index": 0, "content_index": 0, "item_id": "i1",
				"sequence_number": n, "delta": v})
		}
		return out
	}
}

// joined is what a reader of the stored stream puts together, as yggdrasil's conversation/parse.ts does: the
// pieces of each choice and tool call, of each block, and of each output item.
func joined(t *testing.T, stream string) []string {
	t.Helper()
	texts := map[string]string{}
	str := func(v any) string { s, _ := v.(string); return s }
	obj := func(v any) j { o, _ := v.(map[string]any); return o }
	for line := range strings.SplitSeq(stream, "\n") {
		data, ok := strings.CutPrefix(line, "data:")
		var e j
		if !ok || json.Unmarshal([]byte(strings.TrimSpace(data)), &e) != nil {
			continue
		}
		at := func(k ...any) string { b, _ := json.Marshal(k); return string(b) }
		choices, _ := e["choices"].([]any)
		for _, c := range choices {
			delta := obj(obj(c)["delta"])
			for _, f := range []string{"content", "reasoning_content", "refusal"} {
				texts[at(obj(c)["index"], f)] += str(delta[f])
			}
			calls, _ := delta["tool_calls"].([]any)
			for _, call := range calls {
				texts[at(obj(c)["index"], "call", obj(call)["index"])] += str(obj(obj(call)["function"])["arguments"])
			}
		}
		switch kind := str(e["type"]); kind {
		case "content_block_start":
			b := obj(e["content_block"])
			texts[at("block", e["index"])] += str(b["text"]) + str(b["thinking"])
		case "content_block_delta":
			d := obj(e["delta"])
			texts[at("block", e["index"])] += str(d["text"]) + str(d["partial_json"]) + str(d["thinking"])
		default:
			if strings.HasSuffix(kind, ".delta") {
				texts[at(kind, e["output_index"])] += str(e["delta"])
			}
		}
	}
	var out []string
	for _, v := range texts {
		out = append(out, v)
	}
	return out
}

func stored(t *testing.T, masks []content.Mask, output string, more map[string]any) (string, []string, *memory) {
	t.Helper()
	w, store := writer(t, "content")
	m, err := content.Compile(masks)
	require.NoError(t, err)
	w.Masks = func(context.Context) (Masker, string, error) { return m, "1", nil }
	r := map[string]any{"output": output, "stream": true, "cut": []string{}}
	for k, v := range more {
		r[k] = v
	}
	require.NoError(t, w.Write(t.Context(), []*queue.Delivery{delivery(t, "s", r)}))
	require.Len(t, store.rows, 1)
	return store.rows[0].Output, store.rows[0].Cut, store
}

// thirds splits a value into three pieces.
func thirds(v string) []string {
	r := []rune(v)
	return []string{"Say é" + " " + string(r[:len(r)/3]), string(r[len(r)/3 : 2*len(r)/3]), string(r[2*len(r)/3:]) + " ü done"}
}

func TestContent_StreamedOutputIsMasked(t *testing.T) {
	for _, c := range []struct{ detector, config, value string }{
		{"email", "", "reviewer@madeup.example"}, {"phone", "", "+44 20 7946 0958"}, {"card", "", "4111 1111 1111 1111"},
		{"iban", "", "GB82 WEST 1234 5698 7654 32"}, {"ip_address", "", "203.0.113.77"},
		{"words", `{"words":["zanzibar"]}`, "Zanzibar"}, {"regex", `{"patterns":["EMP-[0-9]{6}"]}`, "EMP-004211"},
	} {
		for door, make := range doors {
			out, _, store := stored(t, []content.Mask{{Detector: c.detector, Config: []byte(c.config)}},
				events(make(thirds(c.value))...), nil)
			texts := joined(t, out)
			all := strings.Join(texts, "|")
			require.NotContains(t, all, c.value, "%s %s", c.detector, door)
			require.Contains(t, all, "["+c.detector+"]", "%s %s: the placeholder is in one piece", c.detector, door)
			require.Contains(t, all, "Say é [", "%s %s", c.detector, door)
			require.Contains(t, all, " ü done", "%s %s", c.detector, door)
			// Nothing of the value is left in a piece of its own.
			for _, part := range thirds(c.value) {
				part = strings.TrimSuffix(strings.TrimPrefix(part, "Say é "), " ü done")
				require.NotContains(t, out, `"`+part+`"`, "%s %s", c.detector, door)
			}
			live, err := json.Marshal(store.live)
			require.NoError(t, err)
			require.NotContains(t, string(live), c.value)
		}
	}
}

func TestContent_Stream_ChoicesInterleavedAndTwoMasks(t *testing.T) {
	chunk := func(index int, v string) j {
		return j{"choices": []j{{"index": index, "delta": j{"content": v}}}}
	}
	out, _, _ := stored(t, []content.Mask{{Detector: "email"}, {Detector: "words", Config: []byte(`{"words":["zanzibar"]}`)}},
		events(chunk(0, "ada@mad"), chunk(1, "Zan"), chunk(0, "eup.exa"), chunk(1, "zi"), chunk(0, "mple Zanz"), chunk(1, "bar"),
			chunk(0, "ibar")), nil)
	require.ElementsMatch(t, []string{"[email] [words]", "[words]"}, nonEmpty(joined(t, out)))
}

func nonEmpty(list []string) (out []string) {
	for _, v := range list {
		if v != "" {
			out = append(out, v)
		}
	}
	return out
}

// A stream that was cut holds nothing of what stood at its edge, also when the joined text is what was broken.
func TestContent_Stream_CutEdgeOfTheJoinedText(t *testing.T) {
	// The value is broken off after its first half, and each piece stands in a long event, so that the last 4 KB
	// of the raw text hold only a few characters of the joined one.
	chunk := func(v string) j {
		return j{"pad": strings.Repeat("-", 500), "choices": []j{{"index": 0, "delta": j{"content": v}}}}
	}
	var list []j
	for _, r := range "my card 4111 1111 11" {
		list = append(list, chunk(string(r)))
	}
	for _, more := range []string{strings.TrimSuffix(events(list...), "data: [DONE]\n\n"),
		strings.TrimSuffix(events(list...), "data: [DONE]\n\n") + `data: {"choices":[{"ind`} {
		out, cut, _ := stored(t, []content.Mask{{Detector: "card"}}, more, j{"cut": []string{"output"}})
		require.NotContains(t, strings.Join(joined(t, out), ""), "4111")
		require.Contains(t, cut, "output")
	}
}

func TestContent_UnreadableStream_NoContentWhileAMaskIsOn(t *testing.T) {
	good := events(chatField("content")([]string{"hello"})...)
	for name, output := range map[string]string{
		"no json":       "data: rev\n\ndata: iewer@madeup.example\n\n",
		"broken inside": "data: {\"a\":\n\n" + good,
		"unknown line":  good + "rev iewer\n" + good,
		"compressed":    "\x1f\x8b\x08\x00 rev \x00\x13",
		"ndjson":        "{\"a\":\"rev\"}\n{\"a\":\"iewer\"}\n",
		"too deep":      "data: " + strings.Repeat("[", 100) + strings.Repeat("]", 100) + "\n\n",
	} {
		out, cut, store := stored(t, []content.Mask{{Detector: "email"}}, output, nil)
		require.Empty(t, out, name)
		require.Contains(t, cut, "unreadable:output", name)
		require.Equal(t, "from [email]", store.rows[0].Input, name)
		out, cut, _ = stored(t, nil, output, nil)
		require.NotEmpty(t, out, "%s: with no mask on it is kept", name)
		require.NotContains(t, cut, "unreadable:output", name)
	}
	// Comments, the end mark and a whole JSON answer to a stream are read.
	for _, output := range []string{": ping\n\n" + good, "data:[DONE]\n", `{"error":{"message":"no"}}`} {
		out, _, _ := stored(t, []content.Mask{{Detector: "email"}}, output, nil)
		require.NotEmpty(t, out, output)
	}
}

type away struct{}

func (away) Size(context.Context, string) (int64, bool, error) { return 0, false, errors.New("down") }
func (away) Head(context.Context, string) ([]byte, error)      { return nil, errors.New("away") }

func TestMedia_StoreAway_SpanWrittenWithNote(t *testing.T) {
	w, store := writer(t, "content")
	w.Media = away{}
	require.NoError(t, w.Write(t.Context(), []*queue.Delivery{delivery(t, "with", nil),
		delivery(t, "without", map[string]any{"media": []string{}, "cut": []string{}})}))
	require.Len(t, store.rows, 2)
	require.Empty(t, store.rows[0].Media)
	require.Equal(t, "from [email]", store.rows[0].Input)
	require.Contains(t, []string(store.rows[0].Cut), "media:store")
	require.NotContains(t, []string(store.rows[1].Cut), "media:store")
	require.Empty(t, store.files)
}
