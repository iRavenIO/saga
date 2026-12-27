package otlp

import (
	"bytes"
	"fmt"
	"math"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/saga/internal/domain"
	"github.com/stretchr/testify/require"
)

var start = time.Date(2026, 12, 24, 8, 0, 0, 123_456_789, time.UTC)

func spanOf(attributes ...Attribute) *Span {
	return &Span{Trace: bytes.Repeat([]byte{0xca}, 16), ID: bytes.Repeat([]byte{0x0b}, 8), Name: "chat", Start: uint64(start.UnixNano()),
		End: uint64(start.Add(1500 * time.Millisecond).UnixNano()), Attributes: attributes}
}

func recordOf(t *testing.T, s *Span) *domain.Span {
	t.Helper()
	r, err := s.Record()
	require.NoError(t, err)
	return r
}

func TestRecord_IdsAndTime(t *testing.T) {
	s := spanOf()
	s.Parent = []byte{1, 2, 3, 4, 5, 6, 7, 8}
	r := recordOf(t, s)
	require.Equal(t, strings.Repeat("ca", 16), r.Trace)
	require.Equal(t, strings.Repeat("0b", 8), r.Facts.Span)
	require.Equal(t, "0102030405060708", r.Parent)
	require.True(t, start.Equal(r.At))
	require.EqualValues(t, 1500, r.Ms)
	require.Equal(t, "ok", r.Status)
	s.Failed, s.Parent, s.End = true, make([]byte, 8), s.Start
	r = recordOf(t, s)
	require.Equal(t, "error", r.Status)
	require.Empty(t, r.Parent)
	require.Zero(t, r.Ms)

	for name, c := range map[string]struct {
		change func(*Span)
		want   domain.Invalid
	}{
		"no trace":                            {func(s *Span) { s.Trace = nil }, domain.Invalid{Field: "trace", Rule: "id"}},
		"a trace of zeros":                    {func(s *Span) { s.Trace = make([]byte, 16) }, domain.Invalid{Field: "trace", Rule: "id"}},
		"a trace of 15 bytes":                 {func(s *Span) { s.Trace = s.Trace[:15] }, domain.Invalid{Field: "trace", Rule: "id"}},
		"a call's name":                       {func(s *Span) { s.ID = []byte("cal_1234") }, domain.Invalid{}},
		"an own trace's name":                 {func(s *Span) { s.Trace = []byte("own_123456789012") }, domain.Invalid{}},
		"a span of zeros":                     {func(s *Span) { s.ID = make([]byte, 8) }, domain.Invalid{Field: "span", Rule: "id"}},
		"a span of 16 bytes":                  {func(s *Span) { s.ID = s.Trace }, domain.Invalid{Field: "span", Rule: "id"}},
		"a parent of 3 bytes":                 {func(s *Span) { s.Parent = []byte{1, 2, 3} }, domain.Invalid{Field: "parent", Rule: "id"}},
		"an end before":                       {func(s *Span) { s.End = s.Start - 1 }, domain.Invalid{Field: "ms", Rule: "range"}},
		"no end":                              {func(s *Span) { s.End = 0 }, domain.Invalid{Field: "ms", Rule: "range"}},
		"longer than a day":                   {func(s *Span) { s.End = s.Start + uint64(24*time.Hour) + 1e6 }, domain.Invalid{Field: "ms", Rule: "range"}},
		"50 days, which 32 bits show as 5 ms": {func(s *Span) { s.End = s.Start + (1<<32+5)*1e6 }, domain.Invalid{Field: "ms", Rule: "range"}},
		"as long as time":                     {func(s *Span) { s.End = math.MaxUint64 }, domain.Invalid{Field: "ms", Rule: "range"}},
		"no start":                            {func(s *Span) { s.Start, s.End = 0, 0 }, domain.Invalid{Field: "at", Rule: "old"}},
		"after the end of time":               {func(s *Span) { s.Start, s.End = math.MaxUint64, math.MaxUint64 }, domain.Invalid{Field: "at", Rule: "future"}},
	} {
		s := spanOf()
		c.change(s)
		r, err := s.Record()
		if err == nil {
			r.Source = "otlp"
			err = r.Validate("tnt_x", start.Add(time.Minute), 400)
		}
		if c.want == (domain.Invalid{}) {
			// Hexadecimal digits never spell the names that Huginn and Saga keep for themselves.
			require.NoError(t, err, name)
			require.False(t, strings.HasPrefix(r.Facts.Span, "cal_") || domain.IsOwnTrace(r.Trace), name)
			continue
		}
		require.Equal(t, &c.want, err, name)
	}
}

func TestRecord_ModelTokensMessages(t *testing.T) {
	for _, names := range [][]string{
		{"gen_ai.provider.name", "gen_ai.usage.input_tokens", "gen_ai.usage.output_tokens", "gen_ai.usage.cache_write.input_tokens", "gen_ai.input.messages", "gen_ai.output.messages"},
		{"gen_ai.system", "gen_ai.usage.prompt_tokens", "gen_ai.usage.completion_tokens", "gen_ai.usage.cache_creation.input_tokens", "gen_ai.prompt", "gen_ai.completion"},
	} {
		r := recordOf(t, spanOf(Attribute{"gen_ai.operation.name", "invoke_agent"}, Attribute{"gen_ai.request.model", "asked"}, Attribute{"gen_ai.response.model", "served"},
			Attribute{names[0], "openai"}, Attribute{names[1], int64(100)}, Attribute{names[2], int64(50)}, Attribute{names[3], int64(10)},
			Attribute{"gen_ai.usage.cache_read.input_tokens", int64(30)}, Attribute{"gen_ai.usage.reasoning.output_tokens", int64(20)},
			Attribute{names[4], `[{"role":"user"}]`}, Attribute{names[5], []any{[]Attribute{{"role", "assistant"}, {"n", int64(1)}, {"x", math.NaN()}, {"b", nil}}, "<a>"}},
			Attribute{"session.id", "ses"}, Attribute{"gen_ai.conversation.id", "other"}, Attribute{"gen_ai.response.time_to_first_chunk", 0.25}))
		require.Equal(t, "custom", r.Kind)
		require.Equal(t, []string{"asked", "served", "openai", "ses"}, []string{r.ModelName, r.Model, r.Provider, r.Session})
		// The conventions count cached and reasoning tokens in the totals; the columns are apart.
		require.Equal(t, domain.Usage{InputToken: 60, CachedInputToken: 30, CacheWriteToken: 10, OutputToken: 30, ReasoningToken: 20}, r.Usage)
		require.Equal(t, `[{"role":"user"}]`, r.Input)
		require.Equal(t, `[{"b":null,"n":1,"role":"assistant","x":"NaN"},"<a>"]`, r.Output)
		require.EqualValues(t, 250, r.FirstMs)
		require.Equal(t, domain.Pairs{"operation_name": "invoke_agent"}, r.Meta)
	}
	// One model is both. Numbers that cannot be are none.
	r := recordOf(t, spanOf(Attribute{"gen_ai.request.model", "m"}, Attribute{"gen_ai.usage.input_tokens", int64(-5)}, Attribute{"gen_ai.usage.output_tokens", "9"},
		Attribute{"gen_ai.usage.cache_read.input_tokens", int64(7)}, Attribute{"gen_ai.response.time_to_first_chunk", math.Inf(1)}, Attribute{"gen_ai.conversation.id", "c"}))
	require.Equal(t, []string{"m", "m", "c"}, []string{r.ModelName, r.Model, r.Session})
	require.Equal(t, domain.Usage{CachedInputToken: 7}, r.Usage)
	require.Zero(t, r.FirstMs)
}

// A fact that does not fit is left out and counted. The span, and its other facts, stay.
func TestRecord_FactsThatDoNotFit(t *testing.T) {
	long := strings.Repeat("s", 257)
	for _, a := range []Attribute{
		{"session.id", long}, {"session.id", "a\u2028b"}, {"session.id", int64(5)}, {"gen_ai.conversation.id", long},
		{"gen_ai.request.model", long}, {"gen_ai.response.model", "what?"}, {"gen_ai.provider.name", long}, {"gen_ai.provider.name", []any{"a"}},
		{"gen_ai.response.time_to_first_chunk", 90_000.0}, {"gen_ai.response.time_to_first_chunk", -1.0}, {"gen_ai.response.time_to_first_chunk", math.NaN()},
		{"gen_ai.response.time_to_first_chunk", math.Inf(1)}, {"gen_ai.response.time_to_first_chunk", "1"},
		{"gen_ai.usage.input_tokens", int64(1) << 60}, {"gen_ai.usage.output_tokens", int64(1) << 60}, {"gen_ai.usage.cache_read.input_tokens", int64(1) << 60},
		{"gen_ai.usage.cache_write.input_tokens", int64(1) << 60}, {"gen_ai.usage.reasoning.output_tokens", int64(1) << 60},
		{"gen_ai.usage.input_tokens", int64(-1)}, {"gen_ai.usage.output_tokens", "9"},
	} {
		r := recordOf(t, spanOf(a, Attribute{"gen_ai.tool.name", "look"}))
		r.Source = "otlp"
		require.NoError(t, r.Validate("tnt_x", start.Add(time.Minute), 400), "%v", a)
		require.Equal(t, domain.Pairs{"tool_name": "look", "left_out": "1"}, r.Meta, "%v", a)
		require.Equal(t, domain.Usage{}, r.Usage, "%v", a)
		require.Empty(t, r.Session+r.ModelName+r.Model+r.Provider, "%v", a)
		require.Zero(t, r.FirstMs, "%v", a)
	}
	// The next name of the list takes the place of one that does not fit.
	r := recordOf(t, spanOf(Attribute{"session.id", long}, Attribute{"gen_ai.conversation.id", "c"}, Attribute{"gen_ai.request.model", long}, Attribute{"gen_ai.response.model", "m"}))
	require.Equal(t, []string{"c", "m", "m", "2"}, []string{r.Session, r.ModelName, r.Model, r.Meta["left_out"]})
	// What just fits is kept.
	r = recordOf(t, spanOf(Attribute{"session.id", long[1:]}, Attribute{"gen_ai.response.time_to_first_chunk", 86_400.0}, Attribute{"gen_ai.usage.input_tokens", int64(1) << 50}))
	require.Equal(t, long[1:], r.Session)
	require.EqualValues(t, 86_400_000, r.FirstMs)
	require.EqualValues(t, 1<<50, r.Usage.InputToken)
	require.Empty(t, r.Meta)
}

// Nothing that ends a line, and no control character, is a fact.
func TestRecord_FactsHaveOneLine(t *testing.T) {
	not := []rune{0x2028, 0x2029, 0x7f}
	for r := range rune(0x20) {
		not = append(not, r, 0x80+r)
	}
	for _, c := range not {
		r := recordOf(t, spanOf(Attribute{"gen_ai.tool.name", "a" + string(c) + "b"}, Attribute{"gen_ai.request.model", string(c)}))
		require.Equal(t, domain.Pairs{"left_out": "2"}, r.Meta, "%U", c)
		require.Empty(t, r.ModelName, "%U", c)
	}
	require.Equal(t, "\u00e9 \u65e5\u200d", recordOf(t, spanOf(Attribute{"gen_ai.tool.name", "\u00e9 \u65e5\u200d"})).Meta["tool_name"])
}

func TestRecord_Kind(t *testing.T) {
	for operation, want := range map[string]string{"invoke_agent": "agent", "create_agent": "agent", "execute_tool": "tool", "retrieval": "retrieval",
		"chat": "step", "": "step", "call": "step"} {
		require.Equal(t, want, recordOf(t, spanOf(Attribute{"gen_ai.operation.name", operation})).Kind, operation)
	}
}

func TestRecord_Content(t *testing.T) {
	s := spanOf(Attribute{"gen_ai.system_instructions", "be kind"}, Attribute{"gen_ai.input.messages", `[1]`})
	require.JSONEq(t, `{"system_instructions":"be kind","messages":[1]}`, recordOf(t, s).Input)
	for name, side := range map[string]string{"gen_ai.tool.call.arguments": "in", "gen_ai.retrieval.query.text": "in", "gen_ai.memory.query.text": "in",
		"db.query.text": "in", "db.statement": "in", "gen_ai.tool.call.result": "out", "gen_ai.retrieval.documents": "out", "gen_ai.memory.records": "out"} {
		r := recordOf(t, spanOf(Attribute{name, "said"}))
		require.Equal(t, map[string][2]string{"in": {"said", ""}, "out": {"", "said"}}[side], [2]string{r.Input, r.Output}, name)
		require.Empty(t, r.Meta, name)
	}
	// Older libraries send what was said as events, and every library an exception.
	s = spanOf()
	s.Message = "failed"
	s.Events = [][]Attribute{{{"gen_ai.prompt", "asked"}}, {{"exception.type", "E"}, {"exception.message", "why"}, {"exception.stacktrace", "at main"}}}
	r := recordOf(t, s)
	require.Equal(t, "asked", r.Input)
	require.Equal(t, "failed\nwhy\nat main", r.Output)
	require.Empty(t, r.Meta)
	s.Events = append(s.Events, []Attribute{{"gen_ai.completion", "answered"}})
	require.Equal(t, "answered", recordOf(t, s).Output)
}

func TestOTLP_OtherAttributesToMeta(t *testing.T) {
	s := spanOf(Attribute{"gen_ai.operation.name", "chat"}, Attribute{"gen_ai.request.temperature", 0.5}, Attribute{"gen_ai.request.max_tokens", int64(9)},
		Attribute{"gen_ai.response.finish_reasons", []any{"stop", "length"}}, Attribute{"http.response.status_code", int64(200)}, Attribute{"gen_ai.request.stream", true})
	s.from = &group{attributes: []Attribute{{"service.name", "shop"}, {"service.version", "1"}, {"host.name", "secret-host"}, {"tenant.id", "tnt_other"}}}
	r := recordOf(t, s)
	require.Equal(t, domain.Pairs{"operation_name": "chat", "request_temperature": "0.5", "request_max_tokens": "9", "response_finish_reasons": "stop,length",
		"http_response_status_code": "200", "request_stream": "true", "service_name": "shop", "service_version": "1"}, r.Meta)
	require.Empty(t, r.Tags)

	// What is not known to be a fact is not kept, and only its count is: everybody who reads traces sees meta.
	secret := "what was said"
	var not []Attribute
	for _, name := range []string{"http.url", "url.full", "url.query", "user.id", "user.email", "enduser.id", "my.own", "gen_ai.tool.definitions",
		"gen_ai.request.stop_sequences", "gen_ai.prompt.variables", "messaging.message.body", "tag.user", "source", "", strings.Repeat("n", 5000)} {
		not = append(not, Attribute{name, secret})
	}
	// A fact whose value is no name and no number is none either.
	for _, value := range []any{secret + "\n", "/a?q=" + secret, strings.Repeat("x", 257), []any{"a", int64(1)}, []Attribute{{"a", secret}}, nil, "", "a\x00"} {
		not = append(not, Attribute{"http.route", value})
		r := recordOf(t, spanOf(Attribute{"http.route", value}))
		require.Equal(t, domain.Pairs{"left_out": "1"}, r.Meta, "%v", value)
	}
	r = recordOf(t, spanOf(not...))
	require.Equal(t, domain.Pairs{"left_out": "16"}, r.Meta)
	require.Empty(t, r.Input+r.Output)
	require.NotContains(t, fmt.Sprintf("%+v", r), secret)

	// The first 16 by name; the last place says how many there were no room for.
	var all []Attribute
	for name := range spanFacts {
		all = append(all, Attribute{name, "v"})
	}
	r = recordOf(t, spanOf(all...))
	require.Len(t, r.Meta, 16)
	require.Equal(t, fmt.Sprint(len(spanFacts)-15), r.Meta["left_out"])
	require.Contains(t, r.Meta, "agent_id")
}

// Every name of the lists fits a pair of Saga, and no two become one.
func TestFacts_NamesFit(t *testing.T) {
	seen := map[string]string{}
	for _, list := range []map[string]bool{spanFacts, resourceFacts} {
		for name := range list {
			require.Regexp(t, regexp.MustCompile(`^[a-z0-9_]{1,32}$`), metaName(name))
			require.Empty(t, seen[metaName(name)], name)
			seen[metaName(name)] = name
		}
	}
	require.Empty(t, seen["left_out"])
}
