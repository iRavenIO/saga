package otlp

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/iRavenIO/saga/internal/domain"
)

// The names are those of the OpenTelemetry semantic conventions as published on 2026-12-24:
//
//   - generative AI, v0.1.0: https://github.com/open-telemetry/semantic-conventions-genai/tree/v0.1.0/docs/gen-ai
//   - all others, v1.46.0: https://github.com/open-telemetry/semantic-conventions/tree/v1.46.0/docs
//
// Names of earlier releases stand after the present ones, since libraries in use still send them. Of the names of a
// list, the first that is there counts.
var (
	modelName  = []string{"gen_ai.request.model", "gen_ai.response.model"}
	model      = []string{"gen_ai.response.model", "gen_ai.request.model"}
	provider   = []string{"gen_ai.provider.name", "gen_ai.system"}
	session    = []string{"session.id", "gen_ai.conversation.id"}
	input      = []string{"gen_ai.usage.input_tokens", "gen_ai.usage.prompt_tokens"}
	cached     = []string{"gen_ai.usage.cache_read.input_tokens"}
	cacheWrite = []string{"gen_ai.usage.cache_write.input_tokens", "gen_ai.usage.cache_creation.input_tokens"}
	output     = []string{"gen_ai.usage.output_tokens", "gen_ai.usage.completion_tokens"}
	reasoning  = []string{"gen_ai.usage.reasoning.output_tokens"}
	firstChunk = []string{"gen_ai.response.time_to_first_chunk"}

	// What was said. It is kept in input and output only, at the level content only, and passes the masks there.
	instructions = []string{"gen_ai.system_instructions"}
	asked        = []string{"gen_ai.input.messages", "gen_ai.prompt", "gen_ai.tool.call.arguments", "gen_ai.retrieval.query.text",
		"gen_ai.memory.query.text", "db.query.text", "db.statement"}
	answered   = []string{"gen_ai.output.messages", "gen_ai.completion", "gen_ai.tool.call.result", "gen_ai.retrieval.documents", "gen_ai.memory.records"}
	thrown     = []string{"exception.message"}
	stackTrace = []string{"exception.stacktrace"}
)

// The attributes that are facts: names, numbers and settings that a library sets. They go to meta, which everybody who
// reads traces can see at every level. An attribute that is on no list is not kept, since it can hold anything.
var (
	spanFacts = set("gen_ai.operation.name", "gen_ai.output.type", "gen_ai.agent.id", "gen_ai.agent.name", "gen_ai.agent.version", "gen_ai.workflow.name",
		"gen_ai.tool.name", "gen_ai.tool.type", "gen_ai.tool.call.id", "gen_ai.data_source.id", "gen_ai.prompt.name", "gen_ai.prompt.version",
		"gen_ai.request.choice.count", "gen_ai.request.max_tokens", "gen_ai.request.temperature", "gen_ai.request.top_p", "gen_ai.request.top_k",
		"gen_ai.request.frequency_penalty", "gen_ai.request.presence_penalty", "gen_ai.request.seed", "gen_ai.request.stream", "gen_ai.request.reasoning.level",
		"gen_ai.response.id", "gen_ai.response.status", "gen_ai.response.finish_reasons", "gen_ai.embeddings.dimension.count",
		"error.type", "http.request.method", "http.response.status_code", "http.route", "rpc.system", "rpc.service", "rpc.method",
		"db.system.name", "db.system", "db.operation.name", "db.collection.name", "messaging.system", "messaging.operation.name", "mcp.method.name")
	resourceFacts = set("service.name", "service.version", "service.namespace", "deployment.environment.name", "deployment.environment")

	// placed has every name that has a place outside meta.
	placed = set(slices.Concat(modelName, model, provider, session, input, cached, cacheWrite, output, reasoning, firstChunk,
		instructions, asked, answered, thrown, stackTrace)...)
)

const (
	mostMeta = 16
	mostText = 256
	// leftOut is how many attributes of a span have no place in Saga.
	leftOut = "left_out"
)

func set(names ...string) map[string]bool {
	out := map[string]bool{}
	for _, n := range names {
		out[n] = true
	}
	return out
}

// metaName is the name of a fact in meta, which holds 32 of a-z0-9_.
func metaName(name string) string {
	return strings.ReplaceAll(strings.TrimPrefix(name, "gen_ai."), ".", "_")
}

// Record gives the span as Saga keeps it, without whose it is. An error is a *domain.Invalid. The other rules of a
// span are those of domain.Span.Validate.
func (s *Span) Record() (*domain.Span, error) {
	r := &domain.Span{}
	for _, id := range []struct {
		field string
		bytes []byte
		size  int
		to    *string
	}{{"trace", s.Trace, 16, &r.Trace}, {"span", s.ID, 8, &r.Facts.Span}, {"parent", s.Parent, 8, &r.Parent}} {
		zero := len(bytes.Trim(id.bytes, "\x00")) == 0
		if id.field == "parent" && zero {
			continue // the first span of a trace
		}
		if zero || len(id.bytes) != id.size {
			return nil, &domain.Invalid{Field: id.field, Rule: "id"}
		}
		// Hexadecimal digits: no id of Huginn (cal_) and no trace that Saga makes (own_) is spelled with them.
		*id.to = hex.EncodeToString(id.bytes)
	}
	// Both numbers go to the end of theirs, so they are divided before they are signed.
	const ms = uint64(time.Millisecond)
	if s.End < s.Start || (s.End-s.Start)/ms > math.MaxUint32 {
		return nil, &domain.Invalid{Field: "ms", Rule: "range"}
	}
	r.Ms = uint32((s.End - s.Start) / ms)
	r.At = time.Unix(int64(s.Start/uint64(time.Second)), int64(s.Start%uint64(time.Second))).UTC()
	if r.Name = s.Name; r.Name == "" {
		r.Name = "unknown" // as the protocol says of an empty name
	}
	if r.Status = "ok"; s.Failed {
		r.Status = "error"
	}

	own := map[string]any{}
	for _, a := range s.Attributes {
		own[a.Name] = a.Value
	}
	f := columns{own, map[string]bool{}}
	r.ModelName, r.Model, r.Provider, r.Session = f.text(modelName), f.text(model), f.text(provider), f.text(session)
	// The conventions count cached tokens as input and reasoning as output. The columns of Saga hold them apart, as
	// Huginn's do. They are what the program reports, so they stay on this span: the totals of a trace leave them out.
	u := &r.Usage
	u.CachedInputToken, u.CacheWriteToken, u.ReasoningToken = f.count(cached), f.count(cacheWrite), f.count(reasoning)
	u.InputToken = less(less(f.count(input), u.CachedInputToken), u.CacheWriteToken)
	u.OutputToken = less(f.count(output), u.ReasoningToken)
	r.FirstMs = f.seconds(firstChunk)
	r.Kind = kindOf(r.ModelName, own["gen_ai.operation.name"])
	r.Meta = s.meta(own, f.odd)
	s.said(r, own)
	return r, nil
}

// columns gives the attributes that have a column of their own. One that does not fit its column is left out, and the
// span stays: odd has its name.
type columns struct {
	own map[string]any
	odd map[string]bool
}

// pick gives the values of these names to take, until one fits.
func (c columns) pick(names []string, take func(any) bool) {
	for _, n := range names {
		if v := c.own[n]; v != nil && v != "" {
			if take(v) {
				return
			}
			c.odd[n] = true
		}
	}
}

func (c columns) text(names []string) (text string) {
	c.pick(names, func(v any) (ok bool) {
		s, _ := v.(string)
		text, ok = fact(s)
		return ok
	})
	return text
}

// count is a number of tokens.
func (c columns) count(names []string) (count uint64) {
	c.pick(names, func(v any) bool {
		n, ok := v.(int64)
		if ok = ok && n >= 0 && n <= domain.MaxAmount; ok {
			count = uint64(n)
		}
		return ok
	})
	return count
}

// seconds is a time in seconds, as milliseconds.
func (c columns) seconds(names []string) (ms uint32) {
	c.pick(names, func(v any) bool {
		s, ok := v.(float64)
		if ok = ok && s >= 0 && s*1000 <= domain.MaxMs; ok {
			ms = uint32(s * 1000)
		}
		return ok
	})
	return ms
}

// kindOf is never "call": only Huginn reports one.
func kindOf(model string, operation any) string {
	if model != "" {
		return "custom"
	}
	switch operation {
	case "invoke_agent", "create_agent":
		return "agent"
	case "execute_tool":
		return "tool"
	case "retrieval":
		return "retrieval"
	}
	return "step"
}

// said fills the content of a span. What a library has no attribute for it sends as an event, so those are asked too.
func (s *Span) said(r *domain.Span, own map[string]any) {
	places := []map[string]any{own}
	for _, e := range s.Events {
		event := map[string]any{}
		for _, a := range e {
			event[a.Name] = a.Value
		}
		places = append(places, event)
	}
	find := func(names []string) any {
		for _, p := range places {
			if v := first(p, names); v != nil {
				return v
			}
		}
		return nil
	}
	messages := find(asked)
	if system := find(instructions); system != nil {
		messages = []Attribute{{"system_instructions", raw(system)}, {"messages", raw(messages)}}
	}
	r.Input, r.Output = render(messages), render(find(answered))
	if r.Output == "" {
		// What went wrong is all there is to read then. It can quote anything, so it is content.
		var why []string
		for _, v := range []any{s.Message, find(thrown), find(stackTrace)} {
			if text := render(v); text != "" {
				why = append(why, text)
			}
		}
		r.Output = strings.Join(why, "\n")
	}
}

// meta has the facts of the resource and of the span: the first 16 by name. When something was left out, the last
// place says how much. odd has the attributes that did not fit their columns.
func (s *Span) meta(own map[string]any, odd map[string]bool) domain.Pairs {
	out, left := domain.Pairs{}, len(odd)
	for name, v := range s.from.shared() {
		out[name] = v
	}
	for name, v := range own {
		if placed[name] {
			continue
		}
		if text, ok := fact(v); ok && spanFacts[name] {
			out[metaName(name)] = text
		} else {
			left++
		}
	}
	if len(out) > mostMeta || len(out) == mostMeta && left > 0 {
		names := make([]string, 0, len(out))
		for name := range out {
			names = append(names, name)
		}
		slices.Sort(names)
		for _, name := range names[mostMeta-1:] {
			delete(out, name)
			left++
		}
	}
	if left > 0 {
		out[leftOut] = strconv.Itoa(left)
	}
	return out
}

// shared has the facts of the resource. They are made once, however many spans it has.
func (g *group) shared() map[string]string {
	if g == nil {
		return nil
	}
	if g.facts == nil {
		g.facts = map[string]string{}
		for _, a := range g.attributes {
			if text, ok := fact(a.Value); ok && resourceFacts[a.Name] {
				g.facts[metaName(a.Name)] = text
			}
		}
		g.attributes = nil
	}
	return g.facts
}

// fact is a value as text. A text that is long, has more than one line or asks something is no name, whatever its
// attribute says, and neither is a mixed list.
func fact(v any) (string, bool) {
	switch v := v.(type) {
	case string:
		if v == "" || utf8.RuneCountInString(v) > mostText || strings.Contains(v, "?") || domain.OneLine(v) != v {
			return "", false
		}
		return v, true
	case bool:
		return strconv.FormatBool(v), true
	case int64:
		return strconv.FormatInt(v, 10), true
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64), true
	case []any:
		names := make([]string, len(v))
		for i, e := range v {
			var ok bool
			if names[i], ok = e.(string); !ok || i == mostMeta {
				return "", false
			}
		}
		return fact(strings.Join(names, ","))
	}
	return "", false
}

func first(from map[string]any, names []string) any {
	for _, n := range names {
		if v := from[n]; v != nil && v != "" {
			return v
		}
	}
	return nil
}

func less(a, b uint64) uint64 { return a - min(a, b) }

// raw keeps a text that is JSON already as it is, so that it is not quoted a second time.
func raw(v any) any {
	if s, ok := v.(string); ok && json.Valid([]byte(s)) {
		return json.RawMessage(s)
	}
	return v
}

// render gives a value as text: a text as it is, anything else as JSON.
func render(v any) string {
	switch v := v.(type) {
	case nil:
		return ""
	case string:
		return v
	}
	var b strings.Builder
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	if e.Encode(plain(v)) != nil {
		return ""
	}
	return strings.TrimSuffix(b.String(), "\n")
}

// plain is a value as encoding/json can write it.
func plain(v any) any {
	switch v := v.(type) {
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return strconv.FormatFloat(v, 'g', -1, 64)
		}
	case []any:
		out := make([]any, len(v))
		for i, e := range v {
			out[i] = plain(e)
		}
		return out
	case []Attribute:
		out := map[string]any{}
		for _, a := range v {
			out[a.Name] = plain(a.Value)
		}
		return out
	}
	return v
}
