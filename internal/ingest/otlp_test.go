package ingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/apitest"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/ingest/otlp"
	"github.com/stretchr/testify/require"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	otlpPath = "/saga/v1/otlp/v1/traces"
	protobuf = "application/x-protobuf"
	jsonType = "application/json"
	traceHex = "5b8efff798038103d269b633813fc60c"
)

func attribute(name string, value any) *common.KeyValue {
	v := &common.AnyValue{}
	switch value := value.(type) {
	case string:
		v.Value = &common.AnyValue_StringValue{StringValue: value}
	case int:
		v.Value = &common.AnyValue_IntValue{IntValue: int64(value)}
	}
	return &common.KeyValue{Key: name, Value: v}
}

// chat is a span of a model call as a standard library reports it. n makes its id.
func (s *service) chat(n int, more ...*common.KeyValue) *trace.Span {
	id, err := hex.DecodeString(traceHex)
	require.NoError(s, err)
	at := uint64(s.clock.Now().UnixNano())
	return &trace.Span{TraceId: id, SpanId: []byte{1, 0, 0, 0, 0, 0, byte(n >> 8), byte(n)}, Name: "chat", StartTimeUnixNano: at, EndTimeUnixNano: at + 7e6,
		Attributes: append([]*common.KeyValue{attribute("gen_ai.request.model", "m"), attribute("gen_ai.usage.input_tokens", 5),
			attribute("gen_ai.input.messages", "in "+mail), attribute("gen_ai.output.messages", "out")}, more...)}
}

func request(spans ...*trace.Span) *collector.ExportTraceServiceRequest {
	return &collector.ExportTraceServiceRequest{ResourceSpans: []*trace.ResourceSpans{{
		Resource:   &resource.Resource{Attributes: []*common.KeyValue{attribute("service.name", "shop")}},
		ScopeSpans: []*trace.ScopeSpans{{Spans: spans}}}}}
}

var hexIDs = regexp.MustCompile(`("(?:traceId|spanId|parentSpanId)":\s*")([^"]*)"`)

func encode(t *testing.T, typ string, r proto.Message) string {
	t.Helper()
	if typ == protobuf {
		b, err := proto.Marshal(r)
		require.NoError(t, err)
		return string(b)
	}
	b, err := protojson.MarshalOptions{UseEnumNumbers: true}.Marshal(r)
	require.NoError(t, err)
	return hexIDs.ReplaceAllStringFunc(string(b), func(m string) string {
		parts := hexIDs.FindStringSubmatch(m)
		raw, err := base64.StdEncoding.DecodeString(parts[2])
		require.NoError(t, err)
		return parts[1] + hex.EncodeToString(raw) + `"`
	})
}

func zipped(t *testing.T, body string) string {
	t.Helper()
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	_, err := z.Write([]byte(body))
	require.NoError(t, err)
	require.NoError(t, z.Close())
	return b.String()
}

// export sends a request and reads the answer with the types of the protocol. An error's body is Odin's own.
func (s *service) export(credential, typ string, r proto.Message, header ...string) (int, *collector.ExportTraceServiceResponse) {
	s.Helper()
	q := httptest.NewRequestWithContext(s.Context(), "POST", otlpPath, strings.NewReader(encode(s.T, typ, r)))
	q.Header.Set("Authorization", "Bearer "+credential)
	q.Header.Set("Content-Type", typ)
	for i := 0; i+1 < len(header); i += 2 {
		q.Header.Set(header[i], header[i+1])
	}
	w := httptest.NewRecorder()
	s.served.ServeHTTP(w, q)
	if w.Code != 202 {
		return w.Code, nil
	}
	said, _, _ := strings.Cut(w.Header().Get("Content-Type"), ";")
	require.Equal(s, typ, said)
	answer := &collector.ExportTraceServiceResponse{}
	if typ == protobuf {
		require.NoError(s, proto.Unmarshal(w.Body.Bytes(), answer))
	} else {
		apitest.Answer(s, "POST", otlpPath, w.Code, w.Body.Bytes())
		require.NoError(s, protojson.Unmarshal(w.Body.Bytes(), answer))
	}
	return w.Code, answer
}

func (s *service) exported(typ string, header ...string) *domain.Span {
	s.Helper()
	status, answer := s.export(s.user(userA), typ, request(s.chat(1)), header...)
	require.Equal(s, 202, status)
	require.Nil(s, answer.PartialSuccess)
	sent := s.published()
	require.Len(s, sent, 1)
	return sent[0]
}

func (s *service) isChat(got *domain.Span) {
	s.Helper()
	require.Equal(s, []string{traceHex, "0100000000000001", "", "custom", "chat", "otlp", "ok"},
		[]string{got.Trace, got.Facts.Span, got.Parent, got.Kind, got.Name, got.Source, got.Status})
	require.Equal(s, []string{"m", "m", "in " + mail, "out"}, []string{got.ModelName, got.Model, got.Input, got.Output})
	require.EqualValues(s, 5, got.Usage.InputToken)
	require.EqualValues(s, 7, got.Ms)
	require.True(s, s.clock.Now().Equal(got.At))
	require.Equal(s, domain.Pairs{"service_name": "shop"}, got.Meta)
	require.Equal(s, []string{userA, "user", ""}, []string{got.User, got.Caller, got.Key})
}

func TestOTLP_Protobuf(t *testing.T) {
	s := serve(t, "content")
	s.isChat(s.exported(protobuf))
}

func TestOTLP_JSON(t *testing.T) {
	s := serve(t, "content")
	s.isChat(s.exported(jsonType))
	s = serve(t, "content")
	status, body := s.post(s.user(userA), otlpPath, encode(t, jsonType, request(s.chat(1))), "Content-Type", "Application/JSON; charset=utf-8")
	require.Equal(t, 202, status, body)
	require.JSONEq(t, `{}`, body)
	s.isChat(s.published()[0])
}

func TestOTLP_Gzip(t *testing.T) {
	for _, typ := range []string{protobuf, jsonType} {
		s := serve(t, "content")
		status, body := s.post(s.user(userA), otlpPath, zipped(t, encode(t, typ, request(s.chat(1)))), "Content-Type", typ, "Content-Encoding", "gzip")
		require.Equal(t, 202, status, body)
		s.isChat(s.published()[0])
	}
}

func TestOTLP_Empty(t *testing.T) {
	s := serve(t, "content")
	for _, typ := range []string{protobuf, jsonType} {
		status, answer := s.export(s.user(userA), typ, &collector.ExportTraceServiceRequest{})
		require.Equal(t, 202, status)
		require.Nil(t, answer.PartialSuccess)
	}
	require.Empty(t, s.published())
}

// The good spans of a request are taken. The answer counts the others and says nothing of them.
func TestOTLP_PartialSuccess(t *testing.T) {
	change := func(sp *trace.Span, f func(*trace.Span)) *trace.Span { f(sp); return sp }
	for _, typ := range []string{protobuf, jsonType} {
		s := serve(t, "content")
		list := []*trace.Span{s.chat(1), s.chat(2),
			s.chat(1), // the same span twice
			change(s.chat(3), func(v *trace.Span) { v.TraceId = make([]byte, 16) }),
			change(s.chat(4), func(v *trace.Span) { v.SpanId = make([]byte, 8) }),
			change(s.chat(5), func(v *trace.Span) { v.SpanId = v.SpanId[:7] }),
			change(s.chat(6), func(v *trace.Span) { v.Name = strings.Repeat(mail, 20) }),
			change(s.chat(7), func(v *trace.Span) { v.EndTimeUnixNano = v.StartTimeUnixNano - 1 }),
			change(s.chat(8), func(v *trace.Span) {
				v.StartTimeUnixNano = uint64(s.clock.Now().AddDate(0, 0, -401).UnixNano())
				v.EndTimeUnixNano = v.StartTimeUnixNano
			}),
			change(s.chat(9), func(v *trace.Span) {
				v.StartTimeUnixNano = uint64(s.clock.Now().Add(6 * time.Minute).UnixNano())
				v.EndTimeUnixNano = v.StartTimeUnixNano
			}),
			change(s.chat(10), func(v *trace.Span) { v.ParentSpanId = v.SpanId }),
			s.chat(11, attribute("session.id", strings.Repeat("s", 257))),
			change(s.chat(12), func(v *trace.Span) { v.Name = "" }),
		}
		status, answer := s.export(s.user(userA), typ, request(list...))
		require.Equal(t, 202, status)
		require.EqualValues(t, 9, answer.PartialSuccess.RejectedSpans)
		require.Equal(t, "spans that were not taken, by field and rule: at future 1, at old 1, ms range 1, name length 1, span id 2, span parent 1, span twice 1, trace id 1",
			answer.PartialSuccess.ErrorMessage)
		sent := s.published()
		require.Len(t, sent, 4)
		require.Empty(t, sent[2].Session, "a fact that does not fit costs no span")
		require.Equal(t, "1", sent[2].Meta["left_out"])
		require.Equal(t, "unknown", sent[3].Name)

		status, answer = s.export(s.user(userA), typ, request(list[3]))
		require.Equal(t, 202, status)
		require.EqualValues(t, 1, answer.PartialSuccess.RejectedSpans)
		require.Len(t, s.published(), 4)
	}
}

// A run sends with a credential of its own. What it sends is its user's, and names the service that holds the run.
func TestOTLP_FromARun(t *testing.T) {
	s := serve(t, "content")
	s.issuer.User(t, userA, nil)
	const service = "kcl_01haaaaaaaaaaaaaaaaaaaaaaa"
	status, _ := s.export(s.issuer.Run(t, userA, "slr_1", map[string]any{"service": service}, scope), protobuf, request(s.chat(1)))
	require.Equal(t, 202, status)
	got := s.published()[0]
	require.Equal(t, []string{userA, "user", "", service}, []string{got.User, got.Caller, got.Key, got.Client})
	status, _ = s.export(s.issuer.Run(t, userA, "slr_2", nil, "huginn.call"), protobuf, request(s.chat(1)))
	require.Equal(t, 403, status, "it has no right to send")
	require.Len(t, s.published(), 1)
}

// What a program says of who it is changes nothing.
func TestOTLP_UserSetFromCaller(t *testing.T) {
	s := serve(t, "content")
	s.issuer.User(t, userB, nil)
	var claims []*common.KeyValue
	for _, name := range []string{"user", "user.id", "enduser.id", "user.email", "tenant", "tenant.id", "key", "source", "kind", "credits", "client", "groups", "code",
		"error.type", "odin.user", "odin.key"} {
		claims = append(claims, attribute(name, "usr_other"))
	}
	r := request(s.chat(1, claims...))
	r.ResourceSpans[0].Resource.Attributes = claims
	r.ResourceSpans[0].ScopeSpans[0].Scope = &common.InstrumentationScope{Name: "user", Attributes: claims}
	key, acting := s.issuer.Key(t, "saga.ingest"), s.issuer.Key(t, "saga.ingest", "act_for_user")
	for i, c := range []struct {
		credential   string
		header       []string
		user, caller string
	}{
		{s.user(userA), nil, userA, "user"},
		{key, nil, "", "key"},
		{acting, []string{"odin-user", userB}, userB, "key"},
	} {
		status, _ := s.export(c.credential, protobuf, r, c.header...)
		require.Equal(t, 202, status)
		got := s.published()[i]
		require.Equal(t, []string{c.user, c.caller, "otlp", "tnt_x", "", "custom"}, []string{got.User, got.Caller, got.Source, got.Tenant, got.Code, got.Kind})
		require.Equal(t, c.caller == "key", strings.HasPrefix(got.Key, "key_"))
		require.Zero(t, got.Credits)
		require.Empty(t, got.Groups)
		b, err := json.Marshal(got)
		require.NoError(t, err)
		require.Equal(t, 1, strings.Count(string(b), "usr_other"), "only as the type of an error: %s", b)
	}
}

func TestOTLP_AtFacts_ContentDropped(t *testing.T) {
	for _, level := range []string{"facts", "", "unknown", "off"} {
		s := serve(t, level)
		const said = "what was said"
		var all []*common.KeyValue
		for _, name := range []string{"gen_ai.prompt", "gen_ai.completion", "http.url", "url.full", "db.statement", "db.query.text", "exception.message",
			"exception.stacktrace", "gen_ai.tool.call.arguments", "gen_ai.tool.call.result", "gen_ai.system_instructions", "my.own", said} {
			all = append(all, attribute(name, "https://host/?q="+said))
		}
		v := s.chat(1, all...)
		v.Status = &trace.Status{Code: trace.Status_STATUS_CODE_ERROR, Message: said}
		v.TraceState = said
		v.Events = []*trace.Span_Event{{Name: said, Attributes: all}}
		v.Links = []*trace.Span_Link{{TraceState: said, Attributes: all}}
		r := request(v)
		r.ResourceSpans[0].Resource.Attributes = append(r.ResourceSpans[0].Resource.Attributes, all...)
		r.ResourceSpans[0].ScopeSpans[0].Scope = &common.InstrumentationScope{Name: said, Attributes: all}
		status, _ := s.export(s.user(userA), protobuf, r)
		require.Equal(t, 202, status)
		sent := s.queue.Sent("")
		require.Len(t, sent, 1)
		require.NotContains(t, string(sent[0].Data), said)
		require.NotContains(t, string(sent[0].Data), mail)
		got := s.published()[0]
		require.Empty(t, got.Input+got.Output)
		require.Equal(t, "error", got.Status)
		require.EqualValues(t, 5, got.Usage.InputToken)
		require.Equal(t, domain.Pairs{"service_name": "shop", "left_out": "4"}, got.Meta)
	}
}

func TestOTLP_Refused(t *testing.T) {
	s := serve(t, "content")
	good := encode(t, protobuf, request(s.chat(1)))
	goodJSON := encode(t, jsonType, request(s.chat(1)))
	for name, c := range map[string]struct {
		body   string
		header []string
	}{
		"no type":                {goodJSON, nil},
		"a form":                 {goodJSON, []string{"Content-Type", "text/plain"}},
		"another protobuf":       {good, []string{"Content-Type", "application/protobuf+x"}},
		"a type that is no type": {good, []string{"Content-Type", "application/x-protobuf; ="}},
		"another charset":        {goodJSON, []string{"Content-Type", "application/json; charset=utf-16"}},
		"another compression":    {good, []string{"Content-Type", protobuf, "Content-Encoding", "br"}},
		"compressed twice":       {zipped(t, zipped(t, good)), []string{"Content-Type", protobuf, "Content-Encoding", "gzip, gzip"}},
		"not compressed":         {good, []string{"Content-Type", protobuf, "Content-Encoding", "gzip"}},
		"compressed and cut":     {zipped(t, good)[:60], []string{"Content-Type", protobuf, "Content-Encoding", "gzip"}},
		"a wrong checksum":       {zipped(t, goodJSON)[:len(zipped(t, goodJSON))-8] + "12345678", []string{"Content-Type", jsonType, "Content-Encoding", "gzip"}},
		"bytes after":            {zipped(t, goodJSON) + "rest", []string{"Content-Type", jsonType, "Content-Encoding", "gzip"}},
		"JSON as protobuf":       {goodJSON, []string{"Content-Type", protobuf}},
		"protobuf as JSON":       {good, []string{"Content-Type", jsonType}},
		"a cut body":             {good[:len(good)-3], []string{"Content-Type", protobuf}},
		"a cut JSON body":        {goodJSON[:len(goodJSON)-3], []string{"Content-Type", jsonType}},
	} {
		status, body := s.post(s.user(userA), otlpPath, c.body, c.header...)
		require.Equal(t, 400, status, name)
		code, _ := details(t, body)
		require.Equal(t, "invalid_request", code, name)
		require.NotContains(t, body, mail)
	}
	require.Empty(t, s.queue.Sent(""))
}

func TestOTLP_Limits(t *testing.T) {
	s := serve(t, "content")
	who := s.user(userA)
	many := func(from, n int) []*trace.Span {
		var out []*trace.Span
		for i := range n {
			out = append(out, s.chat(from+i))
		}
		return out
	}
	status, answer := s.export(who, protobuf, request(many(0, otlp.MostSpans)...))
	require.Equal(t, 202, status)
	require.Nil(t, answer.PartialSuccess)
	require.Len(t, s.published(), otlp.MostSpans)
	refused := func(typ string, body io.Reader, atMost int, want obj, header ...string) {
		t.Helper()
		c := &counted{r: body}
		status, said := s.send(who, otlpPath, c, append([]string{"Content-Type", typ}, header...)...)
		require.Equal(t, 400, status, said)
		_, d := details(t, said)
		require.Equal(t, want, d)
		require.LessOrEqual(t, c.n, atMost)
		require.Len(t, s.published(), otlp.MostSpans)
	}
	tooMany := encode(t, protobuf, request(many(0, otlp.MostSpans+1)...))
	refused(protobuf, strings.NewReader(tooMany), len(tooMany), obj{"field": "spans", "max": float64(otlp.MostSpans)})

	tooLarge := obj{"max_bytes": float64(4 << 20)}
	const most = 4<<20 + 64<<10
	refused(jsonType, io.MultiReader(strings.NewReader(`{"later":"`), forever{"x"}), most, tooLarge)
	refused(jsonType, forever{" "}, most, tooLarge)
	refused(jsonType, io.MultiReader(strings.NewReader(`{}`), forever{" "}), most, tooLarge)
	// Unknown fields of protobuf without an end.
	refused(protobuf, strings.NewReader(strings.Repeat("\xa0\x38\x01", 5<<20/3)), most, tooLarge)
	refused(protobuf, strings.NewReader("\x0a\xff\xff\xff\x7f"), 64, tooLarge)
	// A few kilobytes that unpack to a gigabyte: what is unpacked is counted too.
	var bomb bytes.Buffer
	z, err := gzip.NewWriterLevel(&bomb, gzip.BestCompression)
	require.NoError(t, err)
	_, err = io.CopyN(z, forever{" "}, 64<<20)
	require.NoError(t, err)
	require.NoError(t, z.Close())
	require.Less(t, bomb.Len(), 100<<10)
	refused(jsonType, &bomb, 16<<10, tooLarge, "Content-Encoding", "gzip")
	// Compressed bytes that hold nothing are counted as they come.
	nothing := zipped(t, "")
	refused(jsonType, strings.NewReader(strings.Repeat(nothing, 5<<20/len(nothing))), most, tooLarge, "Content-Encoding", "gzip")

	// A length that is said to be too much is refused before anything is read.
	r := httptest.NewRequestWithContext(t.Context(), "POST", otlpPath, iotestFail{})
	r.ContentLength = 4<<20 + 1
	r.Header.Set("Authorization", "Bearer "+who)
	r.Header.Set("Content-Type", protobuf)
	w := httptest.NewRecorder()
	s.served.ServeHTTP(w, r)
	require.Equal(t, 400, w.Code)
	_, d := details(t, w.Body.String())
	require.Equal(t, tooLarge, d)
}

type iotestFail struct{}

func (iotestFail) Read([]byte) (int, error) { return 0, errors.New("it was read") }

// Both doors for spans have one bound: what is sent through one is missing at the other.
func TestOTLP_SharesTheRoomOfSpans(t *testing.T) {
	s := serve(t, "facts")
	key := s.issuer.Key(t, "saga.ingest")
	for n := range 60 {
		status, _ := s.export(key, protobuf, request(s.chat(n)))
		require.Equal(t, 202, status)
		status, body := s.post(key, spansPath, obj{"spans": []obj{s.span(fmt.Sprint(n), nil)}})
		require.Equal(t, 202, status, body)
	}
	status, _ := s.export(key, protobuf, request(s.chat(1)))
	require.Equal(t, 429, status)
	status, _ = s.post(key, spansPath, obj{"spans": []obj{s.span("a", nil)}})
	require.Equal(t, 429, status)

	// 12,000 spans a minute, which is what 120 full requests to /spans are.
	s = serve(t, "facts")
	key = s.issuer.Key(t, "saga.ingest")
	var full []*trace.Span
	for i := range 512 {
		full = append(full, s.chat(i))
	}
	for range 23 {
		status, _ := s.export(key, protobuf, request(full...))
		require.Equal(t, 202, status)
	}
	sent := len(s.published())
	status, _ = s.export(key, protobuf, request(full...))
	require.Equal(t, 429, status)
	// What was refused took no room: 224 are left, and both doors see it.
	hundred := make([]obj, 100)
	for i := range hundred {
		hundred[i] = s.span(fmt.Sprint(i), nil)
	}
	for _, want := range []int{202, 202, 429} {
		status, _ = s.post(key, spansPath, obj{"spans": hundred})
		require.Equal(t, want, status)
	}
	require.Len(t, s.published(), sent+200)
	status, _ = s.export(s.issuer.Key(t, "saga.ingest"), protobuf, request(s.chat(1)))
	require.Equal(t, 202, status, "another caller")
	s.clock.Add(time.Minute)
	status, _ = s.export(key, protobuf, request(s.chat(1)))
	require.Equal(t, 202, status, "the next minute")

	// The bytes too, before anything is sent.
	s = serve(t, "content")
	s.h.Room.Caller = 6000
	status, _ = s.export(s.user(userA), protobuf, request(s.chat(1)))
	require.Equal(t, 202, status)
	status, _ = s.export(s.user(userA), protobuf, request(s.chat(2), s.chat(3), s.chat(4)))
	require.Equal(t, 429, status)
	require.Len(t, s.published(), 1)
}

func TestOTLP_ClosedLikeSpans(t *testing.T) {
	s := serve(t, "content")
	s.h.Room.Waiting = func(context.Context) (queue.Waiting, error) {
		return queue.Waiting{Oldest: s.clock.Now().Add(-2 * waitsAtMost)}, nil
	}
	status, _ := s.export(s.issuer.Key(t, "saga.ingest"), protobuf, request(s.chat(1)))
	require.Equal(t, 503, status)
	s = serve(t, "content")
	s.h.FactsDays = func() int { return 0 }
	status, _ = s.export(s.issuer.Key(t, "saga.ingest"), protobuf, request(s.chat(1)))
	require.Equal(t, 503, status)
	require.Empty(t, s.published())
}

// Each side is cut before it is sent, as for the other door, so a record always fits the queue.
func TestOTLP_ContentIsCut(t *testing.T) {
	s := serve(t, "content")
	v := s.chat(1)
	v.Attributes = []*common.KeyValue{attribute("gen_ai.input.messages", strings.Repeat("é", 100_000)), attribute("gen_ai.output.messages", "out")}
	status, _ := s.export(s.user(userA), protobuf, request(v))
	require.Equal(t, 202, status)
	got := s.published()[0]
	require.Equal(t, domain.Strings{"input"}, got.Cut)
	require.LessOrEqual(t, len(got.Input), 16<<10+4<<10)
}

// The writer holds a span of this door to the same rules: whose the trace is, and who wrote a span first.
func TestOwner_OTLP_AsTheOtherDoor(t *testing.T) {
	s := newShelf()
	w := copyOf(t, s)
	write(t, w, by(t, "alice", "api", "tr", "a", nil))
	write(t, w, by(t, "bob", "otlp", "tr", "b", nil), by(t, "bob", "otlp", "tr", "a", nil), by(t, "alice", "otlp", "tr", "a", nil), by(t, "alice", "otlp", "tr", "c", nil))
	write(t, w, by(t, "bob", "otlp", "new", "a", nil), by(t, "alice", "api", "new", "a", nil), by(t, "alice", "api", "new", "b", nil))
	require.Len(t, s.holds(), 3)
	require.Contains(t, s.holds()[0], "new/a bob otlp")
	require.Contains(t, s.holds()[1], "tr/a alice api")
	require.Contains(t, s.holds()[2], "tr/c alice otlp")
}
