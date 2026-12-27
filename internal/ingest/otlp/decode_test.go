package otlp

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"math"
	"math/rand/v2"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const most = 4 << 20

// official encodes a request with the types of the OpenTelemetry project. TracesData has the same form as the request
// of the trace service.
func official(t testing.TB, d *trace.TracesData, asJSON bool) []byte {
	t.Helper()
	if !asJSON {
		b, err := proto.Marshal(d)
		require.NoError(t, err)
		return b
	}
	b, err := protojson.MarshalOptions{UseEnumNumbers: true}.Marshal(d)
	require.NoError(t, err)
	// The protocol writes ids in hexadecimal digits, where the library writes base64.
	return ids.ReplaceAllFunc(b, func(m []byte) []byte {
		parts := ids.FindSubmatch(m)
		raw, err := base64.StdEncoding.DecodeString(string(parts[2]))
		require.NoError(t, err)
		return []byte(string(parts[1]) + strings.ToUpper(hex.EncodeToString(raw)) + `"`)
	})
}

var ids = regexp.MustCompile(`("(?:traceId|spanId|parentSpanId)":\s*")([^"]*)"`)

// expected is what Decode must give for a request: the same walk over the official types.
func expected(d *trace.TracesData) []*Span {
	var out []*Span
	for _, r := range d.ResourceSpans {
		for _, sc := range r.ScopeSpans {
			for _, s := range sc.Spans {
				v := &Span{Trace: s.TraceId, ID: s.SpanId, Parent: s.ParentSpanId, Name: s.Name, Start: s.StartTimeUnixNano, End: s.EndTimeUnixNano,
					Failed: s.Status.GetCode() == trace.Status_STATUS_CODE_ERROR, Message: s.Status.GetMessage(), Attributes: pairs(s.Attributes)}
				for _, e := range s.Events {
					v.Events = append(v.Events, pairs(e.Attributes))
				}
				out = append(out, v)
			}
		}
	}
	return out
}

func pairs(list []*common.KeyValue) []Attribute {
	var out []Attribute
	for _, kv := range list {
		out = append(out, Attribute{kv.Key, plainOf(kv.Value)})
	}
	return out
}

func plainOf(v *common.AnyValue) any {
	switch v := v.GetValue().(type) {
	case *common.AnyValue_StringValue:
		return v.StringValue
	case *common.AnyValue_BoolValue:
		return v.BoolValue
	case *common.AnyValue_IntValue:
		return v.IntValue
	case *common.AnyValue_DoubleValue:
		return v.DoubleValue
	case *common.AnyValue_ArrayValue:
		out := []any{}
		for _, e := range v.ArrayValue.Values {
			out = append(out, plainOf(e))
		}
		return out
	case *common.AnyValue_KvlistValue:
		return append([]Attribute{}, pairs(v.KvlistValue.Values)...)
	}
	return nil
}

// same compares two lists of spans, an empty list being the same as none.
func same(t testing.TB, want, got []*Span, what string) {
	t.Helper()
	require.Len(t, got, len(want), what)
	for i := range want {
		w, g := *want[i], *got[i]
		w.from, g.from = nil, nil
		for _, id := range []*[]byte{&w.Trace, &w.ID, &w.Parent, &g.Trace, &g.ID, &g.Parent} {
			*id = append([]byte{}, *id...)
		}
		// As text, since a number that is none is not equal to itself.
		require.Equal(t, fmt.Sprintf("%#v", w), fmt.Sprintf("%#v", g), "%s span %d", what, i)
	}
}

// made is a request that a random source fills with all that the protocol has.
type made struct{ *rand.Rand }

func (m made) id(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(m.Uint32())
	}
	return b
}

func (m made) text() string {
	return strings.Repeat([]string{"a", "é", "\"\\\n", "日", "<&>", ""}[m.IntN(6)], m.IntN(4))
}

func (m made) value(depth int) *common.AnyValue {
	n := 8
	if depth == 0 {
		n = 6
	}
	switch m.IntN(n) {
	case 0:
		return &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: m.text()}}
	case 1:
		return &common.AnyValue{Value: &common.AnyValue_BoolValue{BoolValue: m.IntN(2) == 0}}
	case 2:
		return &common.AnyValue{Value: &common.AnyValue_IntValue{IntValue: int64(m.Uint64())}}
	case 3:
		return &common.AnyValue{Value: &common.AnyValue_DoubleValue{DoubleValue: []float64{0, 1.5, -2e300, math.Inf(1)}[m.IntN(4)]}}
	case 4:
		return &common.AnyValue{Value: &common.AnyValue_BytesValue{BytesValue: m.id(m.IntN(9))}}
	case 5:
		return nil
	case 6:
		list := &common.ArrayValue{}
		for range m.IntN(4) {
			v := m.value(depth - 1)
			if v == nil {
				v = &common.AnyValue{}
			}
			list.Values = append(list.Values, v)
		}
		return &common.AnyValue{Value: &common.AnyValue_ArrayValue{ArrayValue: list}}
	}
	return &common.AnyValue{Value: &common.AnyValue_KvlistValue{KvlistValue: &common.KeyValueList{Values: m.pairs(depth - 1)}}}
}

func (m made) pairs(depth int) []*common.KeyValue {
	var out []*common.KeyValue
	for range m.IntN(4) {
		out = append(out, &common.KeyValue{Key: m.text(), Value: m.value(depth)})
	}
	return out
}

func (m made) request() *trace.TracesData {
	d := &trace.TracesData{}
	for range m.IntN(3) {
		r := &trace.ResourceSpans{SchemaUrl: m.text()}
		if m.IntN(3) > 0 {
			r.Resource = &resource.Resource{Attributes: m.pairs(2), DroppedAttributesCount: m.Uint32()}
		}
		for range m.IntN(3) {
			sc := &trace.ScopeSpans{Scope: &common.InstrumentationScope{Name: m.text(), Version: m.text(), Attributes: m.pairs(1)}}
			for range m.IntN(4) {
				s := &trace.Span{TraceId: m.id(16), SpanId: m.id(8), ParentSpanId: m.id(m.IntN(2) * 8), TraceState: m.text(), Flags: m.Uint32(),
					Name: m.text(), Kind: trace.Span_SpanKind(m.IntN(6)), StartTimeUnixNano: m.Uint64(), EndTimeUnixNano: m.Uint64(),
					Attributes: m.pairs(3), DroppedAttributesCount: m.Uint32(), DroppedEventsCount: 1, DroppedLinksCount: 2}
				for range m.IntN(3) {
					s.Events = append(s.Events, &trace.Span_Event{Name: m.text(), TimeUnixNano: m.Uint64(), Attributes: m.pairs(1)})
					s.Links = append(s.Links, &trace.Span_Link{TraceId: m.id(16), SpanId: m.id(8), Attributes: m.pairs(1), Flags: 7})
				}
				if m.IntN(2) == 0 {
					s.Status = &trace.Status{Code: trace.Status_StatusCode(m.IntN(3)), Message: m.text()}
				}
				sc.Spans = append(sc.Spans, s)
			}
			r.ScopeSpans = append(r.ScopeSpans, sc)
		}
		d.ResourceSpans = append(d.ResourceSpans, r)
	}
	return d
}

func seeded() made { return made{rand.New(rand.NewPCG(6, 41))} }

func TestDecode_SameAsOfficial(t *testing.T) {
	m := seeded()
	spans := 0
	for range 500 {
		d := m.request()
		for _, asJSON := range []bool{false, true} {
			body := official(t, d, asJSON)
			got, err := Decode(bytes.NewReader(body), asJSON, most)
			require.NoError(t, err, "%s", body)
			same(t, expected(d), got, string(body))
		}
		spans += len(expected(d))
	}
	require.Greater(t, spans, 500)
}

// A bounded number of broken bodies, always the same ones. None may panic. Where the official library takes a body too,
// both must read the same spans from it.
func TestDecode_BrokenBodies(t *testing.T) {
	m := seeded()
	refused, taken := 0, 0
	for i := range 20_000 {
		asJSON := i%2 == 1
		body := official(t, m.request(), asJSON)
		if len(body) == 0 {
			continue
		}
		for range 1 + m.IntN(3) {
			at := m.IntN(len(body))
			switch m.IntN(5) {
			case 0:
				body[at] = byte(m.Uint32())
			case 1:
				body = append(body[:at:at], body[min(len(body), at+1+m.IntN(8)):]...)
			case 2:
				body = append(body[:at:at], append(m.id(1+m.IntN(10)), body[at:]...)...)
			case 3:
				body = body[:at+1]
			case 4:
				body = append(body[:at:at], append(binary.AppendUvarint(nil, m.Uint64()), body[at:]...)...)
			}
			if len(body) == 0 {
				break
			}
		}
		got, err := Decode(bytes.NewReader(body), asJSON, most)
		if err != nil {
			var bound *Bound
			require.True(t, errors.Is(err, ErrForm) || errors.Is(err, ErrTooLarge) || errors.As(err, &bound), "%v", err)
			refused++
			continue
		}
		taken++
		for _, s := range got {
			_, _ = s.Record()
		}
		if d := (&trace.TracesData{}); !asJSON && proto.Unmarshal(body, d) == nil {
			same(t, expected(d), got, hex.EncodeToString(body))
		}
	}
	require.Greater(t, refused, 1000)
	require.Greater(t, taken, 1000)
}

// The small pieces of a protobuf body.
func tag(number, wire int) []byte { return binary.AppendUvarint(nil, uint64(number)<<3|uint64(wire)) }

func field(number int, parts ...[]byte) []byte {
	body := bytes.Join(parts, nil)
	return append(append(tag(number, 2), binary.AppendUvarint(nil, uint64(len(body)))...), body...)
}

func decodeWire(body []byte) ([]*Span, error) { return Decode(bytes.NewReader(body), false, most) }
func decodeJSON(body string) ([]*Span, error) { return Decode(strings.NewReader(body), true, most) }

// in puts the fields of a span into a request.
func in(parts ...[]byte) []byte { return field(1, field(2, field(2, parts...))) }

func TestDecode_UnknownFieldsAreSkipped(t *testing.T) {
	unknown := bytes.Join([][]byte{append(tag(900, 0), 0xff, 0x01), append(tag(901, 1), 1, 2, 3, 4, 5, 6, 7, 8), field(902, []byte("anything \xff")),
		append(tag(903, 5), 1, 2, 3, 4)}, nil)
	value := field(9, field(1, []byte("k")), unknown, field(2, unknown, field(1, []byte("v"))))
	got, err := decodeWire(append(unknown, field(1, unknown, field(1, unknown), field(2, unknown, field(1, unknown), field(2, unknown,
		field(5, []byte("n")), value, field(11, unknown), field(15, unknown))))...))
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, "n", got[0].Name)
	require.Equal(t, []Attribute{{"k", "v"}}, got[0].Attributes)

	extra := `"later":{"a":[1,{"b":null}],"c":"d"},"after":[[]],"trace_id":5,`
	got, err = decodeJSON(`{` + extra + `"resourceSpans":[{` + extra + `"resource":{` + extra + `"attributes":[]},"scopeSpans":[{` + extra + `"spans":[{` + extra +
		`"name":"n","attributes":[{` + extra + `"key":"k","value":{` + extra + `"stringValue":"v"}}],"status":{` + extra + `"code":2}}]}]}]}`)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, "n", got[0].Name)
	require.True(t, got[0].Failed)
	require.Equal(t, []Attribute{{"k", "v"}}, got[0].Attributes)
}

// A number of a field that has 32 bits is cut to them, as the official library does. JSON has no such number.
func TestDecode_NumbersOf32And64Bits(t *testing.T) {
	number := func(field int, v uint64) []byte { return append(tag(field, 0), binary.AppendUvarint(nil, v)...) }
	failed := 0
	for _, v := range []uint64{0, 1, 2, 3, 1<<31 | 2, 1<<32 - 1, 1 << 32, 1<<32 | 1, 1<<32 | 2, 1<<33 | 2, 1<<63 | 2, 1<<64 - 1} {
		body := in(field(15, number(3, v)), field(9, field(1, []byte("bool")), field(2, number(2, v))), field(9, field(1, []byte("int")), field(2, number(3, v))))
		d := &trace.TracesData{}
		require.NoError(t, proto.Unmarshal(body, d))
		got, err := decodeWire(body)
		require.NoError(t, err)
		same(t, expected(d), got, strconv.FormatUint(v, 10))
		if got[0].Failed {
			failed++
		}
	}
	require.Equal(t, 4, failed)
	for _, v := range []string{"4294967298", "2147483648", "-2147483649"} {
		_, err := decodeJSON(`{"resourceSpans":[{"scopeSpans":[{"spans":[{"status":{"code":` + v + `}}]}]}]}`)
		require.ErrorIs(t, err, ErrForm, v)
	}
}

func TestDecode_Refuses(t *testing.T) {
	long := binary.AppendUvarint(nil, 1<<40)
	for name, body := range map[string][]byte{
		"a tag that is cut":                  {0x80},
		"field number zero":                  {0x02, 0x00},
		"a field number that is too high":    append(tag(1<<29, 0), 1),
		"a number without an end":            append(tag(900, 0), bytes.Repeat([]byte{0xff}, 11)...),
		"a cut element":                      field(1, field(2, []byte("x")))[:3],
		"a length beyond its element":        field(1, append(tag(2, 2), 0x20)),
		"a huge length":                      append(tag(1, 2), long...),
		"a huge length of an unknown field":  append(tag(900, 2), long...),
		"a huge length inside":               field(1, append(tag(900, 2), long...)),
		"a group":                            append(tag(900, 3), tag(900, 4)...),
		"a wire type that is not there":      tag(900, 7),
		"a list as a number":                 append(tag(1, 0), 1),
		"a name as a number":                 in(append(tag(5, 0), 1)),
		"a time as a number of another kind": in(append(tag(7, 0), 1)),
		"text that is no text":               in(field(5, []byte("\xff\xfe"))),
		"JSON":                               []byte(`{"resourceSpans":[]}`),
	} {
		got, err := decodeWire(body)
		require.Error(t, err, name)
		require.Empty(t, got, name)
	}
	for _, body := range []string{``, `[]`, `null x`, `{`, `{"resourceSpans":{}}`, `{"resourceSpans":[1]}`, `{"resourceSpans":[]} {}`, `{"resourceSpans":[]}x`,
		`{"resourceSpans":[{"scopeSpans":[{"spans":[{"name":5}]}]}]}`, `{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"zz"}]}]}]}`,
		`{"resourceSpans":[{"scopeSpans":[{"spans":[{"startTimeUnixNano":-1}]}]}]}`, `{"resourceSpans":[{"scopeSpans":[{"spans":[{"startTimeUnixNano":"1e3"}]}]}]}`,
		`{"resourceSpans":[{"scopeSpans":[{"spans":[{"status":{"code":"STATUS_CODE_ERROR"}}]}]}]}`,
		`{"later":` + strings.Repeat("[", 5000) + strings.Repeat("]", 5000) + `}`} {
		got, err := decodeJSON(body)
		require.Error(t, err, "%.80s", body)
		require.Empty(t, got)
	}
}

// counted tells how much was read.
type counted struct {
	r io.Reader
	n int
}

func (c *counted) Read(p []byte) (int, error) { n, err := c.r.Read(p); c.n += n; return n, err }

type forever struct{ text string }

func (f forever) Read(p []byte) (int, error) {
	return copy(p, strings.Repeat(f.text, len(p)/len(f.text)+1)), nil
}

func TestDecode_StopsAtTheFirstThatIsTooMany(t *testing.T) {
	text := func(s string) *common.AnyValue {
		return &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: s}}
	}
	nested := func(depth int) *common.AnyValue {
		v := text("deep")
		for i := range depth - 1 {
			if i%2 == 0 {
				v = &common.AnyValue{Value: &common.AnyValue_ArrayValue{ArrayValue: &common.ArrayValue{Values: []*common.AnyValue{v}}}}
			} else {
				v = &common.AnyValue{Value: &common.AnyValue_KvlistValue{KvlistValue: &common.KeyValueList{Values: []*common.KeyValue{{Key: "k", Value: v}}}}}
			}
		}
		return v
	}
	spans := func(n int, more ...*common.KeyValue) *trace.TracesData {
		sc := &trace.ScopeSpans{}
		for range n {
			sc.Spans = append(sc.Spans, &trace.Span{Name: "n", Attributes: more})
		}
		return &trace.TracesData{ResourceSpans: []*trace.ResourceSpans{{ScopeSpans: []*trace.ScopeSpans{sc}}}}
	}
	resources := func(n int) *trace.TracesData {
		d := &trace.TracesData{}
		for range n {
			d.ResourceSpans = append(d.ResourceSpans, &trace.ResourceSpans{})
		}
		return d
	}
	scopes := func(n int) *trace.TracesData {
		d := resources(1)
		for range n {
			d.ResourceSpans[0].ScopeSpans = append(d.ResourceSpans[0].ScopeSpans, &trace.ScopeSpans{})
		}
		return d
	}
	events := func(n int) *trace.TracesData {
		d := spans(1)
		for range n {
			d.ResourceSpans[0].ScopeSpans[0].Spans[0].Events = append(d.ResourceSpans[0].ScopeSpans[0].Spans[0].Events, &trace.Span_Event{})
		}
		return d
	}
	attributes := func(n int) *trace.TracesData {
		list := make([]*common.KeyValue, n)
		for i := range list {
			list[i] = &common.KeyValue{Key: "k"}
		}
		return spans(1, list...)
	}
	values := func(n int) *trace.TracesData {
		list := make([]*common.AnyValue, n-1)
		for i := range list {
			list[i] = &common.AnyValue{}
		}
		return spans(1, &common.KeyValue{Key: "k", Value: &common.AnyValue{Value: &common.AnyValue_ArrayValue{ArrayValue: &common.ArrayValue{Values: list}}}})
	}
	for field, c := range map[string]struct {
		most int
		make func(int) *trace.TracesData
	}{
		"spans":         {MostSpans, func(n int) *trace.TracesData { return spans(n) }},
		"resourceSpans": {mostGroups, resources},
		"scopeSpans":    {mostGroups, scopes},
		"values":        {mostValues, attributes},
		"values ":       {mostValues, events},
		"values  ":      {mostValues, values},
		"depth": {mostDepth, func(n int) *trace.TracesData {
			return spans(1, &common.KeyValue{Key: "k", Value: nested(n)})
		}},
	} {
		field = strings.TrimSpace(field)
		for _, asJSON := range []bool{false, true} {
			_, err := Decode(bytes.NewReader(official(t, c.make(c.most), asJSON)), asJSON, most)
			require.NoError(t, err, field)
			got, err := Decode(bytes.NewReader(official(t, c.make(c.most+1), asJSON)), asJSON, most)
			var bound *Bound
			require.ErrorAs(t, err, &bound, field)
			require.Equal(t, Bound{field, c.most}, *bound)
			require.Empty(t, got)
		}
	}

	// What follows is not read, however much it is.
	refused := func(asJSON bool, atMost int, parts ...io.Reader) {
		t.Helper()
		c := &counted{r: io.MultiReader(parts...)}
		got, err := Decode(c, asJSON, most)
		require.Error(t, err)
		require.Empty(t, got)
		require.LessOrEqual(t, c.n, atMost)
	}
	group := string(field(1, field(2, field(2))))
	refused(false, 64<<10, forever{group})
	refused(true, 64<<10, strings.NewReader(`{"resourceSpans":[{"scopeSpans":[{"spans":[{}`), forever{`,{}`})
	// A length that cannot be true ends the reading where it stands.
	refused(false, 64<<10, bytes.NewReader(append(tag(1, 2), binary.AppendUvarint(nil, most)...)), forever{"\xff"})
	refused(false, 64<<10, bytes.NewReader(append(tag(900, 2), binary.AppendUvarint(nil, 1<<62)...)), forever{"x"})
	_, err := decodeWire(append(tag(1, 2), binary.AppendUvarint(nil, 5<<20)...))
	require.ErrorIs(t, err, ErrTooLarge)
}

// The service reads the protocol with the standard library. The modules of the OpenTelemetry project are for tests.
func TestModules_OfTestsOnly(t *testing.T) {
	files := 0
	require.NoError(t, filepath.WalkDir(filepath.Join("..", "..", ".."), func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		files++
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, i := range f.Imports {
			require.NotContains(t, i.Path.Value, "google.golang.org/protobuf", path)
			require.NotContains(t, i.Path.Value, "go.opentelemetry.io/", path)
		}
		return nil
	}))
	require.Greater(t, files, 20)
}
