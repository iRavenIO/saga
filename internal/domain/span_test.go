package domain

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

var now = time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

func record(change map[string]any) []byte {
	m := map[string]any{"trace": "tr_1.a:b-c", "span": "sp", "kind": "tool", "source": "api", "name": "n",
		"at": now.Format(time.RFC3339), "ms": 1, "status": "ok"}
	for k, v := range change {
		m[k] = v
	}
	b, _ := json.Marshal(m)
	return b
}

func check(data []byte) error {
	s, err := Decode(data)
	if err != nil {
		return err
	}
	return s.Validate("tnt_mine", now, 400)
}

func refused(t *testing.T, field, rule string, changes ...map[string]any) {
	t.Helper()
	for i, change := range changes {
		var why *Invalid
		require.ErrorAs(t, check(record(change)), &why, "case %d", i)
		require.Equal(t, Invalid{field, rule}, *why, "case %d", i)
	}
}

func accepted(t *testing.T, changes ...map[string]any) {
	t.Helper()
	for i, change := range changes {
		require.NoError(t, check(record(change)), "case %d", i)
	}
}

type m = map[string]any

func pairs(n int) m {
	out := m{}
	for i := range n {
		out["k"+strconv.Itoa(i)] = "v"
	}
	return out
}

func long(n int) string { return strings.Repeat("é", n) }

func TestSpan_Validate_Tenant(t *testing.T) {
	refused(t, "tenant", "installation", m{"tenant": "tnt_other"})
	accepted(t, m{"tenant": "tnt_mine"}, m{})
}

func TestSpan_Validate_Ids(t *testing.T) {
	for _, field := range []string{"trace", "span"} {
		refused(t, field, "id", m{field: ""}, m{field: strings.Repeat("a", 65)}, m{field: "a b"}, m{field: "a'b"})
		accepted(t, m{field: strings.Repeat("a", 64)})
	}
	refused(t, "parent", "id", m{"parent": "a/b"})
	refused(t, "span", "parent", m{"parent": "sp"})
}

func TestSpan_Validate_Kind(t *testing.T) {
	refused(t, "kind", "value", m{"kind": "call"}, m{"kind": "call", "source": "otlp"}, m{"kind": "other"}, m{"kind": ""})
	for _, k := range kinds {
		accepted(t, m{"kind": k})
	}
	accepted(t, m{"kind": "call", "source": "huginn"}, m{"kind": "", "source": ""})
	refused(t, "source", "value", m{"source": "else"})
}

func TestSpan_Validate_Name(t *testing.T) {
	refused(t, "name", "length", m{"name": ""}, m{"name": long(201)})
	accepted(t, m{"name": long(200)})
}

func TestSpan_Validate_At(t *testing.T) {
	at := func(d time.Duration) m { return m{"at": now.Add(d).Format(time.RFC3339)} }
	refused(t, "at", "future", at(5*time.Minute+time.Second))
	refused(t, "at", "old", at(-400*24*time.Hour-time.Second), m{"at": "0001-01-01T00:00:00Z"})
	refused(t, "at", "form", m{"at": "yesterday"})
	accepted(t, at(5*time.Minute), at(-400*24*time.Hour))
}

func TestSpan_Validate_Ms(t *testing.T) {
	refused(t, "ms", "range", m{"ms": 86_400_001})
	refused(t, "ms", "type", m{"ms": -1})
	accepted(t, m{"ms": 86_400_000}, m{"ms": 0})
}

func TestSpan_Validate_Status(t *testing.T) {
	refused(t, "status", "value", m{"status": ""}, m{"status": "failed"})
	accepted(t, m{"status": "error"})
}

func TestSpan_Validate_Pairs(t *testing.T) {
	for _, field := range []string{"tags", "meta"} {
		refused(t, field, "form", m{field: pairs(17)}, m{field: m{"A": "v"}}, m{field: m{"": "v"}},
			m{field: m{strings.Repeat("a", 33): "v"}}, m{field: m{"a": long(257)}}, m{field: []int{1}})
		accepted(t, m{field: pairs(16)}, m{field: m{strings.Repeat("a", 32): long(256)}}, m{field: nil})
	}
}

func TestSpan_Validate_Media(t *testing.T) {
	refused(t, "media", "count", m{"media": make([]string, 17)})
	accepted(t, m{"media": make([]string, 16)})
}

func TestSpan_Validate_Bounds(t *testing.T) {
	refused(t, "session", "length", m{"session": long(257)})
	refused(t, "groups", "form", m{"groups": make([]string, 257)})
	refused(t, "groups", "length", m{"groups": []string{long(257)}})
	refused(t, "tries", "form", m{"tries": []string{strings.Repeat("a", 16<<10)}}, m{"tries": "text"})
	refused(t, "usage", "range", m{"usage": m{"input_token": uint64(1<<50 + 1)}}, m{"usage": m{"audio_second": -1}})
}

// A fact has one line, through every door: what ends a line and every control character becomes a space.
func TestSpan_Validate_OneLine(t *testing.T) {
	not := []rune{0x2028, 0x2029, 0x7f}
	for r := range rune(0x20) {
		not = append(not, r, 0x80+r)
	}
	for _, source := range []string{"api", "otlp", "huginn"} {
		for _, c := range not {
			v := "a" + string(c) + "b"
			s := &Span{Facts: Facts{Trace: "tr", Span: "sp", Kind: "tool", Source: source, Name: v, At: now, Status: "ok", Session: v, Model: v,
				Provider: v, Tags: Pairs{"t": v}, ModelName: v, Meta: Pairs{"m": v}}}
			require.NoError(t, s.Validate("tnt_mine", now, 400))
			for _, got := range []string{s.Name, s.Session, s.Model, s.Provider, s.Tags["t"], s.ModelName, s.Meta["m"]} {
				require.Equal(t, "a b", got, "%s %U", source, c)
			}
		}
	}
	s := &Span{Facts: Facts{Trace: "tr", Span: "sp", Kind: "tool", Source: "api", Name: "\u00e9 \u65e5\u200d", At: now, Status: "ok"}}
	require.NoError(t, s.Validate("tnt_mine", now, 400))
	require.Equal(t, "\u00e9 \u65e5\u200d", s.Name)
}

// A record as deep or as odd as the queue lets through is refused and nothing else happens.
func TestSpan_Validate_AnyRecord(t *testing.T) {
	deep := strings.Repeat("[", 500_000) + strings.Repeat("]", 500_000)
	for _, data := range []string{"", "null", "[]", "1", `{"tags":` + deep + `}`, `{"tries":` + deep + `}`, `{"x":` + deep + `}`, deep} {
		require.Error(t, check([]byte(data)))
	}
}
