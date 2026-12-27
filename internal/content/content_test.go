package content

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
)

// Made-up values.
const (
	card  = "4111 1111 1111 1111"
	iban  = "GB82 WEST 1234 5698 7654 32"
	email = "ada.lovelace@example.test"
)

func compile(t *testing.T, masks ...Mask) Masks {
	t.Helper()
	m, err := Compile(masks)
	require.NoError(t, err)
	return m
}

func all(t *testing.T) Masks {
	return compile(t, Mask{Detector: "card"}, Mask{Detector: "iban"}, Mask{Detector: "email"})
}

func TestCut_AtRuneBoundary_NamesSide(t *testing.T) {
	out, cut := Masks{}.whole(strings.Repeat("a", 9)+"é"+"b", 10, false)
	require.Equal(t, strings.Repeat("a", 9), out)
	require.True(t, cut)
	out, cut = Masks{}.whole("short", 10, false)
	require.Equal(t, "short", out)
	require.False(t, cut)
	out, cut = Masks{}.whole("0123456789", 10, false)
	require.Equal(t, "0123456789", out)
	require.False(t, cut)
}

// Each value lies over the limit, at every place where the limit can fall in it, and no part of it is kept.
func TestCut_Edge_NoHalfOfAValue(t *testing.T) {
	const limit = 1000
	for name, value := range map[string]string{"card": card, "iban": iban, "email": email} {
		for over := 1; over < len(value); over++ {
			text := strings.Repeat("x", limit-over-1) + " " + value + " " + strings.Repeat("y ", Margin)
			out, cut := all(t).whole(text, limit, false)
			require.True(t, cut)
			require.LessOrEqual(t, len(out), limit)
			require.NotContains(t, out, value[:min(over, 4)], "%s with %d bytes before the limit", name, over)
			require.NotRegexp(t, `\[[a-z_]*$`, out, "half a placeholder is not kept")
		}
	}
}

func TestCut_Edge_Rune(t *testing.T) {
	for over := range 4 {
		text := strings.Repeat("x", 100-over) + strings.Repeat("\U0001F600", Margin)
		out, cut := all(t).whole(text, 100, false)
		require.True(t, cut)
		require.True(t, utf8.ValidString(out))
		require.LessOrEqual(t, len(out), 100)
	}
}

// Masks shorten the text, so that the end of what they saw moves to before the limit. A value that was broken
// at that end was not judged and must not come with it.
func TestCut_TextThatShrinks_DropsWhatWasNotJudged(t *testing.T) {
	const limit = 16 << 10
	long := "a" + strings.Repeat("b", 200) + "@example.test "
	for name, value := range map[string]string{"card": card, "iban": iban, "email": email} {
		for _, have := range []int{8, 12, len(value) - 1} {
			head := strings.Repeat(long, (limit+Margin)/len(long))
			head += strings.Repeat(".", limit+Margin-len(head)-have-1) + " "
			text := head + value + strings.Repeat(" tail", 100)
			out, cut := all(t).whole(text, limit, false)
			require.True(t, cut)
			require.Less(t, len(out), limit/2, "the text did shrink")
			require.NotContains(t, out, value[:8], "%s broken after %d bytes", name, have)
			require.Contains(t, out, "[email]")
		}
	}
}

// The sender cut the text before it came.
func TestCut_AlreadyCutBySender_TailDropped(t *testing.T) {
	text := strings.Repeat("x ", 4000) + card[:14]
	out, cut := all(t).whole(text, 1<<20, true)
	require.True(t, cut)
	require.Len(t, out, len(text)-Margin)
	out, _ = all(t).whole("pay "+card[:14], 1<<20, true)
	require.Empty(t, out)
}

func TestMask_EveryDetector_InputAndOutput(t *testing.T) {
	for _, c := range []struct{ detector, config, value string }{
		{"email", "", email}, {"phone", "", "+44 20 7946 0958"}, {"card", "", card}, {"iban", "", iban},
		{"ip_address", "", "203.0.113.77"}, {"words", `{"words":["zanzibar"]}`, "Zanzibar"},
		{"regex", `{"patterns":["EMP-[0-9]{6}"]}`, "EMP-004211"}, {"max_chars", `{"max":6}`, "and the rest of it"},
	} {
		t.Run(c.detector, func(t *testing.T) {
			m := compile(t, Mask{Detector: c.detector, Config: []byte(c.config)})
			for _, side := range []string{`{"q":"hello ` + c.value + `"}`, "answer: " + c.value + " done"} {
				out, _ := m.whole(side, 1<<20, false)
				require.NotContains(t, out, c.value)
				require.Contains(t, out, "["+c.detector+"]")
			}
		})
	}
}

func TestMask_Order(t *testing.T) {
	words := Mask{Detector: "words", Config: []byte(`{"words":["example"]}`)}
	mail := Mask{Detector: "email"}
	out, _ := compile(t, mail, words).whole("to "+email+" now", 100, false)
	require.Equal(t, "to [email] now", out)
	out, _ = compile(t, words, mail).whole("to "+email+" now", 100, false)
	require.NotEqual(t, "to [email] now", out)
	require.Contains(t, out, "[words]")
}

func TestCompile_RefusalHoldsNothingOfTheConfig(t *testing.T) {
	_, err := Compile([]Mask{{Detector: "regex", Config: []byte(`{"patterns":["secretpattern("]}`)}})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "secretpattern")
}
