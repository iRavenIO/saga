package domain

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLevel_Table(t *testing.T) {
	all := []string{"off", "facts", "content"}
	rank := map[string]int{"off": 0, "facts": 1, "content": 2}
	low := func(a, b string) string {
		if rank[a] < rank[b] {
			return a
		}
		return b
	}
	// Every base, every entry for the name and every header, "none" being no entry.
	values := []string{"", "off", "facts", "content", "Content", "all"}
	for _, base := range values {
		for _, entry := range append([]string{"none"}, values...) {
			for _, header := range values {
				per := map[string]string{"other": "content"}
				if entry != "none" {
					per["n"] = entry
				}
				_, known := rank[base]
				want := "facts"
				if known {
					want = base
				}
				if entry != "none" {
					v := entry
					if _, ok := rank[v]; !ok {
						v = "facts"
					}
					if !known {
						v = low(v, "facts")
					}
					want = v
				}
				if header != "" {
					h := header
					if _, ok := rank[h]; !ok {
						h = "facts"
					}
					want = low(want, h)
				}
				got := Level(base, per, "n", header)
				require.Equal(t, want, got, "base %q entry %q header %q", base, entry, header)
				require.Contains(t, all, got)
			}
		}
	}
	// A few said in words.
	require.Equal(t, "content", Level("facts", map[string]string{"n": "content"}, "n", ""))
	require.Equal(t, "facts", Level("content", nil, "n", "facts"), "a header lowers")
	require.Equal(t, "facts", Level("facts", nil, "n", "content"), "a header never raises")
	require.Equal(t, "off", Level("off", nil, "n", "content"))
	require.Equal(t, "facts", Level("", map[string]string{"n": "content"}, "n", ""))
}

func TestLevelNames_UnreadableListIsNotTrusted(t *testing.T) {
	got, ok := LevelNames([]string{"a=content", "b=c=facts"})
	require.True(t, ok)
	require.Equal(t, map[string]string{"a": "content", "b=c": "facts"}, got)
	for _, list := range [][]string{{"a"}, {"=content"}, {"a=content", "a=facts"}} {
		_, ok := LevelNames(list)
		require.False(t, ok, "%q", list)
	}
}

func TestReference_WellFormed(t *testing.T) {
	sha := strings.Repeat("a1", 32)
	got, typ, ok := Reference("odin-media://" + sha + "/image/png")
	require.True(t, ok)
	require.Equal(t, sha+" image/png", got+" "+typ)
	for _, ref := range []string{"", sha, "odin-media://" + sha, "odin-media://" + sha[1:] + "/image/png",
		"odin-media://" + strings.ToUpper(sha) + "/image/png", "odin-media://" + sha + "/text/html",
		"odin-media://../x/image/png", "odin-media://" + sha + "/image/png/more"} {
		_, _, ok := Reference(ref)
		require.False(t, ok, ref)
	}
	require.Equal(t, Strings{"input", "media:too_large"},
		CutNotes([]string{"input", "4111 1111", "media:too_large", "input", "output ", "media:a@b.test"}))
}
