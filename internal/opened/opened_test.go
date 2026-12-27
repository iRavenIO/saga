package opened

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/chq"
)

func record() (*Record, *testkit.FakeQueue, *testkit.FakeClock) {
	clock := testkit.Clock(time.Now())
	q := testkit.Queue("t", clock)
	return &Record{Events: q, Clock: clock, Whose: func(_ context.Context, traces []string) (map[string]chq.Whose, error) {
		all := map[string]chq.Whose{"theirs": {User: "usr_b", Keys: []string{"key_1"}}, "mine": {User: "usr_a", Keys: []string{"key_a"}},
			"server": {Keys: []string{"key_s"}}}
		return all, nil
	}}, q, clock
}

var person = credential.Caller{Kind: credential.User, User: "usr_a"}

func TestOpened_AnotherOnce_OwnNever(t *testing.T) {
	r, q, clock := record()
	for range 3 {
		r.Open(t.Context(), person, "theirs", "mine")
	}
	if got := len(q.Sent(Subject)); got != 1 {
		t.Fatal("events:", got)
	}
	clock.Add(once)
	r.Open(t.Context(), person, "theirs")
	r.Open(t.Context(), credential.Caller{Kind: credential.Key, Key: "key_1"}, "theirs")
	r.Open(t.Context(), credential.Caller{Kind: credential.Key, Key: "key_s"}, "server")
	r.Open(t.Context(), credential.Caller{Kind: credential.Anonymous}, "theirs")
	r.Open(t.Context(), person, "server")
	// theirs: again after the time, and by a key; server: by a person. The key's own trace and nobody make none.
	if got := len(q.Sent(Subject)); got != 4 {
		t.Fatal("events:", got)
	}
}

func TestOpened_QueueAway_CountedAndTriedAgain(t *testing.T) {
	r, q, _ := record()
	q.SetDown(true)
	r.Open(t.Context(), person, "theirs", "server")
	if r.Missed.Load() != 2 {
		t.Fatal("missed:", r.Missed.Load())
	}
	q.SetDown(false)
	r.Open(t.Context(), person, "theirs", "server")
	if got := len(q.Sent(Subject)); got != 2 {
		t.Fatal("events:", got)
	}
}

func TestOpened_MemoryIsBounded(t *testing.T) {
	r, _, _ := record()
	for i := range most + 100 {
		r.fresh(strconv.Itoa(i))
	}
	if len(r.seen) > most {
		t.Fatal(len(r.seen))
	}
}

func TestOpened_File(t *testing.T) {
	r, q, _ := record()
	shows := func(list ...string) func(context.Context) ([]string, error) {
		return func(context.Context) ([]string, error) { return list, nil }
	}
	r.File(t.Context(), person, "a", shows("theirs", "mine"))
	r.File(t.Context(), person, "b", func(context.Context) ([]string, error) { return nil, errors.New("down") })
	if len(q.Sent(Subject)) != 0 || r.Missed.Load() != 1 {
		t.Fatal("a file of one's own is recorded, or one that cannot be is not counted")
	}
	r.File(t.Context(), person, "b", shows("theirs"))
	if len(q.Sent(Subject)) != 1 {
		t.Fatal("not tried again")
	}
}

func TestOpened_FactsSayNothing(t *testing.T) {
	empty := ""
	quote := "q"
	for name, c := range map[string]struct {
		tree chq.Tree
		said bool
	}{
		"facts":   {chq.Tree{Spans: []chq.Span{{}}}, false},
		"ended":   {chq.Tree{Spans: []chq.Span{{Content: &chq.Content{}}}, Scores: []chq.Score{{Comment: &empty}}}, false},
		"input":   {chq.Tree{Spans: []chq.Span{{Content: &chq.Content{Input: "x"}}}}, true},
		"comment": {chq.Tree{Scores: []chq.Score{{Comment: &quote}}}, true},
	} {
		if c.tree.Said() != c.said {
			t.Error(name)
		}
	}
}
