package query

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/stretchr/testify/require"
)

func TestShared_WaitingBytesAreBounded(t *testing.T) {
	var w waiting
	hold := func(name string, n int, want bool) func() {
		t.Helper()
		release, ok := w.hold(name, n)
		require.Equal(t, want, ok, "%s %d", name, n)
		return release
	}
	large := hold("a", waitingBytes+1, true) // alone among the large, whatever its size
	hold("b", largeAnswer+1, false)
	hold("b", 1, true)() // an ordinary answer is not stopped by it
	large()
	one := hold("a", waitingOfOne, true)
	hold("a", largeAnswer+1, false)
	two := hold("b", waitingOfOne, true)
	hold("c", largeAnswer+1, false) // the half of the large ones is full
	one()
	hold("c", waitingOfOne, true)
	two()

	// The others: one link holds little of their half, and the half has a bound.
	hold("two", 3<<20, true)()
	one, again := hold("two", 3<<20, true), hold("two", 3<<20, true) // two read one link
	one()
	again()
	first := hold("s", largeAnswer, true)
	second := hold("s", largeAnswer, true)
	hold("s", 1, false)
	defer second()
	for i := range waitingBytes/2/largeAnswer - 2 {
		hold(fmt.Sprint("s", i), largeAnswer, true)
	}
	hold("t", 1, false)
	first()
	hold("t", 1, true)
}

// Four links to very large traces that are read slowly hold their answers. An ordinary trace still opens.
func TestShared_SlowLargeAnswersStopNoOrdinaryOne(t *testing.T) {
	var w waiting
	held := 0
	for _, name := range []string{"a", "b", "c", "d"} {
		if _, ok := w.hold(name, waitingOfOne); ok {
			held++
		}
	}
	require.Equal(t, 2, held)
	_, ok := w.hold("e", 100<<10)
	require.True(t, ok)
}

func TestShared_TagsAndMetaGoWithTheContent(t *testing.T) {
	tree := &chq.Tree{Spans: []chq.Span{{Facts: domain.Facts{Tags: domain.Pairs{"a": "x"}, Meta: domain.Pairs{"b": "y"}}}}}
	for content, want := range map[bool]int{true: 1, false: 0} {
		shown := showShared(tree, store.Share{Content: content}).Spans[0]
		require.Len(t, shown.Tags, want)
		require.Len(t, shown.Meta, want)
	}
}

// stuck is an object that gives two bytes and then nothing.
type stuck struct {
	ctx context.Context
	n   int
}

func (s *stuck) Read(p []byte) (int, error) {
	if s.n++; s.n < 3 {
		time.Sleep(30 * time.Millisecond)
		return 1, nil
	}
	<-s.ctx.Done()
	return 0, s.ctx.Err()
}

func (*stuck) Close() error { return nil }

func TestMedia_ObjectStoreSilent_ReadingEnds(t *testing.T) {
	r := &watched{idle: 100 * time.Millisecond}
	ctx, stop := context.WithCancelCause(t.Context())
	r.silent = time.AfterFunc(r.idle, func() { stop(errStalled) })
	r.silent.Stop()
	r.ReadCloser = &stuck{ctx: ctx}
	// The time the caller takes between two reads does not count.
	time.Sleep(150 * time.Millisecond)
	w := httptest.NewRecorder()
	w.WriteHeader(http.StatusOK)
	n, err := io.Copy(w, r)
	require.EqualValues(t, 2, n)
	require.Error(t, err)
	require.ErrorIs(t, context.Cause(ctx), errStalled)
}
