package chq

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// server keeps mutations as the trace store does: one that was sent runs for a number of questions, whether or not
// the sender heard the answer.
type server struct {
	running []string
	left    int
	sent    int
	failed  bool
}

func (s *server) ask() ([]string, bool, error) {
	if len(s.running) > 0 && s.left == 0 {
		s.running = nil
	}
	s.left = max(0, s.left-1)
	return s.running, s.failed, nil
}

func (s *server) send(mark string, takes int, answer error) func() error {
	return func() error {
		s.sent++
		s.running, s.left = []string{"DELETE WHERE '" + mark + "' != ''"}, takes
		return answer
	}
}

func goOn(context.Context) error { return nil }

func TestMutation_OutlastsTheReadLimit_WaitedFor(t *testing.T) {
	s, late := &server{}, errors.New("read: i/o timeout")
	require.NoError(t, settle(t.Context(), "saga:u:1", false, s.ask, s.send("saga:u:1", 50, late), goOn))
	require.Equal(t, 1, s.sent)
	require.Empty(t, s.running)
}

func TestMutation_StillRunningAfterARestart_NotSentAgain(t *testing.T) {
	s := &server{}
	ctx, stop := context.WithCancel(t.Context())
	err := settle(ctx, "saga:u:1", false, s.ask, s.send("saga:u:1", 5, nil), func(context.Context) error { stop(); return ctx.Err() })
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, settle(t.Context(), "saga:u:1", false, s.ask, s.send("saga:u:1", 5, nil), goOn))
	require.Equal(t, 1, s.sent)
}

func TestMutation_AnotherOfTheScope_WaitedForThenSent(t *testing.T) {
	s := &server{running: []string{"'saga:u:other'"}, left: 3}
	require.NoError(t, settle(t.Context(), "saga:u:1", false, s.ask, s.send("saga:u:1", 2, nil), goOn))
	require.Equal(t, 1, s.sent)
}

func TestMutation_Failed_IsAnErrorAndNotSentAgain(t *testing.T) {
	s := &server{running: []string{"'saga:u:1'"}, left: 100, failed: true}
	require.ErrorIs(t, settle(t.Context(), "saga:u:1", false, s.ask, s.send("saga:u:1", 2, nil), goOn), ErrMutation)
	require.Zero(t, s.sent)
}

// The text of a mutation stays far under what the server reads, however many ids there are.
func TestMutation_20000Ids_InBoundedStatements(t *testing.T) {
	list := make([]string, 20000)
	for i := range list {
		list[i] = fmt.Sprintf("%064d", i)
	}
	var commands []command
	for part := range slices.Chunk(list, chunk) {
		commands = append(commands, command{"DELETE", "sha IN (?)", []any{part}})
	}
	got := statements("media", "media", commands)
	require.Greater(t, len(got), 1)
	var sent []string
	for _, st := range got {
		n := len(st.text)
		for _, a := range st.args {
			for _, id := range a.([]string) {
				sent, n = append(sent, id), n+len(id)+4
			}
		}
		require.Less(t, n, mostText)
		require.Equal(t, strings.Count(st.text, "DELETE"), strings.Count(st.text, st.mark))
	}
	require.Equal(t, list, sent)
	require.Equal(t, got, statements("media", "media", commands), "a restart finds them again")
}

// One that was written down as sent and that the store has finished since is not sent again.
func TestMutation_FinishedWhileNobodyWaited_NotSentAgain(t *testing.T) {
	s := &server{}
	require.NoError(t, settle(t.Context(), "saga:u:1", true, s.ask, s.send("saga:u:1", 2, nil), goOn))
	require.Zero(t, s.sent)
}
