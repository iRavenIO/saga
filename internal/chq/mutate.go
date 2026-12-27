package chq

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

// A mutation can take longer than a connection waits for an answer. So it is sent without waiting, and the store is
// asked until it has done it. Its condition holds a mark, by which it is found again: after a restart and from another
// copy too, and one that still runs is never sent again.

// ErrMutation says that the store tried a change and failed. It goes on trying, and somebody has to look.
var ErrMutation = errors.New("chq: the trace store cannot finish a change")

// Denied says whether the trace store refused because its user has no right for it. No later try helps: somebody must give the right.
func Denied(err error) bool {
	var refused *clickhouse.Exception
	return errors.As(err, &refused) && refused.Code == 497 // ACCESS_DENIED
}

// pollEvery is how often a mutation that runs is asked for.
const pollEvery = 500 * time.Millisecond

// command is one change of a mutation: what it does, and to which rows.
type command struct {
	do, where string
	args      []any
}

// settle sends one mutation and returns when the store has done it. ask gives the mutations of the same scope that run,
// and whether one of them failed. mine is the mark of this one, and had says that the store has it already: then it is waited for and not sent.
func settle(ctx context.Context, mine string, had bool, ask func() (running []string, failed bool, err error), send func() error,
	wait func(context.Context) error) error {
	sent, seen := false, had
	var lost error
	for {
		running, failed, err := ask()
		switch {
		case err != nil:
			return errors.Join(lost, err)
		case failed:
			return ErrMutation
		case len(running) > 0:
			// The answer to the sending can be lost while the mutation runs.
			seen = seen || slices.ContainsFunc(running, func(c string) bool { return strings.Contains(c, mine) })
			if err := wait(ctx); err != nil {
				return err
			}
			continue
		case seen:
			return nil
		case sent:
			return lost
		}
		sent, lost = true, send()
	}
}

// mostText bounds the text of one mutation. The server reads no more than 256 KB of a query.
const mostText = 128 << 10

// statement is the text and the values of one mutation, and the mark it is found by.
type statement struct {
	mark, text string
	args       []any
}

// size is about how long a command is in the text that is sent.
func (c command) size() int {
	n := len(c.do) + len(c.where) + 64
	for _, a := range c.args {
		switch v := a.(type) {
		case []string:
			for _, s := range v {
				n += len(s) + 4
			}
		default:
			n += len(fmt.Sprint(v)) + 4
		}
	}
	return n
}

// statements puts the commands in order into as few mutations as their length allows. The same commands give the same
// statements with the same marks.
func statements(table, scope string, commands []command) []statement {
	var out []statement
	for len(commands) > 0 {
		n, size := 1, commands[0].size()
		for n < len(commands) && size+commands[n].size() <= mostText {
			size += commands[n].size()
			n++
		}
		sum := sha256.New()
		_, _ = fmt.Fprint(sum, table)
		for _, c := range commands[:n] {
			_, _ = fmt.Fprint(sum, c.do, c.where, c.args)
		}
		// scope is a checked id or a fixed word, so the mark can stand in the text.
		st := statement{mark: "saga:" + scope + ":" + hex.EncodeToString(sum.Sum(nil)[:8])}
		parts := make([]string, n)
		for i, c := range commands[:n] {
			parts[i] = c.do + " WHERE (" + c.where + ") AND '" + st.mark + "' != ''"
			st.args = append(st.args, c.args...)
		}
		st.text = "ALTER TABLE {saga}." + table + " " + strings.Join(parts, ", ")
		out, commands = append(out, st), commands[n:]
	}
	return out
}

// mutate changes one table for one scope, a user or the files, in mutations one after another. sent are the marks that
// a try before this one wrote down as sent. note, when there is one, writes a mark down: before it is sent, and again
// with done once the store has done it.
func (s Spans) mutate(ctx context.Context, table, scope string, commands []command, sent []string,
	note func(mark string, done bool) error) error {
	for _, st := range statements(table, scope, commands) {
		had := false
		switch {
		case slices.Contains(sent, st.mark):
			// Written down and maybe sent: the store says whether it has it, finished or not.
			got, err := s.texts(ctx, "SELECT mutation_id FROM system.mutations WHERE database = ? AND table = ? AND position(command, ?) > 0 LIMIT 1",
				Statement(s.In, "{saga}"), table, st.mark)
			if err != nil {
				return err
			}
			had = len(got) > 0
		case note != nil:
			if err := note(st.mark, false); err != nil {
				return err
			}
		}
		if err := s.change(ctx, table, scope, st, had); err != nil {
			return err
		}
		if note != nil {
			if err := note(st.mark, true); err != nil {
				return err
			}
		}
	}
	return nil
}

// change sends one mutation, unless the store had it already, and waits for it.
func (s Spans) change(ctx context.Context, table, scope string, st statement, had bool) error {
	of := "saga:" + scope + ":"
	ask := func() ([]string, bool, error) {
		rows, err := s.query(ctx, "SELECT command, latest_fail_reason != '' FROM system.mutations WHERE database = ?"+
			" AND table = ? AND is_done = 0 AND position(command, ?) > 0", Statement(s.In, "{saga}"), table, of)
		if err != nil {
			return nil, false, err
		}
		defer func() { _ = rows.Close() }()
		var running []string
		failed := false
		for rows.Next() {
			var text string
			var bad uint8
			if err := rows.Scan(&text, &bad); err != nil {
				return nil, false, err
			}
			running, failed = append(running, text), failed || bad != 0
		}
		return running, failed, rows.Err()
	}
	send := func() error {
		return s.exec(ctx, st.text, st.args...)
	}
	wait := func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollEvery):
			return nil
		}
	}
	return settle(ctx, st.mark, had, ask, send, wait)
}
