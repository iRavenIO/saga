// Package ledgertest has a ledger for tests: it keeps what it is told.
package ledgertest

import (
	"context"
	"sync"

	"github.com/iRavenIO/vor/send"
)

// Told is one act, with how it ended.
type Told struct {
	// Event is what was told before the act, and End what the act added.
	Event, End send.Event
	// Err is the error of the act.
	Err error
}

// Book is a ledger.Teller.
type Book struct {
	mu   sync.Mutex
	acts []Told
	// Refuse, when it is there, refuses each act before it is done.
	Refuse error
}

// Around keeps the act.
func (b *Book) Around(_ context.Context, e send.Event, do func(end *send.Event) error) error {
	if b.Refuse != nil {
		return b.Refuse
	}
	end := e
	err := do(&end)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.acts = append(b.acts, Told{e, end, err})
	return err
}

// After keeps the events.
func (b *Book) After(_ context.Context, events ...send.Event) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, e := range events {
		b.acts = append(b.acts, Told{Event: e, End: e})
	}
}

// Acts gives what was told.
func (b *Book) Acts() []Told {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]Told{}, b.acts...)
}
