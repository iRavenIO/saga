// Package ledger tells Vör, the ledger of the installation, of what Saga did. It sends ids and numbers, and never a name that
// somebody wrote and never a text.
package ledger

import (
	"context"
	"errors"

	"github.com/iRavenIO/aviary/go/record"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/vor/send"
	"github.com/iRavenIO/vor/tell"
)

// JudgeChanged is the act that a judge, or a prompt, became another one.
const JudgeChanged = "judge.changed"

// Teller is what the package needs of tell.Teller.
type Teller interface {
	Around(ctx context.Context, e send.Event, do func(end *send.Event) error) error
}

// Ledger builds the events. Without a Teller it tells nobody.
type Ledger struct {
	Teller Teller
	// Installation is the id of the tenant: it vouches for whoever an event names.
	Installation string
}

// JudgeChanged changes a judge between two records. change is `made`, `changed` or `removed`. act gives the version that came of it.
func (l Ledger) JudgeChanged(ctx context.Context, id, change string, act func() (int64, error)) error {
	return l.around(ctx, "judge", id, change, act)
}

// PromptChanged changes a prompt between two records. change is `version` for a new version, and `label_set` or `label_removed` when
// a label of it points elsewhere: programs ask for a prompt by its label.
func (l Ledger) PromptChanged(ctx context.Context, id, change string, act func() (int64, error)) error {
	return l.around(ctx, "prompt", id, change, act)
}

// around does an act between its two records. Only an error that refuses the act is its end: after another one, and after
// store_unavailable, nobody knows whether the store has written.
func (l Ledger) around(ctx context.Context, kind, id, change string, act func() (int64, error)) error {
	if l.Teller == nil {
		_, err := act()
		return err
	}
	how := record.Field("change", record.TextValue(change))
	return l.Teller.Around(ctx, send.Event{Action: JudgeChanged, Actor: l.by(ctx), Targets: []record.Target{{Type: kind, ID: id}},
		Attrs: record.ObjectValue(how)}, func(end *send.Event) error {
		version, err := act()
		if err == nil {
			if version > 0 {
				end.Attrs = record.ObjectValue(how, record.Field("version", record.WholeValue(version)))
			}
			return nil
		}
		if errors.As(err, new(*errs.Error)) && !errs.Is(err, "store_unavailable") {
			return err
		}
		return tell.Unsure(err)
	})
}

// by names who acts in this request.
func (l Ledger) by(ctx context.Context) *record.Actor {
	a := &record.Actor{Kind: "system", VouchedBy: "odin", VoucherID: l.Installation}
	switch c := credential.From(ctx); {
	case c.Kind == credential.Key && c.Key != "":
		a.Kind, a.ID = "key", c.Key
	case c.User != "":
		a.Kind, a.ID = "person", c.User
	}
	return a
}
