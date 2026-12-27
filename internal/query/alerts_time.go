package query

import (
	"context"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/saga/internal/domain"
)

// moments is the time of one round. All of it is that of the trace store, which is one for every copy: a copy that went
// by its own clock would not believe the marks of the others, nor they its own.
type moments struct {
	// at is what the store said at the start, and asked what the clock of this copy said just before.
	at, asked time.Time
	clock     clock.Clock
}

// now is the time of the store now: what it said, and the time that passed here since. That is the longer of what the
// two clocks of a process say, since the one that measures stands still in a machine that is suspended.
func (m moments) now() time.Time {
	t := m.clock.Now()
	return m.at.Add(max(t.Sub(m.asked), t.Round(0).Sub(m.asked.Round(0)), 0))
}

// begin asks the store for its time. It is false when the clock of this copy differs from that by more than clocks may:
// then the copy does nothing in this round.
func (j *Judge) begin(ctx context.Context) (moments, bool, error) {
	m := moments{asked: j.Clock.Now(), clock: j.Clock}
	var err error
	if m.at, err = j.Traces.Now(ctx); err != nil {
		if ctx.Err() == nil {
			j.NoTime.Add(1)
		}
		return m, false, err
	}
	if m.at.Before(m.asked.Add(-domain.Skew)) || m.at.After(j.Clock.Now().Add(domain.Skew)) {
		j.ClockOff.Add(1)
		if j.offSaid.again(m.at) {
			logx.Event(ctx, "alert_rules.clock_off")
		}
		return m, false, nil
	}
	return m, true, nil
}

// hourly is when something was last said that is said once an hour.
type hourly struct{ last time.Time }

func (h *hourly) again(now time.Time) bool {
	if since := now.Sub(h.last); !h.last.IsZero() && since >= 0 && since < time.Hour {
		return false
	}
	h.last = now
	return true
}
