package query

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
)

const (
	// Settle is how long after its end a window is judged. The spans of its calls have this time to reach the store.
	Settle = 2 * time.Minute
	// sentBy is how long after the end of a window its spans are sent at the latest. While one that was sent before
	// waits in the queue, the window may not be whole.
	sentBy = time.Minute
	// JudgeEvery is how often the worker looks whether anything is due.
	JudgeEvery = 10 * time.Second
	// leaseLife is how long one copy holds the work without a new claim, and leaseRest what must be left of it to begin
	// one more step. No step takes as long as leaseRest.
	leaseLife = 90 * time.Second
	leaseRest = 30 * time.Second
	// A round tells what is decided, then judges, then tells what came of it. Each has a time of its own, so that slow
	// rules keep nobody from hearing of an alert, and a slow queue keeps no rule from being judged.
	tellFor  = 10 * time.Second
	judgeFor = 40 * time.Second
	// mostReads is how often a round reads the rules, when what it read was overtaken while it judged.
	mostReads = 3
	// mostWait is the longest time for which a rule that fails is left alone. It is under domain.Unseen, so that one
	// failure does not end a run.
	mostWait = 8 * time.Minute
	// mostNews is how much is told in one round.
	mostNews = 200
)

// ruleStore is where the rules are. *store.AlertRules is one. now is the time of the trace store.
type ruleStore interface {
	List(ctx context.Context) ([]store.AlertRule, error)
	Claim(ctx context.Context, holder string, now time.Time, life time.Duration) (int64, bool, error)
	Release(ctx context.Context, holder string) error
	Save(ctx context.Context, fence int64, now time.Time, r store.AlertRule, next domain.AlertState, news, data string) (bool, error)
	Fail(ctx context.Context, fence int64, now time.Time, r store.AlertRule, fault string, next time.Time) error
	Untold(ctx context.Context) (bool, error)
	News(ctx context.Context, limit int) ([]store.AlertNews, error)
	Told(ctx context.Context, n store.AlertNews) error
}

// measurer reads the numbers, and what time it is where they are. *chq.Reader is one.
type measurer interface {
	Measure(ctx context.Context, rule domain.AlertRule, from, to time.Time) (*float64, error)
	Now(ctx context.Context) (time.Time, error)
}

// publisher sends a message under an id of ours, by which the queue and a receiver know a repeat. *queue.Conn is one.
type publisher interface {
	PublishAs(ctx context.Context, subject, id string, actor queue.Actor, data any) error
}

// Judge judges the alert rules and tells what came of it. Every copy of the query
// service has one, and one of them works at a time.
type Judge struct {
	Rules  ruleStore
	Traces measurer
	// Waiting says where the writer of spans stands in the queue.
	Waiting func(ctx context.Context) (queue.Waiting, error)
	Queue   publisher
	// Clock measures how long something takes. What time it is, the trace store says.
	Clock clock.Clock
	// Holder names this copy.
	Holder string

	// Judged and Failed count the judgements of this copy.
	Judged, Failed atomic.Int64
	// Late counts the rules for which a round had no time left, and Skipped the windows that were never judged.
	Late, Skipped atomic.Int64
	// ClockOff counts the rounds in which this copy did nothing because its clock is wrong, and NoTime those in which the
	// trace store did not say what time it is.
	ClockOff, NoTime atomic.Int64
	// late says that the last round had no time for every rule.
	late bool
	// offSaid and aheadSaid are when it was last said that the clock is wrong, and that a rule was judged ahead.
	offSaid, aheadSaid hourly
}

// newest is the end of the newest window that is judged at this time.
func newest(now time.Time) time.Time { return now.Truncate(time.Minute).Add(-Settle) }

// due gives the rules whose newest window was not judged yet, the one that waited longest first.
func (j *Judge) due(ctx context.Context, list []store.AlertRule, now time.Time) []store.AlertRule {
	to, ahead := newest(now), 0
	list = slices.DeleteFunc(slices.Clone(list), func(r store.AlertRule) bool {
		if r.Enabled && r.State.Judged.After(now.Add(domain.Skew)) {
			ahead++
		}
		// No wait is longer: one that is was written while the clock of the store was wrong.
		left := now.Before(r.NextAt) && !r.NextAt.After(now.Add(mostWait+domain.Skew))
		return !r.Enabled || !r.State.Judged.Before(to) || left
	})
	// Such a rule stands still, since its last window never goes back. It must not do so in silence.
	if ahead > 0 && j.aheadSaid.again(now) {
		logx.Event(ctx, "alert_rules.judged_ahead", logx.Count(ahead))
	}
	slices.SortStableFunc(list, func(a, b store.AlertRule) int { return a.State.Judged.Compare(b.State.Judged) })
	return list
}

// Round tells what waits to be told and judges the rules whose newest window was not judged yet.
func (j *Judge) Round(ctx context.Context) error {
	list, err := j.Rules.List(ctx)
	if err != nil {
		return err
	}
	// Without a rule and without news nobody asks what time it is, so an installation without a trace store is quiet.
	if !slices.ContainsFunc(list, func(r store.AlertRule) bool { return r.Enabled }) {
		if untold, err := j.Rules.Untold(ctx); err != nil || !untold {
			return err
		}
	}
	m, right, err := j.begin(ctx)
	if err != nil || !right {
		return err
	}
	if len(j.due(ctx, list, m.at)) == 0 {
		if untold, err := j.Rules.Untold(ctx); err != nil || !untold {
			return err
		}
	}
	fence, mine, err := j.Rules.Claim(ctx, j.Holder, m.now(), leaseLife)
	if err != nil || !mine {
		return err
	}
	// Past the end another copy may soon have the work, so nothing more is begun.
	end := m.at.Add(leaseLife - leaseRest)
	may := func(long time.Duration) func() bool {
		until := m.now().Add(long)
		return func() bool {
			now := m.now()
			return ctx.Err() == nil && now.Before(until) && now.Before(end)
		}
	}
	untold := j.tell(ctx, may(tellFor))
	unjudged := j.judge(ctx, fence, m, may(judgeFor))
	if untold == nil {
		untold = j.tell(ctx, may(tellFor))
	}
	return errors.Join(unjudged, untold)
}

// judge judges what is due. The rules are read here, after the claim: what was read before it may have been overtaken
// by the copy that had the work until then.
func (j *Judge) judge(ctx context.Context, fence int64, m moments, may func() bool) error {
	var whole, asked bool
	var behind error
	for range mostReads {
		list, err := j.Rules.List(ctx)
		if err != nil {
			return errors.Join(behind, err)
		}
		if list = j.due(ctx, list, m.at); len(list) == 0 {
			return behind
		}
		if !asked {
			// Asked before the first number: what was written after this answer can only make a window more whole.
			whole, behind = j.whole(ctx, newest(m.at))
			asked = true
		}
		if !whole {
			list = slices.DeleteFunc(list, func(r store.AlertRule) bool { return r.Measure != domain.ScoreAverage })
		}
		if len(list) == 0 {
			return behind
		}
		overtaken, err := j.each(ctx, fence, list, m, may)
		if err != nil || !overtaken {
			return errors.Join(behind, err)
		}
	}
	return behind
}

// each judges the rules one after the other. It ends at once, and says so, when a judgement was overtaken: another copy
// judged the rule, or somebody changed it, after it was read, or the lease is over.
func (j *Judge) each(ctx context.Context, fence int64, list []store.AlertRule, m moments, may func() bool) (overtaken bool, err error) {
	to := newest(m.at)
	for i, r := range list {
		if !may() {
			if ctx.Err() == nil {
				j.behind(ctx, len(list)-i)
			}
			return false, nil
		}
		value, err := j.Traces.Measure(ctx, r.AlertRule, to.Add(-time.Duration(r.Window)*time.Minute), to)
		if ctx.Err() != nil {
			return false, nil // stopped, which is no fault of the rule
		}
		if err != nil {
			fault := domain.TooMuchData
			if !chq.PastBound(err) {
				// Asked only whether it answers at all.
				if _, away := j.Traces.Now(ctx); away != nil {
					return false, away
				}
				fault = domain.Refused
			}
			j.Failed.Add(1)
			logx.Event(ctx, "alert_rule.not_judged", logx.ID(r.ID), logx.ErrorKind("trace_store"))
			now := m.now()
			wait := min(time.Minute<<min(r.Failures, 10), mostWait)
			if err := j.Rules.Fail(ctx, fence, now, r, fault, now.Add(wait)); err != nil {
				return false, err
			}
			continue
		}
		next, news := r.Judge(r.State, to, value)
		saved, err := j.Rules.Save(ctx, fence, m.now(), r, next, news, said(r, value))
		if err != nil {
			return false, err
		}
		if !saved {
			return true, nil
		}
		j.Judged.Add(1)
		j.Skipped.Add(next.Skipped - r.State.Skipped)
	}
	j.behind(ctx, 0)
	return false, nil
}

// behind counts the rules that a round had no time for. The log says it when it begins and when it is over.
func (j *Judge) behind(ctx context.Context, rules int) {
	j.Late.Add(int64(rules))
	if late := rules > 0; late != j.late {
		j.late = late
		if late {
			logx.Event(ctx, "alert_rules.behind", logx.Count(rules))
		} else {
			logx.Event(ctx, "alert_rules.behind_no_more")
		}
	}
}

// whole says whether every span of the calls that ended before to is stored: no message is left in the queue from the
// time in which they were sent. When that cannot be known, it is not so.
func (j *Judge) whole(ctx context.Context, to time.Time) (bool, error) {
	w, err := j.Waiting(ctx)
	if err != nil {
		return false, err
	}
	return w.Oldest.IsZero() || w.Oldest.After(to.Add(sentBy)), nil
}

// said is the data of an alert: the rule's id and numbers, and nothing that its maker wrote.
func said(r store.AlertRule, value *float64) string {
	data := map[string]any{"rule": r.ID, "threshold": r.Threshold}
	if value != nil {
		data["value"] = *value
	}
	if r.Measure == domain.CostPerHour {
		// Odin's mail shows these two as money.
		data["limit_credits"] = math.Round(r.Threshold)
		if value != nil {
			data["amount_credits"] = math.Round(*value)
		}
	}
	b, _ := json.Marshal(data) // a text and numbers that have an end
	return string(b)
}

// tell publishes what waits, in its order, and stops at the first that the queue does not take.
func (j *Judge) tell(ctx context.Context, may func() bool) error {
	if !may() {
		return nil
	}
	news, err := j.Rules.News(ctx, mostNews)
	if err != nil {
		return err
	}
	for _, n := range news {
		if !may() {
			return nil
		}
		subject, data := "odin.saga.alert_rule."+n.What, any(json.RawMessage(n.Data))
		if n.What == domain.Raised || n.What == domain.Cleared {
			subject = "odin.saga.alert." + n.What
			data = map[string]any{"key": "saga.rule." + n.Rule, "severity": n.Severity, "data": data}
		}
		// The id is that of the news, so a copy that stopped before it could note this sends no second message.
		if err := j.Queue.PublishAs(ctx, subject, n.ID, n.Actor, data); err != nil {
			return err
		}
		if err := j.Rules.Told(ctx, n); err != nil {
			return err
		}
	}
	return nil
}

// Run does a round at the start and at every tick, when the service is ready, until ctx ends. Then it gives the lease
// back, so that another copy goes on at once.
func (j *Judge) Run(ctx context.Context, ready func() bool, tick <-chan time.Time) {
	for ctx.Err() == nil {
		if ready() {
			if err := j.Round(ctx); err != nil && ctx.Err() == nil {
				logx.Event(ctx, "alert_rules.round_failed", logx.ErrorKind("store"))
			}
		}
		select {
		case <-ctx.Done():
		case <-tick:
		}
	}
	end, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := j.Rules.Release(end, j.Holder); err != nil {
		logx.Event(end, "alert_rules.lease_not_released", logx.ErrorKind("store"))
	}
}
