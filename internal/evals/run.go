package evals

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/ingest"
	"github.com/iRavenIO/saga/internal/store"
)

// What the row of an item says when it came to nothing.
const (
	variableMissing = "prompt_variable_missing"
	inputUnreadable = "input_unreadable"
	callFailed      = "call_failed"
	noAnswer        = "no_answer"
	// unfinished is in the row that is written before the call. It stays when the run ends before the answer is written: the
	// call may be paid, so only a person who continues the experiment has it made again.
	unfinished = "unfinished"
)

// Why an experiment failed.
const (
	reasonKey  = "evals_key_missing"
	reasonPart = "part_missing"
	reasonRow  = "row_not_written"
)

// rowTries is how often a row is sent to a store that does not take it. The waits between double.
const rowTries = 5

// countEvery is after how many items the progress is written.
const countEvery = 10

// errEnded says that an experiment is no longer to run.
var errEnded = errors.New("evals: the experiment does not run any more")

// errOff says that Huginn was switched off. The experiment waits until it is on again.
var errOff = errors.New("evals: Huginn is not part of the installation")

// errRow says that the trace store does not take the rows of an experiment.
var errRow = errors.New("evals: a row of the experiment was not written")

// errGroups says that items of the dataset have no group yet.
var errGroups = errors.New("evals: items of the dataset have no group yet")

type judging struct {
	store.Judge
	config store.ScoreConfig
}

// rowStore is what a run writes its rows to. chq.Spans is one.
type rowStore interface {
	AddRow(ctx context.Context, tenant string, v chq.ExperimentRow) error
	DropExperiment(ctx context.Context, tenant, id string) error
}

// running is one run of an experiment.
type running struct {
	h      *Handlers
	e      store.Experiment
	kind   string
	prompt string
	pick   chq.Pick
	judges []judging
	spans  rowStore
	// has stands for the question whether an item is still there, in a test.
	has   func(context.Context, string) (bool, error)
	begun map[string]chq.ExperimentRow

	mu                 sync.Mutex
	total, done, fails int64
	skipped            int64
	// why is the first thing that ended the run.
	why error
}

// RunExperiment calls the target for each item that has no row yet, and when a person had it begin or continue also for
// those whose row has an error. That a model gave no answer is what the target came to, and is not tried again. It is called again after the copy died, and goes on where the rows end.
func (h *Handlers) RunExperiment(ctx context.Context, id string) error {
	if on, err := h.On(ctx); err != nil || !on {
		return err
	}
	e, err := h.Experiments.Get(ctx, id)
	if err != nil {
		return err
	}
	// An item without a group would fall into some part, also into the wrong one. The experiment stays as it is until a later
	// look finds the groups filled in.
	if left, err := h.Traces.Ungrouped(ctx, e.Dataset, e.DatasetVersion); err != nil || left > 0 {
		return cmp.Or(err, errGroups)
	}
	asked := e.State == store.Queued
	if ok, err := h.Experiments.Turn(ctx, id, store.Running, store.Queued, store.Running); err != nil || !ok {
		return err
	}
	x := &running{h: h, e: e, pick: chq.Pick{In: e.Parts, Out: e.Leaves}}
	if err := x.prepare(ctx); err != nil {
		switch {
		case errors.Is(err, store.ErrNone):
			return h.Experiments.Fail(ctx, id, reasonPart)
		case errs.Is(err, "evals_key_missing"):
			return h.Experiments.Fail(ctx, id, reasonKey)
		}
		return err
	}
	if x.begun, err = h.Traces.ItemsBegun(ctx, id); err != nil {
		return err
	}
	stays := func(item string) bool {
		row, there := x.begun[item]
		return there && (row.Error == "" || row.Error == noAnswer || !asked)
	}
	for item, row := range x.begun {
		if stays(item) {
			x.done++
			if row.Error != "" {
				x.fails++
			}
		}
	}
	if x.total, _, err = h.Traces.CountItems(ctx, e.Dataset, e.DatasetVersion, x.pick); err != nil {
		return err
	}
	if err := h.Experiments.Count(ctx, id, x.total, x.done, x.fails, 0); err != nil {
		return err
	}

	places := make(chan struct{}, max(h.Parallel(), 1))
	var all sync.WaitGroup
	err = h.eachItem(ctx, e.Dataset, e.DatasetVersion, x.pick, func(i chq.Item) error {
		if stays(i.ID) {
			return nil
		}
		// An older copy that removes an item meanwhile writes it again without its group.
		if !x.pick.Has(e.Dataset, i.Group) {
			return errGroups
		}
		if x.skips(i) {
			x.mu.Lock()
			x.total--
			x.skipped++
			x.mu.Unlock()
			return nil
		}
		select {
		case places <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		if err := x.goesOn(ctx); err != nil {
			<-places
			return err
		}
		all.Go(func() {
			defer func() { <-places }()
			x.item(ctx, i)
		})
		return nil
	})
	all.Wait()
	// The copy may be stopping. What was reached is written all the same.
	end, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	return x.finish(end, ctx.Err() != nil, err)
}

// prepare reads what every call needs.
func (x *running) prepare(ctx context.Context) error {
	h := x.h
	if err := h.Huginn.HasKey(ctx); err != nil {
		return err
	}
	if p := x.e.Target.Prompt; p != nil {
		found, err := h.Prompts.Get(ctx, p.Name)
		if err != nil {
			return err
		}
		v, err := h.Prompts.Version(ctx, found.ID, p.Version)
		if err != nil {
			return err
		}
		x.kind, x.prompt = found.Kind, v.Body
	}
	for _, id := range x.e.Judges {
		j, err := h.Judges.Get(ctx, id)
		if errors.Is(err, store.ErrNone) {
			continue // removed since: the others go on
		}
		if err != nil {
			return err
		}
		c, err := h.Configs.Get(ctx, j.Config)
		if err != nil {
			return err
		}
		x.judges = append(x.judges, judging{j, c})
	}
	for _, c := range x.e.Checks {
		config, err := h.Configs.Get(ctx, c.Config)
		if err != nil {
			return err
		}
		if config.Type != domain.ScoreBoolean {
			return store.ErrNone // it was changed before it had a score
		}
	}
	var err error
	x.spans, err = h.Write(ctx)
	return err
}

// goesOn tells whether the next item is to be begun: nothing ended the run, and nobody stopped it.
func (x *running) goesOn(ctx context.Context) error {
	x.mu.Lock()
	why := x.why
	x.mu.Unlock()
	if why != nil {
		return why
	}
	if on, err := x.h.On(ctx); err != nil {
		return err
	} else if !on {
		return errOff
	}
	e, err := x.h.Experiments.Get(ctx, x.e.ID)
	if err != nil {
		return err
	}
	if e.State != store.Running {
		return errEnded
	}
	return nil
}

func (x *running) end(why error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.why == nil {
		x.why = why
	}
}

// write sends a row to the trace store until it takes it, and ends the run when it does not. A row that is sent twice is one.
// An item that was removed meanwhile, for a deleted user, leaves no output in the row. The row keeps the call, by
// which the removal finds what was kept of it.
func (x *running) write(ctx context.Context, row chq.ExperimentRow) bool {
	wait := cmp.Or(x.h.RowWait, time.Second)
	for try := 1; ; try++ {
		// The copy may be stopping. What is paid for is written all the same, once.
		one, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		var err error
		if row.Output != "" {
			var there bool
			if there, err = x.kept(one, row.Item); err == nil && !there {
				row.Output = ""
			}
		}
		if err == nil {
			err = x.spans.AddRow(one, x.h.Tenant, row)
		}
		cancel()
		if err == nil {
			return true
		}
		if try == rowTries {
			x.end(errRow)
			return false
		}
		select {
		case <-ctx.Done():
			x.end(ctx.Err())
			return false
		case <-time.After(wait):
			wait *= 2
		}
	}
}

// kept tells whether the store still has the item.
func (x *running) kept(ctx context.Context, item string) (bool, error) {
	if x.has != nil {
		return x.has(ctx, item)
	}
	return x.h.Traces.StillKept(ctx, item)
}

// item makes the row of one item. It is written before the first call, so that a store that takes no rows costs nothing and
// no copy makes a call again. The judges come before the answer is in the row: when the ceiling is reached between them, the
// item is unfinished, and is done whole when somebody continues the experiment.
func (x *running) item(ctx context.Context, i chq.Item) {
	row := chq.ExperimentRow{Experiment: x.e.ID, Item: i.ID, At: x.h.Clock.Now().UTC()}
	// The later row is the one that counts, whatever the clocks of the copies say.
	if before, there := x.begun[i.ID]; there && !row.At.After(before.At) {
		row.At = before.At.Add(time.Millisecond)
	}
	body, wrong := x.request(i)
	row.Error = wrong
	if wrong == "" {
		row.Error = unfinished
		if !x.write(ctx, row) {
			return
		}
		row.Error, row.At = "", row.At.Add(time.Millisecond)
		c := call{Purpose: "experiment", Model: x.e.Target.Model, Provider: x.e.Target.Provider, Body: body}
		if p := x.e.Target.Prompt; p != nil {
			c.Prompt = p.Name + "@" + number(p.Version)
		}
		answer, err := x.h.Huginn.Call(ctx, c)
		row.Trace, row.Ms = answer.Call, answer.Ms
		var ceiling *Ceiling
		switch {
		case err != nil && (ctx.Err() != nil || errors.As(err, &ceiling) || errs.Is(err, "evals_key_missing")):
			x.end(err)
			return
		case err != nil:
			row.Error = callFailed
		default:
			// Nobody runs the tool, so a call of one is no answer to the system text that is tried.
			if x.e.Target.System != "" && callsTool(answer.Body) {
				row.Error = noAnswer
			} else if row.Output, err = replyText(answer.Body); err != nil {
				row.Error = noAnswer
			}
		}
	}
	if row.Error == "" && domain.ValidID(row.Trace) {
		for _, c := range x.e.Checks {
			holds, there := holdsExpected(row.Output, answerOf(i.Expected))
			if !there {
				continue
			}
			if _, err := x.h.Give(ctx, ingest.By{Source: "check", Author: c.Kind},
				[]ingest.Given{{Trace: row.Trace, Config: c.Config, Value: json.RawMessage(strconv.FormatBool(holds))}}); err != nil {
				if ctx.Err() != nil {
					x.end(err)
					return
				}
				x.h.Unjudged.Add(1) // the row is without this score
			}
		}
		for _, j := range x.judges {
			v, err := x.h.try(ctx, j.Judge, j.config, subject{Trace: row.Trace, Item: i.ID}, i.Input, row.Output, answerOf(i.Expected))
			if err == nil {
				err = x.h.judged(ctx, j.Judge, row.Trace, "", v)
			}
			var ceiling *Ceiling
			if err != nil && (ctx.Err() != nil || errors.As(err, &ceiling) || errs.Is(err, "evals_key_missing")) {
				x.end(err)
				return
			}
			if err != nil {
				x.h.Unjudged.Add(1) // the row is without this score
				x.h.noteForm(ctx, j.Judge, err)
			}
		}
	}
	if !x.write(ctx, row) {
		return
	}
	x.mu.Lock()
	x.done++
	if row.Error != "" {
		x.fails++
	}
	tell, total, done, fails, skipped := x.done%countEvery == 0, x.total, x.done, x.fails, x.skipped
	x.mu.Unlock()
	if tell {
		_ = x.h.Experiments.Count(ctx, x.e.ID, total, done, fails, skipped)
	}
}

// holdsExpected tells whether an answer holds the expected text, whatever its case and white space. there is false when nothing is
// expected.
func holdsExpected(answer, expected string) (holds, there bool) {
	expected = domain.Fold(expected)
	return expected != "" && strings.Contains(domain.Fold(answer), expected), expected != ""
}

// request makes the body of the call for an item, or says why there is none.
func (x *running) request(i chq.Item) (body map[string]any, wrong string) {
	body = map[string]any{}
	if x.e.Target.Prompt != nil {
		var values map[string]json.RawMessage
		if json.Unmarshal([]byte(i.Input), &values) != nil {
			return nil, inputUnreadable
		}
		messages, ok := domain.FillPrompt(x.kind, x.prompt, values)
		if !ok {
			return nil, variableMissing
		}
		body["messages"] = messages
	} else if whole, messages, ok := chatOf(i.Input); ok {
		for name, value := range whole {
			body[name] = value
		}
		// One answer is read, whole.
		for _, name := range []string{"stream", "stream_options", "n"} {
			delete(body, name)
		}
		if t := x.e.Target; t.System != "" {
			body["messages"] = withSystem(t.System, turns(messages))
			// The body of a chat door that has the system text beside the messages.
			delete(body, "system")
			if !t.KeepTools {
				for _, name := range toolFields {
					delete(body, name)
				}
			}
		}
	} else if text := shown(i.Input); text[0] == '"' {
		body["messages"] = []domain.Message{{Role: "user", Content: i.Input}}
		if x.e.Target.System != "" {
			body["messages"] = []domain.Message{{Role: "system", Content: x.e.Target.System}, {Role: "user", Content: i.Input}}
		}
	} else {
		return nil, inputUnreadable
	}
	body["model"] = x.e.Target.Name
	if x.e.Target.Model != "" {
		body["model"] = x.e.Target.Model
	}
	if v := x.e.Settings.Temperature; v != nil {
		body["temperature"] = *v
	}
	if v := x.e.Settings.MaxTokens; v != nil {
		body["max_tokens"] = *v
	}
	return body, ""
}

// finish writes how far the run came and what state the experiment is in now.
func (x *running) finish(ctx context.Context, stopping bool, err error) error {
	id := x.e.ID
	if x.why != nil {
		err = x.why
	}
	if errors.Is(err, store.ErrNone) {
		// It was removed while it ran. Rows that came after that go too.
		return x.spans.DropExperiment(ctx, x.h.Tenant, id)
	}
	if err := x.h.Experiments.Count(ctx, id, x.total, x.done, x.fails, x.skipped); err != nil {
		return err
	}
	var ceiling *Ceiling
	switch {
	case errors.As(err, &ceiling):
		if _, err := x.h.Experiments.Turn(ctx, id, store.Stopped, store.Running); err != nil {
			return err
		}
		return x.h.overBudget(ctx, ceiling)
	case errs.Is(err, "evals_key_missing"):
		return x.h.Experiments.Fail(ctx, id, reasonKey)
	case errors.Is(err, errRow):
		return x.h.Experiments.Fail(ctx, id, reasonRow)
	case errors.Is(err, errEnded):
		return nil
	case stopping || err != nil:
		return err // it still runs, and the next look goes on with it
	}
	ok, err := x.h.Experiments.Turn(ctx, id, store.Finished, store.Running)
	if err != nil || !ok {
		return err
	}
	return x.h.Events.Publish(ctx, "odin.saga.experiment.finished", queue.Actor{}, map[string]any{"experiment": id, "total": x.total, "failed": x.fails})
}
