package evals

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
)

const (
	// Every is how often the work of a minute is begun, and LookEvery how often experiments are looked for.
	Every     = time.Minute
	LookEvery = 5 * time.Second
	// lockLife is how long the lock of a copy that died keeps the others away.
	lockLife = 2 * time.Minute
	// runsAtOnce is how many experiments one copy runs at once.
	runsAtOnce = 4
)

// work is what this copy does now.
type work struct {
	mu   sync.Mutex
	all  sync.WaitGroup
	runs int
}

// alone does something that one copy is to do at a time, and nothing when another does it. The lock saves work and money
// only: whatever is done under it can be done twice without harm. When the lock is lost, the work ends.
func (h *Handlers) alone(ctx context.Context, name string, do func(ctx context.Context)) error {
	key, mine := cache.Key("saga", "lock", name), ids.New("cpy")
	got, err := h.Cache.SetNX(ctx, key, mine, lockLife)
	if err != nil || !got {
		return err
	}
	ctx, stop := context.WithCancel(ctx)
	kept := make(chan struct{})
	go func() {
		defer close(kept)
		tick := time.NewTicker(lockLife / 4)
		defer tick.Stop()
		for last := time.Now(); ; {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			holder, _, err := h.Cache.Get(ctx, key)
			switch {
			case err == nil && holder == mine:
				if h.Cache.Expire(ctx, key, lockLife) == nil {
					last = time.Now()
				}
			// A cache that does not answer for a moment ends nothing while the lock still lasts.
			case err == nil || time.Since(last) > lockLife/2:
				stop()
				return
			}
		}
	}()
	do(ctx)
	stop()
	<-kept
	// A short wait of its own: the copy may be stopping.
	end, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if holder, _, err := h.Cache.Get(end, key); err == nil && holder == mine {
		return h.Cache.Del(end, key)
	}
	return nil
}

// failed says in the log that some work was not done. What the error says stays out: it can hold values.
func failed(ctx context.Context, what logx.Word, err error) {
	if err != nil && ctx.Err() == nil {
		logx.Event(ctx, "evals.not_done", logx.ErrorKind(what))
	}
}

// Run does the work of the service until ctx ends, and then waits for what it began.
func (h *Handlers) Run(ctx context.Context, ready func() bool) {
	minute, look := time.NewTicker(Every), time.NewTicker(LookEvery)
	defer minute.Stop()
	defer look.Stop()
	defer h.work.all.Wait()
	began := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-minute.C:
			if ready() {
				h.Minute(ctx)
			}
		case <-look.C:
			if ready() {
				if !began {
					began = true
					h.begin(ctx, "item_groups", "item_groups", h.FillGroups)
				}
				failed(ctx, "experiments", h.Look(ctx))
			}
		}
	}
}

// begin does something beside the rest, and nothing when another copy does it.
func (h *Handlers) begin(ctx context.Context, name string, what logx.Word, do func(context.Context) error) {
	h.work.all.Go(func() {
		failed(ctx, what, h.alone(ctx, name, func(ctx context.Context) { failed(ctx, what, do(ctx)) }))
	})
}

// Minute begins what is done each minute. What still runs from the minute before is not begun again: its lock is taken.
func (h *Handlers) Minute(ctx context.Context) {
	one := func(name string, what logx.Word, do func(context.Context) error) { h.begin(ctx, name, what, do) }
	one("prompts", "prompts", h.PublishPrompts)
	one("review_queues", "review_queues", h.FillQueues)
	one("item_groups", "item_groups", h.FillGroups)
	one("budget", "budget", h.budgetAgain)
	on, err := h.On(ctx)
	if err != nil || !on {
		failed(ctx, "judges", err)
		return
	}
	list, err := h.Judges.List(ctx)
	failed(ctx, "judges", err)
	for _, j := range list {
		if j.Enabled {
			one("judge:"+j.ID, "judge", func(ctx context.Context) error {
				// As it is now that the lock is held.
				now, err := h.Judges.Get(ctx, j.ID)
				if err != nil {
					return err
				}
				return h.JudgeRound(ctx, now)
			})
		}
	}
}

// Look begins the experiments that wait, and those whose copy died, as many as this copy may run.
func (h *Handlers) Look(ctx context.Context) error {
	if on, err := h.On(ctx); err != nil || !on {
		return err
	}
	list, err := h.Experiments.ToRun(ctx)
	if err != nil {
		return err
	}
	for _, e := range list {
		h.work.mu.Lock()
		room := h.work.runs < runsAtOnce
		if room {
			h.work.runs++
		}
		h.work.mu.Unlock()
		if !room {
			return nil
		}
		h.work.all.Go(func() {
			defer func() {
				h.work.mu.Lock()
				h.work.runs--
				h.work.mu.Unlock()
			}()
			failed(ctx, "experiment", h.alone(ctx, "exp:"+e.ID, func(ctx context.Context) { failed(ctx, "experiment", h.RunExperiment(ctx, e.ID)) }))
		})
	}
	return nil
}

const budgetAlert = "saga.evals.budget"

func budgetKey() string { return cache.Key("saga", "evals", "budget") }

func (h *Handlers) alert(ctx context.Context, what string, data map[string]any) error {
	return h.Events.Publish(ctx, "odin.saga.alert."+what, queue.Actor{}, map[string]any{"key": budgetAlert, "severity": "warning", "data": data})
}

// overBudget raises the alert that the ceiling of the key is reached, once for each time.
func (h *Handlers) overBudget(ctx context.Context, c *Ceiling) error {
	until := c.ResetsAt.UnixMilli()
	first, err := h.Cache.SetNX(ctx, budgetKey(), strconv.FormatInt(until, 10), time.Until(c.ResetsAt)+24*time.Hour)
	if err != nil || !first {
		return err
	}
	if err := h.alert(ctx, "raised", map[string]any{"resets_at": c.ResetsAt.Format(time.RFC3339)}); err != nil {
		// Told by whoever meets the ceiling next.
		_ = h.Cache.Del(ctx, budgetKey())
		return err
	}
	return nil
}

// budgetAgain clears the alert when the window of the ceiling is over.
func (h *Handlers) budgetAgain(ctx context.Context) error {
	entry, there, err := h.Cache.Get(ctx, budgetKey())
	if err != nil || !there {
		return err
	}
	if until, err := strconv.ParseInt(entry, 10, 64); err == nil && h.Clock.Now().UnixMilli() < until {
		return nil
	}
	if err := h.alert(ctx, "cleared", map[string]any{}); err != nil {
		return err
	}
	return h.Cache.Del(ctx, budgetKey())
}
