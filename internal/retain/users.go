package retain

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
)

const (
	// SweepEvery is how often the waiting users are looked at.
	SweepEvery = 30 * time.Second
	// Again is when a user is removed once more: the queue holds records for up to a day, and one that arrives after
	// the deletion must not bring the user back.
	Again = 25 * time.Hour
	// mostDeleted is how many users one sweep works on, batch how many traces one round.
	mostDeleted = 100
	batch       = 1000
	// stuck is how long a deleted user may wait before the admin is told, and told again.
	stuck    = 24 * time.Hour
	stuckKey = "saga.users.not_removed"
	// lease is held while a sweep runs and taken anew for each round.
	lease     = "deleted_users"
	leaseLife = 10 * time.Minute
)

var (
	errStillThere = errors.New("retain: heimdall still publishes the user")
	errElsewhere  = errors.New("retain: another copy works on it")
	errNotGone    = errors.New("retain: the traces of the user are still there")
)

// shareEnded is told for each share link that ends because its maker was deleted.
const shareEnded = "odin.saga.share.ended"

// rounds is how often one try empties what was written while it worked.
const rounds = 3

// Users removes the deleted users.
type Users struct {
	Tenant    string
	Deletions Deletions
	Files     *Files
	Leases    Leases
	Cache     cache.Client
	Queue     queue.Publisher
	Clock     clock.Clock
	// Holder names this copy.
	Holder string

	once            sync.Once
	wake            chan struct{}
	waiting, oldest atomic.Int64
}

func (u *Users) kicked() chan struct{} {
	u.once.Do(func() { u.wake = make(chan struct{}, 1) })
	return u.wake
}

// Deleted hears that a user was deleted. The id is written down first, and only then is the message taken: it is told
// once, and the queue gives a message up after a day. Sweep works on it until it is done.
func (u *Users) Deleted(ctx context.Context, m queue.Message) error {
	var data struct {
		User string `json:"user"`
	}
	if err := json.Unmarshal(m.Data, &data); err != nil || m.Tenant != u.Tenant || !store.IsUser(data.User) {
		logx.Event(ctx, "users.event_not_read", logx.ErrorKind("form"))
		return nil // it would never read better
	}
	if err := u.Deletions.Add(ctx, data.User); err != nil {
		return err
	}
	select {
	case u.kicked() <- struct{}{}:
	default:
	}
	return nil
}

// Waiting is how many deleted users were late at the last sweep, and for how long the oldest of them.
func (u *Users) Waiting() (int64, time.Duration) {
	return u.waiting.Load(), time.Duration(u.oldest.Load())
}

// Run sweeps until ctx ends.
func (u *Users) Run(ctx context.Context, ready func() bool, tick <-chan time.Time) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick:
		case <-u.kicked():
		}
		if !ready() {
			continue
		}
		if err := u.Sweep(ctx); err != nil && ctx.Err() == nil {
			logx.Event(ctx, "users.not_swept", logx.ErrorKind("store"))
		}
	}
}

func (u *Users) claim(ctx context.Context) error {
	mine, err := u.Leases.Claim(ctx, lease, u.Holder, u.Clock.Now(), leaseLife)
	if err == nil && !mine {
		err = errElsewhere
	}
	return err
}

// Sweep works on the deleted users whose next try has come, in one copy at a time, and tells when one waits too long.
func (u *Users) Sweep(ctx context.Context) error {
	switch err := u.claim(ctx); {
	case errors.Is(err, errElsewhere):
		return u.look(ctx)
	case err != nil:
		return err
	}
	defer func() { _ = u.Leases.Release(context.WithoutCancel(ctx), lease, u.Holder) }()
	due, err := u.Deletions.Due(ctx, mostDeleted)
	if err != nil {
		return err
	}
	for _, d := range due {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		u.try(ctx, d)
	}
	return u.look(ctx)
}

// look sets the gauges and raises or ends the alert.
func (u *Users) look(ctx context.Context) error {
	n, since, err := u.Deletions.Waiting(ctx, Again)
	if err != nil {
		return err
	}
	var age time.Duration
	if n > 0 {
		age = max(0, u.Clock.Now().Sub(since))
	}
	u.waiting.Store(int64(n))
	u.oldest.Store(int64(age))
	// The mark of a raised alert is in the cache, so that copies tell it once a day.
	key := cache.Key("saga", "stuck", u.Tenant)
	tell := func(what string, data map[string]any) error {
		return u.Queue.Publish(ctx, "odin.saga.alert."+what, queue.Actor{}, map[string]any{"key": stuckKey, "severity": "critical", "data": data})
	}
	_, broken, err := u.Cache.Get(ctx, u.brokenKey())
	if err != nil {
		return err
	}
	if age >= stuck || broken {
		first, err := u.Cache.SetNX(ctx, key, "1", stuck)
		if err != nil || !first {
			return err
		}
		logx.Event(ctx, "users.not_removed", logx.Count(n))
		if err := tell("raised", map[string]any{"waiting": n, "hours": int(age.Hours())}); err != nil {
			return errors.Join(err, u.Cache.Del(ctx, key))
		}
		return nil
	}
	_, raised, err := u.Cache.Get(ctx, key)
	if err != nil || !raised {
		return err
	}
	if err := tell("cleared", map[string]any{}); err != nil {
		return err
	}
	return u.Cache.Del(ctx, key)
}

// brokenKey marks that the trace store failed a change for a deleted user: the alert is raised at once.
func (u *Users) brokenKey() string { return cache.Key("saga", "broken", u.Tenant) }

// held keeps the lease of the sweep while one user takes long, and ends the work when another copy got it.
func (u *Users) held(ctx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		every := time.NewTicker(leaseLife / 4)
		defer every.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-every.C:
				if errors.Is(u.claim(ctx), errElsewhere) {
					cancel()
				}
			}
		}
	}()
	return ctx, func() { cancel(); <-done }
}

// try makes one try. What fails is tried again later.
func (u *Users) try(ctx context.Context, d store.DeletedUser) {
	work, stop := u.held(ctx)
	until, err := u.remove(work, &d)
	stop()
	now := u.Clock.Now()
	if err == nil {
		if d.Tries > 0 {
			_ = u.Cache.Del(ctx, u.brokenKey())
		}
		// Done only after the second look, and after the second pass of every file.
		next := d.DeletedAt.Add(Again)
		if until.After(next) {
			next = until
		}
		if now.Before(next) {
			err = u.Deletions.Again(ctx, d.ID, next)
		} else {
			err = u.Deletions.Done(ctx, d.ID)
		}
		if err == nil {
			return
		}
	}
	if ctx.Err() != nil {
		return // told to stop: the row waits as it did
	}
	if errors.Is(err, chq.ErrMutation) || chq.Denied(err) { // somebody has to look
		if err := u.Cache.Set(ctx, u.brokenKey(), "1", 2*time.Hour); err != nil {
			logx.Event(ctx, "users.one_not_removed", logx.ID(d.ID), logx.ErrorKind("store"))
		}
	}
	logx.Event(ctx, "users.one_not_removed", logx.ID(d.ID), logx.Attempt(d.Tries+1), logx.ErrorKind(why(err)))
	if err := u.Deletions.Later(ctx, d.ID, now.Add(min(SweepEvery<<min(d.Tries, 10), time.Hour))); err != nil {
		logx.Event(ctx, "users.one_not_removed", logx.ID(d.ID), logx.ErrorKind("store"))
	}
}

// why says in one word what stopped a removal.
func why(err error) logx.Word {
	switch {
	case chq.Denied(err):
		return "trace_store_right"
	case errors.Is(err, chq.ErrMutation):
		return "trace_store_change"
	case errors.Is(err, context.DeadlineExceeded):
		return "too_long"
	}
	return "other"
}

// remove takes away all that Saga keeps of a user, and gives the time until which a file of theirs still waits. Each
// step is safe to run twice. What a later try could no longer find is written down in the row first.
func (u *Users) remove(ctx context.Context, d *store.DeletedUser) (time.Time, error) {
	var none time.Time
	if !store.IsUser(d.ID) {
		return none, store.ErrNotAUser
	}
	// The message alone is not believed: as long as the record is published it is not known that the user is gone.
	if _, there, err := u.Cache.Get(ctx, cache.Key("heimdall", "user", d.ID)); err != nil || there {
		return none, errors.Join(err, errStillThere)
	}
	ended, err := u.Deletions.RemovePerson(ctx, d.ID)
	if err != nil {
		return none, err
	}
	for _, s := range ended {
		// The links are dead already, and their rows say since when. So a queue that is away changes nothing.
		if u.Queue.Publish(ctx, shareEnded, queue.Actor{Kind: "system"}, map[string]any{"share": s.ID, "trace": s.Trace}) != nil {
			logx.Event(ctx, "share.end_not_told", logx.Count(len(ended)))
			break
		}
	}
	trace, err := u.Files.Trace(ctx)
	if err != nil {
		return none, err
	}
	// Only a try that gets further than any before starts the waits anew: one that fails at the same place each time
	// must not repeat its mutations at once.
	steps := 0
	progress := func() error {
		if steps++; steps <= d.Reached {
			return nil
		}
		d.Reached, d.Tries = steps, 0
		return u.Deletions.Progress(ctx, d.ID, steps)
	}
	_, owned, err := u.Deletions.TracesKept(ctx, d.ID)
	if err != nil {
		return none, err
	}
	if err := trace.Reclaim(ctx, u.Tenant, d.ID, owned); err != nil {
		return none, err
	}
	for round := 0; ; round++ {
		// Read first: what is written after the files and items were looked for waits for the next round.
		// A round that was cut goes on with the time it began with, so that its mutations are the same ones.
		if len(d.Sent) == 0 {
			if d.WrittenTo, err = trace.Newest(ctx, u.Tenant, d.ID); err != nil {
				return none, err
			}
		}
		found, err := u.collect(ctx, trace, d)
		if err != nil {
			return none, err
		}
		if round > 0 && !found {
			break
		}
		if round == rounds {
			return none, errNotGone
		}
		calls, err := trace.CallsOf(ctx, u.Tenant, d.Items)
		if err != nil {
			return none, err
		}
		slices.Sort(calls)
		note := func(mark string, done bool) error {
			if done {
				return progress()
			}
			d.Sent = add(d.Sent, []string{mark})
			return u.Deletions.Keep(ctx, *d)
		}
		if err := trace.Empty(ctx, u.Tenant, d.ID, chq.Theirs{Items: d.Items, Calls: calls, Until: d.WrittenTo, Sent: d.Sent}, note); err != nil {
			return none, err
		}
		// The round is whole: the next one does all again.
		d.Sent = nil
		if err := u.Deletions.Keep(ctx, *d); err != nil {
			return none, err
		}
	}
	all, _, err := u.Deletions.TracesKept(ctx, d.ID)
	if err != nil {
		return none, err
	}
	// New rows first, then the old ones go.
	if err := trace.Remake(ctx, u.Tenant, all); err != nil {
		return none, err
	}
	if err := trace.EmptyTraces(ctx, u.Tenant, d.ID, all); err != nil {
		return none, err
	}
	if err := progress(); err != nil {
		return none, err
	}
	datasets, err := u.Deletions.Datasets(ctx)
	if err != nil {
		return none, err
	}
	for _, id := range datasets {
		n, err := trace.ItemCount(ctx, u.Tenant, id)
		if err == nil {
			err = u.Deletions.SetItems(ctx, id, n)
		}
		if err != nil {
			return none, err
		}
	}
	return u.files(ctx, trace, d)
}

// add gives have with those of more that it does not hold.
func add(have, more []string) []string {
	out := append(slices.Clip(have), more...)
	slices.SortFunc(out, strings.Compare)
	return slices.Compact(out)
}

// collect writes down the traces, items and files of the user, page by page. It tells whether there were traces.
func (u *Users) collect(ctx context.Context, trace Trace, d *store.DeletedUser) (bool, error) {
	// files notes the files that these references name. Their wait starts anew: they were named until now.
	files := func(refs []string) error {
		var shas []string
		for _, ref := range refs {
			if sha, _, ok := domain.Reference(ref); ok {
				shas = append(shas, sha)
			}
		}
		if len(shas) == 0 {
			return nil
		}
		d.Hashes = add(d.Hashes, shas)
		return u.Files.Marks.Forget(ctx, shas)
	}
	after, found := "", false
	for {
		traces, err := trace.TracesOf(ctx, u.Tenant, d.ID, after, batch)
		if err != nil || len(traces) == 0 {
			if err != nil {
				return false, err
			}
			break
		}
		found, after = true, traces[len(traces)-1]
		items, err := trace.ItemsOf(ctx, u.Tenant, d.ID, traces)
		if err != nil {
			return false, err
		}
		refs, err := trace.FilesOf(ctx, u.Tenant, d.ID, traces, nil)
		if err != nil {
			return false, err
		}
		if err := files(refs); err != nil {
			return false, err
		}
		owned, err := trace.OwnedOf(ctx, u.Tenant, d.ID, traces)
		if err != nil {
			return false, err
		}
		if err := u.Deletions.AddTraces(ctx, d.ID, traces, owned); err != nil {
			return false, err
		}
		d.Items = add(d.Items, items)
		if err := u.Deletions.Keep(ctx, *d); err != nil {
			return false, err
		}
	}
	calls, err := trace.CallsOf(ctx, u.Tenant, d.Items)
	if err != nil || len(calls) == 0 {
		return found, err
	}
	refs, err := trace.FilesOf(ctx, u.Tenant, d.ID, nil, calls)
	if err != nil {
		return false, err
	}
	if err := files(refs); err != nil {
		return false, err
	}
	return found, u.Deletions.Keep(ctx, *d)
}

// files takes the user's files that nothing else names through the two passes. It gives the time until which one of
// them still waits for the second.
func (u *Users) files(ctx context.Context, trace Trace, d *store.DeletedUser) (until time.Time, err error) {
	if len(d.Hashes) == 0 {
		return until, nil
	}
	objects, err := u.Files.Objects(ctx)
	if err != nil {
		return until, err
	}
	var left []string
	var failed error
	wait := func(sha string, to time.Time) {
		left = append(left, sha)
		if to.After(until) {
			until = to
		}
	}
	for part := range slices.Chunk(d.Hashes, dropped) {
		now := u.Clock.Now()
		referred, err := trace.Referred(ctx, part, now)
		if err != nil {
			return until, err
		}
		since, err := u.Files.Marks.Since(ctx, part)
		if err != nil {
			return until, err
		}
		var first, second, absent []string
		for _, sha := range part {
			at, marked := since[sha]
			switch {
			case slices.Contains(referred, sha):
			case marked && !at.After(now.Add(-Again)):
				second = append(second, sha)
			case marked:
				wait(sha, at.Add(Again))
			default:
				list, err := objects.List(ctx, "media/"+sha, "")
				if err != nil {
					return until, err
				}
				if len(list) == 0 {
					absent = append(absent, sha)
				} else {
					first = append(first, sha)
				}
			}
		}
		if err := errors.Join(u.Files.removeRows(ctx, trace, absent), u.Files.retire(ctx, trace, first)); err != nil {
			return until, err
		}
		for _, sha := range first {
			wait(sha, now.Add(Again))
		}
		done, err := u.Files.drop(ctx, trace, objects, second)
		for _, sha := range second {
			if !slices.Contains(done, sha) {
				left = append(left, sha)
				failed = errors.Join(err, errElsewhere)
			}
		}
	}
	d.Hashes = left
	if err := u.Deletions.Keep(ctx, *d); err != nil {
		return until, err
	}
	return until, failed
}
