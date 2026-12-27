// Package retain removes what Saga keeps of people and of files when its time is over.
package retain

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/saga/internal/ingest"
)

const (
	// markLife is how long the mark of a file stands when its remover dies. dropFor bounds one removal of a page, below it.
	markLife = 5 * time.Minute
	dropFor  = 4 * time.Minute
	// dropped is how many objects are removed under their marks at once.
	dropped = 100
	// retryAfter is when the daily sweep that failed is tried again.
	retryAfter = 10 * time.Minute
	// orphanAge is how old a file without a row is before it goes: a program uploads before it sends the span.
	orphanAge = 24 * time.Hour
	page      = 1000
)

var fileName = regexp.MustCompile(`^media/([0-9a-f]{64})$`)

// Objects is what removing files needs of the object store.
type Objects interface {
	Delete(ctx context.Context, key string) error
	List(ctx context.Context, prefix, after string) ([]blob.Object, error)
}

// Files removes media files in two passes. The first removes the rows of a file that nothing wants and marks it. The
// second, a day and an hour later, looks again and removes the object: a message that waited in the queue meanwhile,
// and names the file, has been written by then. While the object goes, it is under a mark in the cache that the writer
// of spans waits for after it wrote a row (ingest.GoneKey).
type Files struct {
	Tenant  string
	Trace   func(ctx context.Context) (Trace, error)
	Objects func(ctx context.Context) (Objects, error)
	Marks   Marks
	Cache   cache.Client
	Leases  Leases
	Clock   clock.Clock
	// Failed counts the files that could not be removed.
	Failed atomic.Int64
}

func (f *Files) failed(ctx context.Context) {
	f.Failed.Add(1)
	logx.Event(ctx, "media.not_removed", logx.ErrorKind("media"))
}

// retire is the first pass: the rows go, and the files are marked.
func (f *Files) retire(ctx context.Context, trace Trace, shas []string) error {
	if len(shas) == 0 {
		return nil
	}
	// The mark first: a file without a row and a mark would be found again only once its object is old.
	if err := f.Marks.Mark(ctx, shas, f.Clock.Now()); err != nil {
		return err
	}
	return f.removeRows(ctx, trace, shas)
}

// removeRows removes the rows of those files that have one.
func (f *Files) removeRows(ctx context.Context, trace Trace, shas []string) error {
	if len(shas) == 0 {
		return nil
	}
	named, _, err := trace.NamedFiles(ctx, shas, f.Clock.Now())
	if err != nil || len(named) == 0 {
		return err
	}
	return trace.RemoveMedia(ctx, named)
}

// drop is the second pass for files whose mark is old enough. It gives those it is done with: removed, or named again
// and so kept. A file that another copy has, or whose object stays, is not among them.
func (f *Files) drop(ctx context.Context, trace Trace, objects Objects, shas []string) (done []string, err error) {
	ctx, cancel := context.WithTimeout(ctx, dropFor)
	defer cancel()
	var mine []string
	// A mark that cannot be taken away ends by itself.
	defer func() {
		for _, sha := range mine {
			_ = f.Cache.Del(context.WithoutCancel(ctx), ingest.GoneKey(f.Tenant, sha))
		}
	}()
	for _, sha := range shas {
		ok, err := f.Cache.SetNX(ctx, ingest.GoneKey(f.Tenant, sha), "1", markLife)
		if err != nil {
			return nil, err
		}
		if ok {
			mine = append(mine, sha)
		}
	}
	if len(mine) == 0 {
		return nil, nil
	}
	// Asked under the marks.
	kept, err := trace.Referred(ctx, mine, f.Clock.Now())
	if err != nil {
		return nil, err
	}
	_, live, err := trace.NamedFiles(ctx, mine, f.Clock.Now())
	if err != nil {
		return nil, err
	}
	var removed []string
	var failed error
	for _, sha := range mine {
		if slices.Contains(kept, sha) || slices.Contains(live, sha) {
			done = append(done, sha)
			continue
		}
		if err := objects.Delete(ctx, "media/"+sha); err != nil {
			failed = errors.Join(failed, err)
			f.failed(ctx)
			continue
		}
		done, removed = append(done, sha), append(removed, sha)
	}
	if err := f.removeRows(ctx, trace, removed); err != nil {
		return nil, errors.Join(failed, err)
	}
	if err := f.Marks.Forget(ctx, done); err != nil {
		return nil, errors.Join(failed, err)
	}
	return done, failed
}

// Sweep does the first pass for the files whose newest end is past and for those older than a day that no row names,
// and the second for those that are marked long enough. An error with some files does not stop the others.
func (f *Files) Sweep(ctx context.Context) error {
	trace, err := f.Trace(ctx)
	if err != nil {
		return err
	}
	var failed error
	note := func(err error) {
		if err != nil {
			failed = err
			f.failed(ctx)
		}
	}
	for after := ""; ctx.Err() == nil; {
		shas, err := trace.EndedFiles(ctx, f.Clock.Now(), after, page)
		if err != nil {
			return err
		}
		note(f.retire(ctx, trace, shas))
		if len(shas) < page {
			break
		}
		after = shas[len(shas)-1]
	}
	objects, err := f.Objects(ctx)
	if err != nil {
		return err
	}
	for after := ""; ctx.Err() == nil; {
		list, err := objects.List(ctx, "media/", after)
		if err != nil {
			return err
		}
		var old []string
		for _, o := range list {
			if m := fileName.FindStringSubmatch(o.Key); m != nil && o.Modified.Before(f.Clock.Now().Add(-orphanAge)) {
				old = append(old, m[1])
			}
		}
		if len(old) > 0 {
			named, _, err := trace.NamedFiles(ctx, old, f.Clock.Now())
			if err != nil {
				return err
			}
			old = slices.DeleteFunc(old, func(sha string) bool { return slices.Contains(named, sha) })
			// A file that is marked already keeps its time.
			note(f.Marks.Add(ctx, old, f.Clock.Now()))
		}
		if len(list) < page {
			break
		}
		after = list[len(list)-1].Key
	}
	for after := ""; ctx.Err() == nil; {
		shas, err := f.Marks.Old(ctx, f.Clock.Now().Add(-Again), after, dropped)
		if err != nil {
			return err
		}
		if len(shas) > 0 {
			if _, err := f.drop(ctx, trace, objects, shas); err != nil {
				failed = err
			}
			after = shas[len(shas)-1]
		}
		if len(shas) < dropped {
			break
		}
	}
	return errors.Join(failed, ctx.Err())
}

// Daily runs Sweep once a day in one copy, until ctx ends. A sweep that failed is tried again soon.
func (f *Files) Daily(ctx context.Context, holder string, ready func() bool, tick <-chan time.Time) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick:
		}
		if !ready() {
			continue
		}
		f.daily(ctx, holder)
	}
}

func (f *Files) daily(ctx context.Context, holder string) {
	mine, err := f.Leases.Once(ctx, "media", holder, f.Clock.Now(), 24*time.Hour)
	if err == nil && mine {
		if err = f.Sweep(ctx); err != nil {
			_, short := f.Leases.Claim(context.WithoutCancel(ctx), "media", holder, f.Clock.Now(), retryAfter)
			err = errors.Join(err, short)
		}
	}
	if err != nil && ctx.Err() == nil {
		logx.Event(ctx, "media.not_swept", logx.ErrorKind("store"))
	}
}
