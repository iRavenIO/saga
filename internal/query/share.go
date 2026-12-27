package query

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
)

const (
	share = "saga.share"

	shared   = "odin.saga.share.created"
	unshared = "odin.saga.share.ended"

	// sharesAMinute is how many links one caller makes in a minute.
	sharesAMinute = 30
	// afterwards is how long what must follow a change may take when the caller has left.
	afterwards = 5 * time.Second
)

// madeShare is a link as its list shows it. Neither the address nor the hash of its token is in it.
type madeShare struct {
	ID        string       `json:"id"`
	Trace     string       `json:"trace"`
	Content   bool         `json:"content"`
	MadeBy    queue.Actor  `json:"made_by"`
	CreatedAt time.Time    `json:"created_at"`
	ExpiresAt time.Time    `json:"expires_at"`
	EndedAt   *time.Time   `json:"ended_at"`
	EndedBy   *queue.Actor `json:"ended_by"`
}

// createShare makes a link to a trace. What it shows is decided here, once: the trace as it is now, and its content only
// when the caller may read content now.
func (h *Handlers) createShare(w http.ResponseWriter, r *http.Request) error {
	caller := credential.From(r.Context())
	// The route asks for saga.share. Nobody shares what they may not read.
	if err := (authz.Rule{Permission: readTraces}).Decide(caller); err != nil {
		return err
	}
	trace := r.PathValue("id")
	if !domain.ValidID(trace) {
		return errs.New("trace_not_found")
	}
	var in struct {
		Hours *int64 `json:"hours"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	most := min(h.ShareHours(), domain.MostShareHours)
	if most < 1 {
		return errs.New("cache_unavailable")
	}
	hours := most
	if in.Hours != nil {
		if hours = *in.Hours; hours < 1 || hours > most {
			return httpx.Invalid("hours")
		}
	}
	written, found, err := h.Traces.Newest(r.Context(), trace)
	if err != nil {
		return err
	}
	if !found {
		return errs.New("trace_not_found")
	}
	token, err := domain.NewShareToken()
	if err != nil {
		return err
	}
	hash, _ := domain.ShareHash(token)
	made, err := h.Shares.Create(r.Context(), store.Share{Trace: trace, Hash: hash, Content: mayReadContent(r), SeenTo: written,
		Maker: doer(caller)}, time.Duration(hours)*time.Hour)
	if errors.Is(err, store.ErrTooManyShares) {
		return httpx.Invalid("shares")
	}
	if err != nil {
		return fault(err)
	}
	expires := made.ExpiresAt.Format(time.RFC3339)
	// What cannot be told is not shared. The token has been given to nobody, so a row that stays opens nothing.
	if h.Events.Publish(r.Context(), shared, made.Maker, map[string]any{"share": made.ID, "trace": trace, "content": made.Content,
		"expires_at": expires}) != nil {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), afterwards)
		defer cancel()
		_ = h.Shares.Remove(ctx, made.ID)
		return errs.New("queue_unavailable")
	}
	w.Header().Set("Cache-Control", "private, no-store")
	return httpx.JSON(w, http.StatusCreated, map[string]any{"id": made.ID, "expires_at": expires, "content": made.Content,
		"url": strings.TrimSuffix(h.BaseURL, "/") + "/console/shared-trace#" + token})
}

// endShares ends every link to a trace, whoever made it. It does not look whether the trace is there.
func (h *Handlers) endShares(w http.ResponseWriter, r *http.Request) error {
	by := doer(credential.From(r.Context()))
	// A caller who leaves once the end is written stops neither the reading of what was ended nor its telling.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), afterwards)
	defer cancel()
	ended, err := h.Shares.End(ctx, r.PathValue("id"), by)
	if err != nil {
		return fault(err)
	}
	for _, s := range ended {
		// The links are dead already, and their rows say who ended them. So a queue that is away changes nothing.
		if h.Events.Publish(ctx, unshared, by, map[string]any{"share": s.ID, "trace": s.Trace}) != nil {
			logx.Event(ctx, "share.end_not_told", logx.Count(len(ended)))
			break
		}
	}
	return httpx.NoContent(w)
}

func (h *Handlers) listShares(w http.ResponseWriter, r *http.Request) error {
	page, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	after, err := readCursor(page.Cursor)
	if err != nil {
		return err
	}
	var at int64
	var id string
	if after != nil {
		at, id = after.At.UnixMilli(), after.ID
	}
	trace, named := r.URL.Query()["trace"]
	of := ""
	if named {
		if of = trace[0]; len(trace) != 1 || !domain.ValidID(of) {
			return httpx.Invalid("trace")
		}
	}
	rows, err := h.Shares.List(r.Context(), of, at, id, page.Limit+1)
	if err != nil {
		return fault(err)
	}
	rows, more := next(rows, page.Limit, func(s store.Share) (time.Time, string) { return s.CreatedAt, s.ID })
	out := make([]madeShare, len(rows))
	for i, s := range rows {
		out[i] = madeShare{ID: s.ID, Trace: s.Trace, Content: s.Content, MadeBy: s.Maker, CreatedAt: s.CreatedAt, ExpiresAt: s.ExpiresAt}
		if !s.EndedAt.IsZero() {
			out[i].EndedAt, out[i].EndedBy = &rows[i].EndedAt, &rows[i].Ender
		}
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"shares": out, "next_cursor": more})
}
