package query

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/saga/internal/domain"
)

// Objects is what serving needs of the object store. A *blob.Store is one.
type Objects interface {
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	GetRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error)
}

const (
	ticketLife  = 5 * time.Minute
	ticketBytes = 32
	// A player asks for a film in many ranges, and a page with a ticket has no name to be counted by, only its
	// address. So the route has a limit of its own, the same for both kinds of caller.
	mediaPerMinute = httpx.RatePerCaller
	// objectIdle is how long the object store may give no byte before the reading ends.
	objectIdle = 30 * time.Second
)

var hashForm = regexp.MustCompile(`^[0-9a-f]{64}$`)

// ticketKey is where a ticket is kept: under its hash, never itself.
func ticketKey(ticket string) string {
	sum := sha256.Sum256([]byte(ticket))
	return cache.Key("saga", "ticket", hex.EncodeToString(sum[:]))
}

// mayFetch decides who gets a file. A request that names a credential is judged by it alone: a ticket does not
// help a caller who is refused. Without one, a live ticket of this file opens a GET and nothing else, and every
// other ticket counts as none.
func (h *Handlers) mayFetch(r *http.Request, sha string) error {
	caller := credential.From(r.Context())
	if caller.Kind != credential.Anonymous {
		return authz.Rule{Permission: readContent}.Decide(caller)
	}
	none := errs.New("missing_credentials")
	t := r.URL.Query()["t"]
	if r.Method != http.MethodGet || !hashForm.MatchString(sha) || len(t) != 1 ||
		len(t[0]) != base64.RawURLEncoding.EncodedLen(ticketBytes) {
		return none
	}
	of, found, err := h.Tickets.Get(r.Context(), ticketKey(t[0]))
	if err != nil {
		return err
	}
	if !found || of != sha {
		return none
	}
	return nil
}

// stored finds a file that is still kept and has a type that is kept. Every other one is not there.
func (h *Handlers) stored(r *http.Request, sha string) (typ string, size int64, err error) {
	if !hashForm.MatchString(sha) {
		return "", 0, errs.New("not_found")
	}
	file, found, err := h.Traces.Media(r.Context(), sha)
	if err != nil {
		return "", 0, err
	}
	if !found || !slices.Contains(domain.MediaTypes, file.Type) {
		return "", 0, errs.New("not_found")
	}
	return file.Type, int64(file.Bytes), nil
}

// getMedia streams a file, or one range of it, from the object store.
func (h *Handlers) getMedia(w http.ResponseWriter, r *http.Request) error {
	sha := r.PathValue("sha256")
	if err := h.mayFetch(r, sha); err != nil {
		return err
	}
	// A ticket was recorded when it was made, and a HEAD answers without the file.
	if r.Method == http.MethodGet {
		if typ, _, err := h.stored(r, sha); err == nil {
			h.fileOpened(r, sha, typ)
		}
	}
	return h.sendFile(w, r, sha)
}

func (h *Handlers) fileOpened(r *http.Request, sha, typ string) {
	h.Record.File(r.Context(), credential.From(r.Context()), sha, func(ctx context.Context) ([]string, error) {
		return h.Traces.Showing(ctx, sha, typ)
	})
}

// sendFile answers with a file, or with the one range of it that is asked for. Whether the caller may have it is decided.
func (h *Handlers) sendFile(w http.ResponseWriter, r *http.Request, sha string) error {
	typ, size, err := h.stored(r, sha)
	if err != nil {
		return err
	}
	// HEAD has no ranges and no body, so the object store is not asked.
	head := r.Method == http.MethodHead
	first, length, partial, unmet := int64(0), size, false, false
	if !head {
		a, n, p, u := oneRange(r.Header, size)
		if p {
			first, length = a, n
		}
		partial, unmet = p, u
	}
	if unmet {
		w.Header().Set("Content-Range", "bytes */"+strconv.FormatInt(size, 10))
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return nil
	}
	var body io.ReadCloser
	// The reading ends with the request: when the caller leaves, its context does. It also ends when the object
	// store gives no byte for a while.
	reading, stop := context.WithCancelCause(r.Context())
	defer stop(nil)
	if !head {
		idle := h.ObjectIdle
		if idle == 0 {
			idle = objectIdle
		}
		silent := time.AfterFunc(idle, func() { stop(errStalled) })
		body, err = h.open(reading, "media/"+sha, first, length, partial)
		silent.Stop()
		if err != nil {
			if context.Cause(reading) == errStalled {
				return errs.New("store_unavailable", map[string]any{"store": "object"})
			}
			return err
		}
		defer func() { _ = body.Close() }()
		body = &watched{body, silent, idle}
	}
	header := w.Header()
	header.Set("Content-Type", typ)
	header.Set("Content-Length", strconv.FormatInt(length, 10))
	header.Set("X-Content-Type-Options", "nosniff")
	header.Set("Content-Security-Policy", "sandbox; default-src 'none'")
	header.Set("Content-Disposition", "inline")
	header.Set("Cache-Control", "private, no-store")
	status := http.StatusOK
	if partial {
		status = http.StatusPartialContent
		header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, first+length-1, size))
	}
	w.WriteHeader(status)
	if head {
		return nil
	}
	if _, err := io.Copy(w, body); err != nil {
		// The answer has begun. The server cuts the connection of one that is shorter than it said.
		kind := logx.Word("broken_off")
		switch {
		case r.Context().Err() != nil:
			kind = "caller_left"
		case context.Cause(reading) == errStalled:
			kind = "store_stalled"
		}
		logx.Event(r.Context(), "media.cut_short", logx.ErrorKind(kind))
	}
	return nil
}

// watched is an object whose timer runs while a byte is waited for, and not while the caller takes what has come.
type watched struct {
	io.ReadCloser
	silent *time.Timer
	idle   time.Duration
}

func (w *watched) Read(p []byte) (int, error) {
	w.silent.Reset(w.idle)
	defer w.silent.Stop()
	return w.ReadCloser.Read(p)
}

var errStalled = errors.New("query: the object store gives nothing")

// open starts to read an object. Nothing the object store says reaches the caller.
func (h *Handlers) open(ctx context.Context, key string, first, length int64, partial bool) (io.ReadCloser, error) {
	store, err := h.Objects(ctx)
	var body io.ReadCloser
	if err == nil {
		if partial {
			body, err = store.GetRange(ctx, key, first, length)
		} else {
			body, err = store.Get(ctx, key)
		}
	}
	var told *errs.Error
	switch {
	case err == nil:
		return body, nil
	case errors.Is(err, context.Canceled), errors.As(err, &told):
		return nil, err
	}
	logx.Event(ctx, "object_store.read_failed")
	return nil, errs.New("store_unavailable", map[string]any{"store": "object"})
}

// makeTicket gives an address that a page's picture, sound or film element can use, for this one file.
func (h *Handlers) makeTicket(w http.ResponseWriter, r *http.Request) error {
	sha := r.PathValue("sha256")
	typ, _, err := h.stored(r, sha)
	if err != nil {
		return err
	}
	random := make([]byte, ticketBytes)
	if _, err := rand.Read(random); err != nil {
		return err
	}
	ticket := base64.RawURLEncoding.EncodeToString(random)
	expires := h.Clock.Now().Add(ticketLife).UTC()
	if err := h.Tickets.Set(r.Context(), ticketKey(ticket), sha, ticketLife); err != nil {
		return err
	}
	h.fileOpened(r, sha, typ)
	w.Header().Set("Cache-Control", "private, no-store")
	return httpx.JSON(w, http.StatusOK, map[string]any{
		"url":        "/saga/v1/media/" + sha + "?t=" + url.QueryEscape(ticket),
		"expires_at": expires.Format(time.RFC3339),
	})
}
