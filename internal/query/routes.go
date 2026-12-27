// Package query holds the routes of the query service.
package query

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/opened"
	"github.com/iRavenIO/saga/internal/store"
)

const (
	read  = "saga.config.read"
	write = "saga.config.write"

	readTraces  = "saga.traces.read"
	readContent = "saga.content.read"
)

// Handlers holds what the routes need.
type Handlers struct {
	Masks  *store.Masks
	Views  *store.Views
	Rules  *store.AlertRules
	Traces *chq.Reader
	// Configs are the score configs that a rule on scores names.
	Configs *store.ScoreConfigs
	// Live fans the facts of spans out to the open streams.
	Live  *Live
	Clock clock.Clock
	// Days gives saga.keep.facts_days, the longest range of a list; 0 while it cannot be read.
	Days func() int64
	// Kept says whether any content is kept; nil says that it is.
	Kept func() bool
	// Tickets keeps the tickets of media, under their hashes.
	Tickets cache.Client
	// Searches keeps the cursors of searches, and counts the searches that run. Events takes the record of each.
	Searches cache.Client
	Events   queue.Publisher
	// searching counts the searches that run in this copy.
	searching atomic.Int32
	// Record takes who gets the content of a trace of somebody else.
	Record *opened.Record
	// Objects opens the object store that is set now.
	Objects func(ctx context.Context) (Objects, error)

	// Prompts are read by programs, from Published while they stand there.
	Prompts   *store.Prompts
	Published cache.Client

	// Shares keeps the links that show a trace without a sign-in, and BaseURL is where such a link begins.
	Shares  *store.Shares
	BaseURL string
	// ShareHours gives saga.share.hours; 0 while it cannot be read, and then no link is made.
	ShareHours func() int64
	// Opened counts the requests with a link, of all addresses together.
	Opened cache.Client
	// AnswerTime is how long one answer to a link may take to send; 0 is sharedTime.
	AnswerTime time.Duration
	// ObjectIdle is how long the object store may give no byte; 0 is objectIdle.
	ObjectIdle time.Duration
	// traces and files bound the answers to links that this copy sends at once.
	traces, files gate
	// answers are the bytes of the answers of links that are being sent.
	answers waiting
}

// Register adds the routes, each with its permission.
func (h *Handlers) Register(rt *authz.Router) {
	need := func(p string) authz.Rule { return authz.Rule{Permission: p} }
	rt.Handle("GET /saga/v1/traces", h.listTraces, need(readTraces))
	rt.Handle("GET /saga/v1/traces/{id}", h.getTrace, need(readTraces))
	rt.Handle("GET /saga/v1/trace-counts", h.countTraces, need(readTraces))
	// The words of a search are content, so they come in a body and never in an address. Never Idempotent: that would
	// keep the answer, which quotes the content.
	rt.Handle("POST /saga/v1/search", h.search, need(readContent), httpx.Rate("search", searchesAMinute))
	rt.Handle("GET /saga/v1/overview", h.overview, need(readTraces))
	rt.Handle("GET /saga/v1/live", h.live, need(readTraces))
	rt.Handle("GET /saga/v1/sessions", h.listSessions, need(readTraces))
	rt.Handle("GET /saga/v1/sessions/{id}", h.getSession, need(readTraces))
	rt.Handle("GET /saga/v1/users", h.listUsers, need(readTraces))
	rt.Handle("GET /saga/v1/users/{id}", h.getUser, need(readTraces))
	rt.Handle("GET /saga/v1/views", h.listViews, need(readTraces))
	rt.Handle("GET /saga/v1/views/{id}", h.getView, need(readTraces))
	rt.Handle("POST /saga/v1/views", h.createView, need(readTraces), httpx.Idempotent())
	rt.Handle("DELETE /saga/v1/views/{id}", h.deleteView, need(readTraces))

	// Any signed-in user, or a key with the scope. Another application's token has neither.
	rt.Handle("GET /saga/v1/prompts/{name}", h.readPrompt, authz.Rule{Permission: "saga.prompts.read", AllowUser: true})

	// The handler asks for a credential with saga.content.read, or for a ticket: see mayFetch. So the route
	// lets a caller without a credential through to it.
	media := authz.Rule{AllowAnonymous: true}
	rt.Handle("GET /saga/v1/media/{sha256}", h.getMedia, media, httpx.Rate("media", mediaPerMinute))
	// Never Idempotent: that would keep the answer, and the answer holds the ticket.
	rt.Handle("POST /saga/v1/media/{sha256}/ticket", h.makeTicket, need(readContent))

	// Never Idempotent: that would keep the answer, and the answer holds the token of the link.
	rt.Handle("POST /saga/v1/traces/{id}/share", h.createShare, need(share), httpx.Rate("share", sharesAMinute))
	rt.Handle("DELETE /saga/v1/traces/{id}/share", h.endShares, need(share))
	rt.Handle("GET /saga/v1/shares", h.listShares, need(share))
	// The token in the path is all that opens these two. A limit for one address counts both together, before the
	// handler looks at the token. No other origin is allowed.
	public := authz.Rule{AllowAnonymous: true}
	rt.Handle("GET /saga/shared/{token}", h.getShared, public, httpx.Rate("shared", openedAMinute))
	rt.Handle("GET /saga/shared/{token}/media/{sha256}", h.getSharedMedia, public, httpx.Rate("shared", openedAMinute))

	rt.Handle("GET /saga/v1/alert-rules", h.listRules, need(read))
	rt.Handle("GET /saga/v1/alert-rules/{id}", h.getRule, need(read))
	rt.Handle("POST /saga/v1/alert-rules", h.createRule, need(write), httpx.Idempotent())
	rt.Handle("PATCH /saga/v1/alert-rules/{id}", h.changeRule, need(write))
	rt.Handle("DELETE /saga/v1/alert-rules/{id}", h.deleteRule, need(write))

	rt.Handle("GET /saga/v1/masks", h.listMasks, need(read))
	rt.Handle("GET /saga/v1/masks/{id}", h.getMask, need(read))
	// Not Idempotent: that would keep the answer, and the answer holds the mask's settings.
	rt.Handle("POST /saga/v1/masks", h.createMask, need(write))
	rt.Handle("PATCH /saga/v1/masks/{id}", h.changeMask, need(write))
	rt.Handle("DELETE /saga/v1/masks/{id}", h.deleteMask, need(write))
	// Never Idempotent: that would keep the answer, and the answer is made from the caller's text.
	rt.Handle("POST /saga/v1/masks/try", h.tryMasks, need(write))
}
