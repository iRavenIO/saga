package query

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
)

const (
	// openedAMinute is how often one address follows links in a minute, and openedByAll how often all of them do together.
	openedAMinute = 60
	openedByAll   = 1200
	// How many answers of one link are sent at once, and how many of all links, by one copy.
	treesOfOne, treesOfAll = 2, 8
	filesOfOne, filesOfAll = 16, 64
	// waitingBytes is how much of the answers of links one copy holds while it sends them, and waitingOfOne how much of
	// that one link may hold. An answer that is larger than a bound is sent alone.
	waitingBytes, waitingOfOne = 128 << 20, 32 << 20
	// largeAnswer is the size above which an answer counts as large, and ordinaryOfOne what one link may hold of the
	// others: at least two of them, so that two people can read one link.
	largeAnswer, ordinaryOfOne = 4 << 20, 8 << 20
	// sharedTime is how long an answer to a link may take to send.
	sharedTime = 2 * time.Minute
)

// gate bounds how many of something run at once, for one name and in all. The zero value is ready.
type gate struct {
	mu  sync.Mutex
	all int
	of  map[string]int
}

// enter takes a place, which leave gives back, or says that there is none.
func (g *gate) enter(name string, ofOne, ofAll int) (leave func(), ok bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.all >= ofAll || g.of[name] >= ofOne {
		return nil, false
	}
	if g.of == nil {
		g.of = map[string]int{}
	}
	g.all++
	g.of[name]++
	return func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.all--
		if g.of[name]--; g.of[name] == 0 {
			delete(g.of, name)
		}
	}, true
}

// waiting bounds the bytes of answers that are built and not yet sent. Large answers and the others have each half of
// the room: a few links to very large traces, read slowly, stop other large answers and no ordinary one. The zero value
// is ready.
type waiting struct {
	mu           sync.Mutex
	large, small room
}

// room is one of the two halves.
type room struct {
	all int
	of  map[string]int
}

// hold takes room for n bytes, which the returned function gives back, or says that there is none. An answer that is
// larger than a bound is sent when nothing else of its kind is.
func (w *waiting) hold(name string, n int) (release func(), ok bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	r, ofOne := &w.small, ordinaryOfOne
	if n > largeAnswer {
		r, ofOne = &w.large, waitingOfOne
	}
	if r.all > 0 && r.all+n > waitingBytes/2 || r.of[name] > 0 && r.of[name]+n > ofOne {
		return nil, false
	}
	if r.of == nil {
		r.of = map[string]int{}
	}
	r.all += n
	r.of[name] += n
	return func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		r.all -= n
		if r.of[name] -= n; r.of[name] == 0 {
			delete(r.of, name)
		}
	}, true
}

// What a link shows. These lists are their own, so that a new column of a span is shown to everybody only when somebody
// adds it here.
type (
	sharedTrace struct {
		Trace       string    `json:"trace"`
		FirstAt     time.Time `json:"first_at"`
		LastAt      time.Time `json:"last_at"`
		RootName    string    `json:"root_name"`
		RootKind    string    `json:"root_kind"`
		Spans       int       `json:"spans"`
		Calls       int       `json:"calls"`
		Errors      int       `json:"errors"`
		Ms          int64     `json:"ms"`
		InputToken  uint64    `json:"input_token"`
		OutputToken uint64    `json:"output_token"`
		Credits     uint64    `json:"credits"`
	}

	sharedSpan struct {
		Span          string            `json:"span"`
		Parent        string            `json:"parent"`
		Kind          string            `json:"kind"`
		Name          string            `json:"name"`
		Source        string            `json:"source"`
		At            time.Time         `json:"at"`
		Ms            uint32            `json:"ms"`
		FirstMs       uint32            `json:"first_ms"`
		Status        string            `json:"status"`
		Code          string            `json:"code"`
		ModelName     string            `json:"model_name"`
		Model         string            `json:"model"`
		Provider      string            `json:"provider"`
		Route         string            `json:"route"`
		Door          string            `json:"door"`
		Rule          string            `json:"rule"`
		Policy        string            `json:"policy"`
		Cached        bool              `json:"cached"`
		Stream        bool              `json:"stream"`
		Tries         domain.Structured `json:"tries,omitempty"`
		Guards        domain.Structured `json:"guards,omitempty"`
		PromptName    string            `json:"prompt_name"`
		PromptVersion uint32            `json:"prompt_version"`
		Usage         domain.Usage      `json:"usage"`
		Credits       uint64            `json:"credits"`
		GuardCredits  uint64            `json:"guard_credits"`
		Tags          domain.Pairs      `json:"tags"`
		Meta          domain.Pairs      `json:"meta"`
		Level         string            `json:"level"`
		HeldCredits   uint64            `json:"held_credits"`
		Ceiling       *domain.Ceiling   `json:"ceiling,omitempty"`
		Withheld      bool              `json:"withheld"`
		StandsFor     uint32            `json:"stands_for"`
		*sharedContent
		ContentLeftOut bool `json:"content_left_out,omitempty"`
	}

	sharedContent struct {
		Input  string   `json:"input"`
		Output string   `json:"output"`
		Media  []string `json:"media"`
		Cut    []string `json:"cut"`
	}

	sharedScore struct {
		Span        string    `json:"span"`
		Name        string    `json:"name"`
		ValueNumber float64   `json:"value_number"`
		ValueText   string    `json:"value_text"`
		Source      string    `json:"source"`
		Comment     *string   `json:"comment,omitempty"`
		At          time.Time `json:"at"`
	}

	sharedTree struct {
		Trace     sharedTrace   `json:"trace"`
		Spans     []sharedSpan  `json:"spans"`
		Scores    []sharedScore `json:"scores"`
		Content   bool          `json:"content"`
		Truncated bool          `json:"truncated,omitempty"`
		ExpiresAt string        `json:"expires_at"`
	}
)

// showShared makes the answer of a link. The sums are made from the spans that are shown: those of the trace count more.
func showShared(tree *chq.Tree, link store.Share) sharedTree {
	out := sharedTree{Spans: make([]sharedSpan, len(tree.Spans)), Scores: make([]sharedScore, len(tree.Scores)), Content: tree.Content,
		Truncated: tree.Truncated, ExpiresAt: link.ExpiresAt.Format(time.RFC3339)}
	sum := sharedTrace{Trace: link.Trace, Spans: len(tree.Spans), FirstAt: tree.Spans[0].At}
	rooted := false
	for i, s := range tree.Spans {
		out.Spans[i] = sharedSpan{Span: s.Span, Parent: s.Parent, Kind: s.Kind, Name: s.Name, Source: s.Source, At: s.At, Ms: s.Ms,
			FirstMs: s.FirstMs, Status: s.Status, Code: s.Code, ModelName: s.ModelName, Model: s.Model, Provider: s.Provider,
			Route: s.Route, Door: s.Door, Rule: s.Rule, Policy: s.Policy, Cached: s.Cached, Stream: s.Stream, Tries: s.Tries,
			Guards: s.Guards, PromptName: s.PromptName, PromptVersion: s.PromptVersion, Usage: s.Usage, Credits: s.Credits,
			GuardCredits: s.GuardCredits, Tags: s.Tags, Meta: s.Meta, Level: s.Level, HeldCredits: s.HeldCredits, Ceiling: s.Ceiling,
			Withheld: s.Withheld, StandsFor: s.StandsFor, sharedContent: (*sharedContent)(s.Content), ContentLeftOut: s.ContentLeftOut}
		// Tags and meta are the caller's own text, so they go with the content.
		if !link.Content {
			out.Spans[i].Tags, out.Spans[i].Meta = domain.Pairs{}, domain.Pairs{}
		}
		if end := s.At.Add(time.Duration(s.Ms) * time.Millisecond); end.After(sum.LastAt) {
			sum.LastAt = end
		}
		if s.Status == "error" {
			sum.Errors++
		}
		if s.Parent == "" && !rooted {
			rooted, sum.RootName, sum.RootKind = true, s.Name, s.Kind
		}
		// Only a call has a use of its own. A step that holds calls would count them twice.
		if s.Kind == "call" {
			sum.Calls++
			sum.InputToken += s.Usage.InputToken
			sum.OutputToken += s.Usage.OutputToken
			sum.Credits += s.Credits
		}
	}
	sum.Ms = sum.LastAt.Sub(sum.FirstAt).Milliseconds()
	out.Trace = sum
	for i, s := range tree.Scores {
		out.Scores[i] = sharedScore{s.Span, s.Name, s.ValueNumber, s.ValueText, s.Source, s.Comment, s.At}
	}
	return out
}

func noShare() error { return errs.New("trace_not_found") }

// follow finds the link that a request came with. Of the request it reads only the token in the path: no parameter and
// no credential says anything here. Every link that does not work is the same answer after the same work.
func (h *Handlers) follow(w http.ResponseWriter, r *http.Request) (store.Share, error) {
	for name, value := range map[string]string{
		"Cache-Control": "private, no-store", "Referrer-Policy": "no-referrer", "X-Robots-Tag": "noindex, nofollow, noarchive",
		"X-Content-Type-Options": "nosniff", "Content-Security-Policy": "sandbox; default-src 'none'",
	} {
		w.Header().Set(name, value)
	}
	hash, ok := domain.ShareHash(r.PathValue("token"))
	if !ok {
		return store.Share{}, noShare()
	}
	now := h.Clock.Now().Unix()
	count, err := h.Opened.Incr(r.Context(), cache.Key("saga", "rate", "shared_all", strconv.FormatInt(now/60, 10)), 2*time.Minute)
	if err != nil {
		return store.Share{}, err
	}
	if count > openedByAll {
		return store.Share{}, errs.New("rate_limited", map[string]any{"retry_after": int(60 - now%60)})
	}
	link, err := h.Shares.Open(r.Context(), hash)
	if errors.Is(err, store.ErrNoShare) {
		return store.Share{}, noShare()
	}
	if err != nil {
		return store.Share{}, fault(err)
	}
	return link, nil
}

func full() error { return errs.New("rate_limited", map[string]any{"retry_after": retrySoon}) }

// inTime gives an answer a time to be sent in. After it the connection is cut, so that nobody holds an answer, and a
// place, by not reading.
func (h *Handlers) inTime(w http.ResponseWriter, send func() error) error {
	most := h.AnswerTime
	if most == 0 {
		most = sharedTime
	}
	conn := http.NewResponseController(w)
	_ = conn.SetWriteDeadline(time.Now().Add(most))
	err := send()
	if err == nil {
		// All of it goes out while the time still runs.
		_ = conn.Flush()
	}
	// The next request on the connection has its own time.
	_ = conn.SetWriteDeadline(time.Time{})
	return err
}

func (h *Handlers) getShared(w http.ResponseWriter, r *http.Request) error {
	link, err := h.follow(w, r)
	if err != nil {
		return err
	}
	leave, ok := h.traces.enter(link.ID, treesOfOne, treesOfAll)
	if !ok {
		return full()
	}
	// The place is for building the answer, and is given back before it goes to the network: who reads slowly holds
	// bytes, which have a bound of their own, and no place.
	leave = sync.OnceFunc(leave)
	defer leave()
	tree, err := h.Traces.Shared(r.Context(), link.Trace, link.Content, link.SeenTo, link.CreatedAt)
	if err != nil {
		return err
	}
	if tree == nil {
		return noShare()
	}
	body, err := json.Marshal(showShared(tree, link))
	if err != nil {
		return err
	}
	body = domain.HideIDs(body)
	release, ok := h.answers.hold(link.ID, len(body))
	if !ok {
		return full()
	}
	defer release()
	leave()
	return h.inTime(w, func() error {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		// Who asked has left, or was too slow. There is nobody to tell.
		_, _ = w.Write(body)
		return nil
	})
}

// getSharedMedia sends a file that the trace of a link names, and no other one.
func (h *Handlers) getSharedMedia(w http.ResponseWriter, r *http.Request) error {
	link, err := h.follow(w, r)
	if err != nil {
		return err
	}
	sha := r.PathValue("sha256")
	if !link.Content || !hashForm.MatchString(sha) {
		return noShare()
	}
	leave, ok := h.files.enter(link.ID, filesOfOne, filesOfAll)
	if !ok {
		return full()
	}
	defer leave()
	refers, err := h.Traces.Refers(r.Context(), link.Trace, sha, link.SeenTo)
	if err != nil {
		return err
	}
	if !refers {
		return noShare()
	}
	err = h.inTime(w, func() error { return h.sendFile(w, r, sha) })
	if errs.Is(err, "not_found") {
		return noShare()
	}
	return err
}
