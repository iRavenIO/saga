package ingest

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"regexp"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
)

const (
	mostScores     = 50
	mostScoreBytes = 1 << 20
	mostScoreName  = 60
	mostComment    = 2000
	// scoreTries is how often scores are judged again because a config changed meanwhile.
	scoreTries = 3
)

var scoreFields = map[string]bool{"trace": true, "span": true, "config": true, "name": true, "value": true, "comment": true}

type score struct {
	Trace   string          `json:"trace"`
	Span    string          `json:"span"`
	Config  string          `json:"config"`
	Name    string          `json:"name"`
	Value   json.RawMessage `json:"value"`
	Comment string          `json:"comment"`
}

func readScore(raw json.RawMessage) (score, error) {
	var s score
	if err := known(raw, scoreFields); err != nil {
		return s, err
	}
	if json.Unmarshal(raw, &s) != nil {
		return s, &domain.Invalid{Field: "record", Rule: "type"}
	}
	switch {
	case !domain.ValidID(s.Trace):
		return s, &domain.Invalid{Field: "trace", Rule: "id"}
	case s.Span != "" && !domain.ValidID(s.Span):
		return s, &domain.Invalid{Field: "span", Rule: "id"}
	case s.Config != "" && s.Name != "":
		return s, &domain.Invalid{Field: "name", Rule: "config"}
	case s.Config == "" && (s.Name == "" || utf8.RuneCountInString(s.Name) > mostScoreName):
		return s, &domain.Invalid{Field: "name", Rule: "length"}
	// A name is a fact that every reader sees, as a tag is, so it holds no address, whatever the level. A tag with
	// one is dropped; a score is nothing without its name, so it is refused.
	case domain.HasAddress(s.Name):
		return s, &domain.Invalid{Field: "name", Rule: "address"}
	case utf8.RuneCountInString(s.Comment) > mostComment:
		return s, &domain.Invalid{Field: "comment", Rule: "length"}
	}
	return s, nil
}

// By is who gives scores: the source, the person or the key in Author, the application that a
// person used in App, and the judge in Judge. All of it is in the id of a score, so nobody replaces a score that somebody
// else gave, and an application none that another one gave for the same person.
type By struct {
	Source, Author, App, Judge string
}

// giver says who a caller of the route is, and is refused when that cannot be said. It comes from the credential alone.
func giver(c credential.Caller) (By, error) {
	switch {
	case c.User == "" && c.Key != "":
		return By{Source: "api", Author: c.Key}, nil
	case c.User == "":
		return By{}, errs.New("forbidden")
	case c.App && c.Client == "":
		// Without its name its scores would be those the person gave without an application.
		return By{}, errs.New("forbidden")
	case c.App:
		return By{Source: "user", Author: c.User, App: c.Client}, nil
	case c.Kind == credential.User && authz.RoleHolds(c.Role, "saga.scores.write"):
		return By{Source: "review", Author: c.User}, nil
	}
	return By{Source: "user", Author: c.User}, nil
}

// postScores writes the scores in one insert. A user scores their own traces only; a member who may write scores
// scores any, as a reviewer.
//
// A user's score on a trace that is not theirs, or not stored yet, is dropped and counted, and the answer is the one
// for a score that is kept. A refusal would tell a user who named a trace on a call that it is another's. The same
// questions and writes are made in every case, so the time does not tell it either.
func (h *Handlers) postScores(w http.ResponseWriter, r *http.Request) error {
	var list []score
	err := readList(r, "scores", mostScores, mostScoreBytes, func(i int, raw json.RawMessage) error {
		s, err := readScore(raw)
		list = append(list, s)
		return refusal("invalid_request", i, err)
	})
	if err != nil {
		return err
	}
	by, err := giver(credential.From(r.Context()))
	if err != nil {
		return err
	}
	ids, err := h.give(r.Context(), by, list)
	if err != nil {
		return err
	}
	status := http.StatusCreated
	if by.Source == "user" {
		status = http.StatusAccepted
	}
	return httpx.JSON(w, status, map[string][]string{"ids": ids})
}

// Given is a score that a reviewer or a judge gives by a config.
type Given struct {
	Trace, Span, Config string
	Value               json.RawMessage
	Comment             string
}

// Give writes scores by the rules of the route, for a reviewer and for a judge.
func (h *Handlers) Give(ctx context.Context, by By, given []Given) ([]string, error) {
	list := make([]score, len(given))
	for i, g := range given {
		list[i] = score{Trace: g.Trace, Span: g.Span, Config: g.Config, Value: g.Value, Comment: g.Comment}
		if utf8.RuneCountInString(g.Comment) > mostComment {
			return nil, refusal("invalid_request", i, &domain.Invalid{Field: "comment", Rule: "length"})
		}
	}
	return h.give(ctx, by, list)
}

func (h *Handlers) give(ctx context.Context, by By, list []score) ([]string, error) {
	days := h.ContentDays()
	if days <= 0 {
		return nil, noSettings()
	}
	stored, err := h.stored(ctx, list)
	if err != nil {
		return nil, err
	}
	if err := h.maskComments(ctx, list); err != nil {
		return nil, err
	}
	rows, err := h.judged(ctx, list, by)
	if err != nil {
		return nil, err
	}
	ids, now := make([]string, len(rows)), h.Clock.Now()
	dropped, commented := 0, []string{}
	for i, v := range rows {
		ids[i] = v.ID
		if v.Comment != "" {
			commented = append(commented, v.Trace)
		}
		trace, there := stored[v.Trace]
		if by.Source == "user" && (trace.Owner != chq.OwnerOf(by.Author, "") || !trace.RowUntil.After(now)) {
			// An insert that keeps nothing takes the time of one that does. All these rows are one to the store, and
			// nothing of the request is in it.
			rows[i] = chq.NewScore{At: v.At, CommentUntil: now, CommentMost: now, Removed: true}
			dropped++
			continue
		}
		// A comment ends with the content of its trace, and never later than content that begins now. When that is
		// past it is not shown, but newer content can still come.
		rows[i].CommentMost = until(now, days)
		rows[i].CommentUntil = rows[i].CommentMost
		if there && trace.ContentUntil.Before(rows[i].CommentUntil) {
			rows[i].CommentUntil = trace.ContentUntil
		}
	}
	if err := h.Scores.Scores(ctx, h.Tenant, rows); err != nil {
		return nil, storeFailed(ctx, "trace", err)
	}
	h.Dropped.Add(int64(dropped))
	if len(commented) > 0 {
		// The trace can have changed since it was asked for, and its content can end at another time. This is asked for
		// the traces of dropped scores too, so that it does not tell which were dropped.
		slices.Sort(commented)
		if err := h.Scores.EndComments(ctx, h.Tenant, slices.Compact(commented)); err != nil {
			return nil, storeFailed(ctx, "trace", err)
		}
	}
	return ids, nil
}

var scoreForm = regexp.MustCompile(`^scr_[0-9a-hjkmnp-tv-z]{26}$`)

// deleteScore takes a score away, whoever gave it. Only a member or a key of the installation that may write scores comes
// here: an application and a key that acts for a user are refused whatever they hold, so none removes a score, not even its own.
func (h *Handlers) deleteScore(w http.ResponseWriter, r *http.Request) error {
	if c := credential.From(r.Context()); c.App || c.Kind == credential.Key && c.User != "" {
		return errs.New("forbidden")
	}
	id, query := r.PathValue("id"), r.URL.Query()
	traces := query["trace"]
	if len(traces) != 1 || len(query) != 1 {
		return httpx.Invalid("trace")
	}
	if !scoreForm.MatchString(id) || !domain.ValidID(traces[0]) {
		return errs.New("not_found")
	}
	there, err := h.Scores.RemoveScore(r.Context(), h.Tenant, traces[0], id, h.Clock.Now())
	if err != nil {
		return storeFailed(r.Context(), "trace", err)
	}
	if !there {
		return errs.New("not_found")
	}
	return httpx.NoContent(w)
}

// stored gives the traces that the scores name and that have a row, also one whose time is over and that the store
// has not removed yet.
func (h *Handlers) stored(ctx context.Context, list []score) (map[string]chq.Owned, error) {
	var traces []string
	for _, s := range list {
		traces = append(traces, s.Trace)
	}
	slices.Sort(traces)
	stored, err := h.Scores.Owners(ctx, h.Tenant, slices.Compact(traces))
	if err != nil {
		return nil, storeFailed(ctx, "trace", err)
	}
	return stored, nil
}

// maskComments treats a comment as content, which it can quote: it is kept only at the level content, masked. One
// that no mask can read is dropped.
func (h *Handlers) maskComments(ctx context.Context, list []score) error {
	if !h.keepsContent() {
		for i := range list {
			list[i].Comment = ""
		}
		return nil
	}
	if !slices.ContainsFunc(list, func(s score) bool { return s.Comment != "" }) {
		return nil
	}
	masks, stamp, err := h.Masks(ctx)
	if err != nil {
		return storeFailed(ctx, "small", err)
	}
	for i := range list {
		if list[i].Comment != "" {
			list[i].Comment = maskComment(ctx, masks, list[i].Comment)
		}
	}
	if _, now, err := h.Masks(ctx); err != nil || now != stamp {
		return errs.New("store_unavailable", map[string]any{"store": "small"})
	}
	return nil
}

// maskComment gives nothing when a mask panics. The value of the panic can hold the text, so it goes no further.
func maskComment(ctx context.Context, masks Masker, text string) (out string) {
	defer func() {
		if recover() != nil {
			out = ""
			logx.Event(ctx, "ingest.comment_unmasked", logx.ErrorKind("panic"))
		}
	}()
	out, _, readable := masks.Apply(text, 4*mostComment, false, false)
	if !readable {
		return ""
	}
	return out
}

// judged holds every value to its config and gives the rows. The configs are held before anything is written: when
// one changed since it was read, all is judged again by the new one.
func (h *Handlers) judged(ctx context.Context, list []score, by By) ([]chq.NewScore, error) {
	var ids, names []string
	for _, s := range list {
		if s.Config != "" {
			ids = append(ids, s.Config)
		} else {
			names = append(names, s.Name)
		}
	}
	for range scoreTries {
		found, err := h.Configs.Find(ctx, ids, names)
		if err != nil {
			return nil, storeFailed(ctx, "small", err)
		}
		rows, used, err := rowsOf(list, found, by, h.Tenant, h.Clock.Now().UTC().Truncate(time.Millisecond))
		if err != nil {
			return nil, err
		}
		held := true
		for _, c := range used {
			if held, err = h.Configs.Hold(ctx, c); err != nil {
				return nil, storeFailed(ctx, "small", err)
			}
			if !held {
				break
			}
		}
		if held {
			return rows, nil
		}
	}
	return nil, errs.New("version_conflict")
}

// rowsOf makes the rows, and gives the configs they use. A free score with the name of a config is one of that
// config, or it would pass by its bounds.
func rowsOf(list []score, found []store.ScoreConfig, by By, tenant string, at time.Time) (rows []chq.NewScore,
	used map[string]store.ScoreConfig, err error) {
	used = map[string]store.ScoreConfig{}
	seen := map[string]bool{}
	for i, s := range list {
		refuse := func(field, rule string) error {
			return refusal("invalid_request", i, &domain.Invalid{Field: field, Rule: rule})
		}
		rule, of := domain.ScoreRule{Type: domain.ScoreNumber}, "name:"+s.Name
		at := slices.IndexFunc(found, func(c store.ScoreConfig) bool {
			return s.Config != "" && c.ID == s.Config || s.Config == "" && c.Name == s.Name
		})
		if at < 0 && s.Config != "" {
			return nil, nil, refuse("config", "unknown")
		}
		if at >= 0 {
			c := found[at]
			used[c.ID] = c
			rule = domain.ScoreRule{Type: c.Type, Least: c.Min, Most: c.Max, Categories: c.Categories}
			s.Config, s.Name, of = c.ID, c.Name, "config:"+c.ID
		}
		number, text, broken := rule.Read(s.Value)
		if broken != "" {
			return nil, nil, refuse("value", broken)
		}
		id := scoreID(tenant, s.Trace, s.Span, of, by)
		if seen[id] {
			return nil, nil, refuse("name", "twice")
		}
		seen[id] = true
		rows = append(rows, chq.NewScore{ID: id, Trace: s.Trace, Span: s.Span, Config: s.Config, Name: s.Name,
			Number: number, Text: text, Source: by.Source, Author: by.Author, App: by.App, Judge: by.Judge, Comment: s.Comment})
	}
	for i := range rows {
		rows[i].At = at
	}
	return rows, used, nil
}

// scoreID is the same for the same giver, trace, span and config or name. So a score that is sent again, or given
// anew, takes the place of the one before and is not counted twice. The application and the judge are parts of it only
// when there is one: so the scores from before keep their ids. Their places are fixed, so one never reads as the other.
func scoreID(tenant, trace, span, of string, by By) string {
	parts := []string{tenant, trace, span, of, by.Source, by.Author}
	if by.App != "" || by.Judge != "" {
		parts = append(parts, by.App)
	}
	if by.Judge != "" {
		parts = append(parts, by.Judge)
	}
	b, _ := json.Marshal(parts)
	sum := sha256.Sum256(b)
	const letters = "0123456789abcdefghjkmnpqrstvwxyz"
	id := make([]byte, 26)
	for i := range id {
		id[i] = letters[sum[i]&31]
	}
	id[0] = letters[sum[0]&7]
	return "scr_" + string(id)
}
