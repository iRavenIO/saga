package domain

import (
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Filter is the one filter of lists, search, the live page, saved views, exports, alert rules, review queues
// and judges. An empty field lets everything pass.
type Filter struct {
	From       time.Time         `json:"from,omitzero"`
	To         time.Time         `json:"to,omitzero"`
	User       string            `json:"user,omitempty"`
	Session    string            `json:"session,omitempty"`
	Name       []string          `json:"name,omitempty"`
	Model      []string          `json:"model,omitempty"`
	Provider   []string          `json:"provider,omitempty"`
	Status     string            `json:"status,omitempty"`
	Code       []string          `json:"code,omitempty"`
	Kind       string            `json:"kind,omitempty"`
	Tags       map[string]string `json:"tags,omitempty"`
	MinCredits *uint64           `json:"min_credits,omitempty"`
	MaxCredits *uint64           `json:"max_credits,omitempty"`
	MinMs      *uint64           `json:"min_ms,omitempty"`
	MaxMs      *uint64           `json:"max_ms,omitempty"`
	Score      *ScoreFilter      `json:"score,omitempty"`
	Q          string            `json:"q,omitempty"`
}

// StatusRefused is the status of a filter that passes a trace in which a step was refused, and StatusFailed
// of one in which a step ended in an error and none was refused.
const (
	StatusRefused = "refused"
	StatusFailed  = "failed"
)

// Refusals are the codes with which a step was refused, the one definition of it.
var Refusals = []string{"ceiling_reached", "rule_refused", "guard_refused", "guard_failed", "rate_limited"}

// Refused says whether the step was refused.
func (s Facts) Refused() bool { return s.Status == "error" && slices.Contains(Refusals, s.Code) }

// ScoreFilter passes a trace that has a score of this name above or below the value.
type ScoreFilter struct {
	Name  string  `json:"name"`
	Op    string  `json:"op"`
	Value float64 `json:"value"`
}

// The bounds of a filter.
const (
	maxValues = 100
	maxQuery  = 1000
)

// ValidID tells whether a text has the form of a trace id or a span id.
func ValidID(id string) bool { return spanID.MatchString(id) }

// Check gives the name of the first field that breaks a rule, or "". The name is from a fixed list: nothing of
// the filter is in it.
func (f Filter) Check() string {
	short := func(s ...string) bool {
		return !slices.ContainsFunc(s, func(v string) bool { return len(v) > maxText })
	}
	list := func(l []string) bool { return len(l) <= maxValues && short(l...) }
	switch {
	case !f.From.IsZero() && !f.To.IsZero() && !f.From.Before(f.To):
		return "from"
	case !short(f.User):
		return "user"
	case !short(f.Session):
		return "session"
	case !list(f.Name):
		return "name"
	case !list(f.Model):
		return "model"
	case !list(f.Provider):
		return "provider"
	case f.Status != "" && f.Status != "ok" && f.Status != "error" && f.Status != StatusRefused && f.Status != StatusFailed:
		return "status"
	case !list(f.Code):
		return "code"
	case !short(f.Kind):
		return "kind"
	case len(f.Tags) > maxPairs:
		return "tags"
	case f.Score != nil && (f.Score.Name == "" || !short(f.Score.Name) || f.Score.Op != "above" && f.Score.Op != "below" ||
		math.IsNaN(f.Score.Value) || math.IsInf(f.Score.Value, 0)):
		return "score"
	case len(f.Q) > maxQuery:
		return "q"
	}
	for k, v := range f.Tags {
		if !pairName.MatchString(k) || !short(v) {
			return "tags"
		}
	}
	return ""
}

// ParseFilter reads a filter from a query string. The second result is the name of the field that was refused,
// or "query" for a name that no filter has: the name a caller sent is never given back.
func ParseFilter(q url.Values) (Filter, string) {
	var f Filter
	for key, values := range q {
		one := values[0]
		many := len(values) > 1
		when := func(to *time.Time) bool {
			t, err := time.Parse(time.RFC3339Nano, one)
			*to = t.UTC()
			return err == nil && !many && t.Year() >= 1970 && t.Year() < 2200
		}
		count := func(to **uint64) bool {
			n, err := strconv.ParseUint(one, 10, 63)
			*to = &n
			return err == nil && !many
		}
		text := func(to *string) bool {
			*to = one
			return !many
		}
		ok, field := true, key
		switch key {
		case "from":
			ok = when(&f.From)
		case "to":
			ok = when(&f.To)
		case "user":
			ok = text(&f.User)
		case "session":
			ok = text(&f.Session)
		case "name":
			f.Name = values
		case "model":
			f.Model = values
		case "provider":
			f.Provider = values
		case "status":
			ok = text(&f.Status)
		case "code":
			f.Code = values
		case "kind":
			ok = text(&f.Kind)
		case "min_credits":
			ok = count(&f.MinCredits)
		case "max_credits":
			ok = count(&f.MaxCredits)
		case "min_ms":
			ok = count(&f.MinMs)
		case "max_ms":
			ok = count(&f.MaxMs)
		case "q":
			ok = text(&f.Q)
		default:
			if name, found := strings.CutPrefix(key, "tag."); found {
				if f.Tags == nil {
					f.Tags = map[string]string{}
				}
				f.Tags[name], field, ok = one, "tags", !many
				break
			}
			rest, found := strings.CutPrefix(key, "score.")
			if !found {
				return Filter{}, "query"
			}
			dot := strings.LastIndexByte(rest, '.')
			value, err := strconv.ParseFloat(one, 64)
			// One score at most, as the filter holds one.
			if dot < 0 || err != nil || many || f.Score != nil {
				return Filter{}, "score"
			}
			f.Score = &ScoreFilter{Name: rest[:dot], Op: rest[dot+1:], Value: value}
		}
		if !ok {
			return Filter{}, field
		}
	}
	if field := f.Check(); field != "" {
		return Filter{}, field
	}
	return f, ""
}

// Match tells whether one span passes the filter, for the live stream. The answer is the one a list would give
// for a trace that holds this span and no other (chq has the list; app holds the two against each other). A
// span cannot answer a score, nor a word of the content, so a filter with one of them passes nothing. Ms,
// credits and status are the span's own and not the sums of its trace. The tenant is not looked at.
func (f Filter) Match(s Facts) bool {
	if s.Kind != KindCall {
		s.Credits = 0 // only what Huginn measured is in the total of a trace
	}
	// A list compares times in whole milliseconds.
	at := s.At.UnixMilli()
	in := func(l []string, v string) bool { return len(l) == 0 || v != "" && slices.Contains(l, v) }
	switch {
	case f.Score != nil || f.Q != "",
		!f.From.IsZero() && at < f.From.UnixMilli(),
		!f.To.IsZero() && at >= f.To.UnixMilli(),
		f.User != "" && s.User != f.User,
		f.Session != "" && s.Session != f.Session,
		!in(f.Name, s.Name), !in(f.Model, s.Model), !in(f.Provider, s.Provider),
		f.Status == "ok" && s.Status == "error",
		f.Status == "error" && s.Status != "error",
		f.Status == StatusRefused && !s.Refused(),
		f.Status == StatusFailed && (s.Status != "error" || s.Refused()),
		len(f.Code) > 0 && (s.Status != "error" || !in(f.Code, s.Code)),
		f.Kind != "" && s.Kind != f.Kind,
		f.MinCredits != nil && s.Credits < *f.MinCredits,
		f.MaxCredits != nil && s.Credits > *f.MaxCredits,
		f.MinMs != nil && uint64(s.Ms) < *f.MinMs,
		f.MaxMs != nil && uint64(s.Ms) > *f.MaxMs:
		return false
	}
	for name, want := range f.Tags {
		if v, ok := s.Tags[name]; !ok || v != want {
			return false
		}
	}
	return true
}
