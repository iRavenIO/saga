// Package domain holds the types and rules of Saga that touch no store and no HTTP.
package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/detect"
)

// Facts is everything of a span but its content. It is the only part
// that is published live.
type Facts struct {
	Tenant        string     `json:"tenant"`
	Trace         string     `json:"trace"`
	Span          string     `json:"span"`
	Parent        string     `json:"parent"`
	Session       string     `json:"session"`
	Kind          string     `json:"kind"`
	Name          string     `json:"name"`
	Source        string     `json:"source"`
	At            time.Time  `json:"at"`
	Ms            uint32     `json:"ms"`
	FirstMs       uint32     `json:"first_ms"`
	Status        string     `json:"status"`
	Code          string     `json:"code"`
	User          string     `json:"user"`
	Groups        Strings    `json:"groups"`
	Key           string     `json:"key"`
	Client        string     `json:"client"`
	Caller        string     `json:"caller"`
	ModelName     string     `json:"model_name"`
	Model         string     `json:"model"`
	Provider      string     `json:"provider"`
	Route         string     `json:"route"`
	Door          string     `json:"door"`
	Rule          string     `json:"rule"`
	Policy        string     `json:"policy"`
	Cached        bool       `json:"cached"`
	Stream        bool       `json:"stream"`
	Tries         Structured `json:"tries,omitempty"`
	Guards        Structured `json:"guards,omitempty"`
	PromptName    string     `json:"prompt_name"`
	PromptVersion uint32     `json:"prompt_version"`
	Usage         Usage      `json:"usage"`
	Credits       uint64     `json:"credits"`
	GuardCredits  uint64     `json:"guard_credits"`
	Tags          Pairs      `json:"tags"`
	Meta          Pairs      `json:"meta"`
	// What a call's ceilings held for it, and the cell that refused it, with no id. Withheld says that the
	// question of a refused call was never sent, and StandsFor how many refused calls the record is for.
	HeldCredits uint64   `json:"held_credits"`
	Ceiling     *Ceiling `json:"ceiling,omitempty"`
	Withheld    bool     `json:"withheld"`
	StandsFor   uint32   `json:"stands_for"`
}

// Ceiling is the kind of subject and the window of a ceiling.
type Ceiling struct {
	Kind   string `json:"kind"`
	Window string `json:"window"`
}

// Usage is the unit columns of a span.
type Usage struct {
	InputToken       uint64  `json:"input_token"`
	CachedInputToken uint64  `json:"cached_input_token"`
	CacheWriteToken  uint64  `json:"cache_write_token"`
	OutputToken      uint64  `json:"output_token"`
	ReasoningToken   uint64  `json:"reasoning_token"`
	Image            uint32  `json:"image"`
	AudioSecond      float32 `json:"audio_second"`
	VideoSecond      float32 `json:"video_second"`
	Character        uint64  `json:"character"`
	Request          uint32  `json:"request"`
}

// Span is one span as it arrives: its facts and its content.
type Span struct {
	Facts
	Input  string  `json:"input"`
	Output string  `json:"output"`
	Media  Strings `json:"media"`
	Cut    Strings `json:"cut"`
}

// Bounds of a record, so that it cannot take more than it should.
const (
	maxPairs      = 16
	maxList       = 256
	maxMedia      = 16
	maxText       = 256
	maxName       = 200
	maxStructured = 16 << 10
	// MaxMs is a day.
	MaxMs = 86_400_000
	// MaxAmount keeps the sums of a trace far from the end of their columns.
	MaxAmount = 1 << 50
	// MaxAhead is how far in the future the time of a span may lie.
	MaxAhead = 5 * time.Minute
)

// Invalid is why a span is refused. It names the field and the rule and holds nothing of the record.
type Invalid struct{ Field, Rule string }

func (e *Invalid) Error() string { return "span_invalid: " + e.Field + ": " + e.Rule }

func invalid(field, rule string) error { return &Invalid{field, rule} }

var errBound = errors.New("domain: more than is allowed")

// Strings is a list of at most 256 short texts.
type Strings []string

// UnmarshalJSON stops at the first element that is one too many, before it is kept.
func (s *Strings) UnmarshalJSON(b []byte) error {
	d := json.NewDecoder(bytes.NewReader(b))
	t, err := d.Token()
	if err != nil || t == nil {
		return err
	}
	if t != json.Delim('[') {
		return errors.New("domain: not a list")
	}
	out := Strings{}
	for d.More() {
		if len(out) == maxList {
			return errBound
		}
		var v string
		if err := d.Decode(&v); err != nil {
			return err
		}
		out = append(out, v)
	}
	*s = out
	return nil
}

var pairName = regexp.MustCompile(`^[a-z0-9_]{1,32}$`)

// Pairs are tags or meta: at most 16 pairs, a name of 1 to 32 of a-z0-9_, a value of at most 256 characters.
type Pairs map[string]string

// UnmarshalJSON checks each pair before the next is read. A name given twice counts twice.
func (p *Pairs) UnmarshalJSON(b []byte) error {
	d := json.NewDecoder(bytes.NewReader(b))
	t, err := d.Token()
	if err != nil || t == nil {
		return err
	}
	if t != json.Delim('{') {
		return errors.New("domain: not pairs")
	}
	out := Pairs{}
	for n := 0; d.More(); n++ {
		if n == maxPairs {
			return errBound
		}
		k, err := d.Token()
		if err != nil {
			return err
		}
		name, _ := k.(string)
		var v string
		if !pairName.MatchString(name) {
			return errBound
		}
		if err := d.Decode(&v); err != nil {
			return err
		}
		if utf8.RuneCountInString(v) > maxText {
			return errBound
		}
		out[name] = v
	}
	*p = out
	return nil
}

// Structured is the list of tries or of guards, kept as its JSON text of at most 16 KiB.
type Structured string

// UnmarshalJSON keeps a list as text.
func (s *Structured) UnmarshalJSON(b []byte) error {
	if string(b) == "null" {
		return nil
	}
	if len(b) > maxStructured || len(b) == 0 || b[0] != '[' {
		return errBound
	}
	*s = Structured(b)
	return nil
}

// MarshalJSON gives the list as it came.
func (s Structured) MarshalJSON() ([]byte, error) {
	if s == "" {
		return []byte("[]"), nil
	}
	return []byte(s), nil
}

// OneLine puts a space in the place of each control character and of each separator of lines or paragraphs. A fact
// stands in lists, logs and charts, where it must not begin a line of its own.
func OneLine(text string) string {
	return strings.Map(func(r rune) rune {
		if unicode.In(r, unicode.Cc, unicode.Zl, unicode.Zp) {
			return ' '
		}
		return r
	}, text)
}

var email, _ = detect.New(detect.Email, nil)

// dropAddresses removes each pair in whose name or value there is an email address.
func dropAddresses(p Pairs) {
	maps.DeleteFunc(p, func(name, value string) bool { return HasAddress(name) || HasAddress(value) })
}

// HasAddress tells whether there is an email address in a text.
func HasAddress(text string) bool { return len(detect.Find(text, email)) > 0 }

// Decode reads one record of the queue or of a route. The fields that have a type of their own are read one by
// one, so that the field that is wrong can be named.
func Decode(data []byte) (*Span, error) {
	s := &Span{}
	if err := json.Unmarshal(data, s); err != nil {
		var typed *json.UnmarshalTypeError
		if errors.As(err, &typed) && typed.Field != "" {
			return nil, invalid(typed.Field, "type")
		}
		var fields map[string]json.RawMessage
		if json.Unmarshal(data, &fields) != nil {
			return nil, invalid("record", "form")
		}
		for name, into := range map[string]json.Unmarshaler{"tags": new(Pairs), "meta": new(Pairs), "groups": new(Strings),
			"media": new(Strings), "cut": new(Strings), "tries": new(Structured), "guards": new(Structured), "at": new(time.Time)} {
			if v, ok := fields[name]; ok && into.UnmarshalJSON(v) != nil {
				return nil, invalid(name, "form")
			}
		}
		return nil, invalid("record", "form")
	}
	return s, nil
}

var (
	spanID = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,64}$`)
	// kinds are those that a program may send.
	kinds = []string{"agent", "tool", "retrieval", "step", "event", "custom"}
)

// KindCall is a call to a model. Only Huginn reports one.
const KindCall = "call"

// callID begins the id of every call of Huginn.
const callID = "cal_"

// ownTrace begins the id of a trace that Saga makes for one call of Huginn.
const ownTrace = "own_"

// OwnTrace is the trace of its own for this span: always the same one, so that a record that comes again is one row.
func OwnTrace(span string) string {
	sum := sha256.Sum256([]byte(span))
	return ownTrace + hex.EncodeToString(sum[:16])
}

// IsOwnTrace says whether Saga made this id. Nobody else may put a span there.
func IsOwnTrace(trace string) bool { return strings.HasPrefix(trace, ownTrace) }

// Validate applies the rules of a record. One that says nothing of its source comes from
// Huginn, whose record has neither source nor kind nor model_name; they are filled in.
// That each media reference is well formed and its object exists is checked by the task that keeps media.
func (s *Span) Validate(tenant string, now time.Time, factsDays int) error {
	if s.Tenant != "" && s.Tenant != tenant {
		return invalid("tenant", "installation")
	}
	s.Tenant = tenant
	if s.Source == "" {
		s.Source = "huginn"
	}
	if s.Source == "huginn" {
		if s.Kind == "" {
			s.Kind = KindCall
		}
		if s.ModelName == "" {
			s.ModelName = s.Name
		}
	}
	switch {
	case !spanID.MatchString(s.Trace):
		return invalid("trace", "id")
	case !spanID.MatchString(s.Span):
		return invalid("span", "id")
	case s.Parent != "" && !spanID.MatchString(s.Parent):
		return invalid("parent", "id")
	case s.Span == s.Parent:
		return invalid("span", "parent")
	case s.Source != "huginn" && s.Source != "api" && s.Source != "otlp":
		return invalid("source", "value")
	// Huginn names its calls so. A program that knew the id of a call could otherwise write a span in its place first.
	case s.Source != "huginn" && strings.HasPrefix(s.Span, callID):
		return invalid("span", "reserved")
	case s.Source != "huginn" && IsOwnTrace(s.Trace):
		return invalid("trace", "reserved")
	case s.Kind == KindCall && s.Source != "huginn", s.Kind != KindCall && !slices.Contains(kinds, s.Kind):
		return invalid("kind", "value")
	case s.Name == "" || utf8.RuneCountInString(s.Name) > maxName:
		return invalid("name", "length")
	case s.At.After(now.Add(MaxAhead)):
		return invalid("at", "future")
	// The year bound keeps the time within what the store can hold, whatever the setting says.
	case s.At.Before(now.AddDate(0, 0, -factsDays)) || s.At.Year() < 2000:
		return invalid("at", "old")
	case s.Ms > MaxMs:
		return invalid("ms", "range")
	case s.FirstMs > MaxMs:
		return invalid("first_ms", "range")
	case s.Status != "ok" && s.Status != "error":
		return invalid("status", "value")
	case len(s.Media) > maxMedia:
		return invalid("media", "count")
	}
	for _, text := range []*string{&s.Name, &s.Session, &s.Code, &s.ModelName, &s.Model, &s.Provider, &s.Route, &s.Door, &s.Rule,
		&s.Policy, &s.PromptName} {
		*text = OneLine(*text)
	}
	for _, p := range []Pairs{s.Tags, s.Meta} {
		for name, value := range p {
			p[name] = OneLine(value)
		}
		// A tag is a fact, which every reader sees, so it holds no address, whatever the level.
		dropAddresses(p)
	}
	for _, f := range []struct{ field, value string }{{"session", s.Session}, {"code", s.Code}, {"user", s.User},
		{"key", s.Key}, {"client", s.Client}, {"caller", s.Caller}, {"model_name", s.ModelName}, {"model", s.Model},
		{"provider", s.Provider}, {"route", s.Route}, {"door", s.Door}, {"rule", s.Rule}, {"policy", s.Policy},
		{"prompt_name", s.PromptName}} {
		if utf8.RuneCountInString(f.value) > maxText {
			return invalid(f.field, "length")
		}
	}
	if c := s.Ceiling; c != nil && (utf8.RuneCountInString(c.Kind) > maxText || utf8.RuneCountInString(c.Window) > maxText) {
		return invalid("ceiling", "length")
	}
	for _, g := range s.Groups {
		if utf8.RuneCountInString(g) > maxText {
			return invalid("groups", "length")
		}
	}
	u := s.Usage
	for _, v := range []uint64{u.InputToken, u.CachedInputToken, u.CacheWriteToken, u.OutputToken, u.ReasoningToken,
		u.Character, s.Credits, s.GuardCredits, s.HeldCredits} {
		if v > MaxAmount {
			return invalid("usage", "range")
		}
	}
	if u.AudioSecond < 0 || u.VideoSecond < 0 {
		return invalid("usage", "range")
	}
	return nil
}
