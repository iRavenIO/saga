package evals

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/iRavenIO/odin/pkg/errs"
)

const (
	callTime   = 120 * time.Second
	mostAnswer = 8 << 20
	// againTimes is how often a call that came too fast is sent again, and againWait the longest wait before that.
	againTimes = 3
	againWait  = 30 * time.Second
	// unknownReset is how long a ceiling is taken to last when Huginn does not say it.
	unknownReset = time.Hour
)

var (
	// errAway says that Huginn did not answer at all, so the next call will not do better.
	errAway = errors.New("evals: the gateway does not answer")
	// errCall says that this one call failed.
	errCall = errors.New("evals: the call failed")
)

// Ceiling says that the ceiling of the key is reached, and until when.
type Ceiling struct{ ResetsAt time.Time }

func (e *Ceiling) Error() string { return "evals: the ceiling of the key is reached" }

// Huginn calls models through the public door of Huginn, as any program does.
type Huginn struct {
	BaseURL string
	// Key gives saga.evals.key, and nothing when it is not set.
	Key    func(ctx context.Context) ([]byte, error)
	Client *http.Client
}

// NewHuginn makes the client. It follows no redirect: the key would go with it.
func NewHuginn(base string, key func(ctx context.Context) ([]byte, error)) *Huginn {
	return &Huginn{BaseURL: base, Key: key, Client: &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

// call is what one call of Saga asks for. Purpose is experiment or judge, and stands in the tag saga.
type call struct {
	Purpose, Model, Provider, Prompt string
	Body                             any
	// Of is what a judge judges.
	Of subject
}

// subject names what a judge judges: a span of a trace, or a dataset item with the trace of the call that answered it.
type subject struct{ Trace, Span, Item string }

type reply struct {
	// Call is the id of the call, and of its trace.
	Call string
	Body []byte
	Ms   uint32
}

func keyMissing(reason string) error {
	return errs.New("evals_key_missing", map[string]any{"reason": reason})
}

// HasKey tells whether the key for evaluations is set, and refuses with evals_key_missing when it is not.
func (g *Huginn) HasKey(ctx context.Context) error {
	key, err := g.Key(ctx)
	defer clear(key)
	if err == nil && len(key) == 0 {
		return keyMissing("unset")
	}
	return err
}

// Call sends one call and waits for its answer. An error holds nothing of the call or of the answer.
func (g *Huginn) Call(ctx context.Context, c call) (reply, error) {
	body, err := json.Marshal(c.Body)
	if err != nil {
		return reply{}, errCall
	}
	for try := 0; ; try++ {
		out, wait, err := g.once(ctx, c, body)
		if wait == 0 || try == againTimes {
			return out, err
		}
		select {
		case <-ctx.Done():
			return reply{}, ctx.Err()
		case <-time.After(min(wait, againWait)):
		}
	}
}

func (g *Huginn) once(ctx context.Context, c call, body []byte) (out reply, wait time.Duration, err error) {
	key, err := g.Key(ctx)
	if err != nil {
		return out, 0, err
	}
	defer clear(key)
	if len(key) == 0 {
		return out, 0, keyMissing("unset")
	}
	bounded, cancel := context.WithTimeout(ctx, callTime)
	defer cancel()
	r, err := http.NewRequestWithContext(bounded, http.MethodPost, g.BaseURL+"/huginn/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return out, 0, errAway
	}
	r.Header.Set("Authorization", "Bearer "+string(key))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("odin-tag-saga", c.Purpose)
	// No answer comes from a cache or goes into one: two tries of an item are two answers.
	r.Header.Set("odin-cache", "no-store")
	// A judge is sent the text of what it judges. No copy of it is kept: its record holds the facts of the call and
	// names what was judged.
	if c.Purpose == "judge" {
		r.Header.Set("odin-trace", "facts")
		for name, value := range map[string]string{"odin-tag-judged_trace": c.Of.Trace, "odin-tag-judged_span": c.Of.Span,
			"odin-tag-judged_item": c.Of.Item} {
			if value != "" {
				r.Header.Set(name, value)
			}
		}
	}
	for name, value := range map[string]string{"odin-model": c.Model, "odin-provider": c.Provider, "odin-prompt": c.Prompt} {
		if value != "" {
			r.Header.Set(name, value)
		}
	}
	began := time.Now()
	answer, err := g.Client.Do(r)
	// What the client says can hold the address, so it is not passed on.
	switch {
	case ctx.Err() != nil:
		return out, 0, ctx.Err()
	case bounded.Err() != nil:
		return out, 0, errCall
	case err != nil:
		return out, 0, errAway
	}
	defer func() { _ = answer.Body.Close() }()
	out.Call = answer.Header.Get("odin-call-id")
	out.Body, err = io.ReadAll(io.LimitReader(answer.Body, mostAnswer+1))
	out.Ms = uint32(min(time.Since(began).Milliseconds(), callTime.Milliseconds()))
	if ctx.Err() != nil {
		return out, 0, ctx.Err()
	}
	if err != nil || len(out.Body) > mostAnswer {
		return out, 0, errCall
	}
	if answer.StatusCode == http.StatusOK {
		return out, 0, nil
	}
	var said struct {
		Error struct {
			Code    string `json:"code"`
			Details struct {
				ResetsAt time.Time `json:"resets_at"`
			} `json:"details"`
		} `json:"error"`
	}
	_ = json.Unmarshal(out.Body, &said)
	switch code := said.Error.Code; {
	case answer.StatusCode == http.StatusUnauthorized:
		return out, 0, keyMissing("refused")
	case code == "ceiling_reached":
		until := said.Error.Details.ResetsAt
		if now := time.Now(); !until.After(now) {
			until = now.Add(unknownReset)
		}
		return out, 0, &Ceiling{until.UTC()}
	case code == "rate_limited":
		seconds, _ := strconv.Atoi(answer.Header.Get("Retry-After"))
		return out, time.Duration(max(seconds, 1)) * time.Second, errCall
	case answer.StatusCode == http.StatusServiceUnavailable:
		return out, 0, errAway
	}
	return out, 0, errCall
}
