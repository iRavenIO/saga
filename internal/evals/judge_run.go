package evals

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/ingest"
	"github.com/iRavenIO/saga/internal/store"
)

// spansAtOnce is the most spans one round of a judge looks at.
const spansAtOnce = 200

// lastID comes after every id of a trace, whose signs all come before it.
const lastID = "~"

// passes tells whether a judge goes on after this error: it is one of this span alone. After any other the next span
// would end the same way, so the judge stops and comes back to this one.
func passes(err error) bool {
	return err == nil || errors.Is(err, errCall) || errors.Is(err, errUnreadable) || errors.Is(err, errValue) ||
		errs.Is(err, "invalid_request") || errs.Is(err, "version_conflict")
}

// JudgeRound lets one judge score what was written since it last looked. It moves on only past spans that it has handled,
// so nothing is left out when the ceiling is reached or the copy stops; a span that is scored twice has one score.
func (h *Handlers) JudgeRound(ctx context.Context, j store.Judge) error {
	if on, err := h.On(ctx); err != nil || !on {
		return err
	}
	now := h.Clock.Now()
	if !j.Enabled || j.Sample == 0 || !h.Kept() || j.PausedUntil != nil && now.UnixMilli() < *j.PausedUntil {
		return nil
	}
	if err := h.Huginn.HasKey(ctx); err != nil {
		if errs.Is(err, "evals_key_missing") {
			return nil
		}
		return err
	}
	config, err := h.Configs.Get(ctx, j.Config)
	if err != nil {
		return err
	}
	at, err := h.Judges.Place(ctx, j.ID)
	if err != nil {
		return err
	}
	to := now.Add(-settled).Truncate(time.Millisecond)
	if !at.At.Before(to) {
		return nil
	}
	spans, err := h.Traces.ToJudge(ctx, j.Filter, chq.Place(at), to, j.Sample, spansAtOnce)
	if err != nil {
		return err
	}
	abreast := max(h.Parallel(), 1)
	for from := 0; from < len(spans); from += abreast {
		part := spans[from:min(from+abreast, len(spans))]
		failed := make([]error, len(part))
		var all sync.WaitGroup
		for i, span := range part {
			all.Go(func() { failed[i] = h.judge(ctx, j, config, span) })
		}
		all.Wait()
		for i, err := range failed {
			if passes(err) {
				at = store.JudgePlace(part[i].Place)
				continue
			}
			return h.halt(ctx, j, at, err)
		}
		if err := h.Judges.Move(ctx, j, at, nil); err != nil {
			return err
		}
	}
	if len(spans) < spansAtOnce {
		return h.Judges.Move(ctx, j, store.JudgePlace{At: to, Trace: lastID}, nil)
	}
	return nil
}

// halt keeps how far a judge came, and until when it waits when the ceiling is why.
func (h *Handlers) halt(ctx context.Context, j store.Judge, at store.JudgePlace, why error) error {
	ctx = context.WithoutCancel(ctx)
	var ceiling *Ceiling
	if !errors.As(why, &ceiling) {
		if err := h.Judges.Move(ctx, j, at, nil); err != nil {
			return err
		}
		return why
	}
	until := ceiling.ResetsAt.UnixMilli()
	if err := h.Judges.Move(ctx, j, at, &until); err != nil {
		return err
	}
	return h.overBudget(ctx, ceiling)
}

// judge scores one span.
func (h *Handlers) judge(ctx context.Context, j store.Judge, c store.ScoreConfig, span chq.Text) error {
	v, err := h.try(ctx, j, c, subject{Trace: span.Trace, Span: span.Span}, span.Input, span.Output, "")
	if err == nil {
		err = h.judged(ctx, j, span.Trace, span.Span, v)
	}
	if err != nil && ctx.Err() == nil {
		h.Unjudged.Add(1)
		h.noteForm(ctx, j, err)
		logx.Event(ctx, "judge.no_score", logx.ID(j.ID), logx.ErrorKind(kindOf(err)))
	}
	return err
}

func kindOf(err error) logx.Word {
	var ceiling *Ceiling
	switch {
	case errors.As(err, &ceiling):
		return "ceiling"
	case errors.Is(err, errUnreadable):
		return "unreadable"
	case errors.Is(err, errValue):
		return "value"
	case errors.Is(err, errAway):
		return "gateway_away"
	case errs.Is(err, "evals_key_missing"):
		return "key"
	case errors.Is(err, errCall):
		return "call"
	}
	return "store"
}

// judged writes the score of a judge, with its reason as the comment.
func (h *Handlers) judged(ctx context.Context, j store.Judge, trace, span string, v verdict) error {
	_, err := h.Give(ctx, ingest.By{Source: "judge", Judge: j.ID}, []ingest.Given{{Trace: trace, Span: span, Config: j.Config,
		Value: json.RawMessage(v.Value), Comment: v.Reason}})
	if err == nil {
		h.Judged.Add(1)
	}
	return err
}
