package chq

import (
	"context"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/iRavenIO/saga/internal/domain"
)

// Session is the sums of the traces of one session.
type Session struct {
	Session string    `json:"session"`
	User    string    `json:"user"`
	FirstAt time.Time `json:"first_at"`
	LastAt  time.Time `json:"last_at"`
	Traces  uint64    `json:"traces"`
	Credits uint64    `json:"credits"`
}

// User is the sums of the traces of one user.
type User struct {
	User    string    `json:"user"`
	Traces  uint64    `json:"traces"`
	Credits uint64    `json:"credits"`
	LastAt  time.Time `json:"last_at"`
	Scores  []Average `json:"scores"`
}

// Average is the mean of the number scores of one name.
type Average struct {
	Name    string  `json:"name"`
	Average float64 `json:"average"`
	Count   uint64  `json:"count"`
}

// Sessions gives the sessions of the traces that pass the filter, the one last used first. The sums are over
// those traces.
func (r *Reader) Sessions(ctx context.Context, f domain.Filter, after *After, limit int) ([]Session, error) {
	var a args
	q := "SELECT session, argMin(user, (user = '', first_at, trace)), min(first_at), max(last_at) AS ended," +
		" count(), sum(credits) FROM {saga}.trace FINAL WHERE " + where(&a, r.Tenant, r.Clock.Now(), f) +
		" AND session != '' GROUP BY session"
	if after != nil {
		q += " HAVING (ended, session) < (" + a.instant(after.At) + ", " + a.text(after.ID) + ")"
	}
	q += " ORDER BY ended DESC, session DESC LIMIT " + a.number(uint64(limit))
	out := []Session{}
	err := r.each(ctx, q, a, func(rows driver.Rows) error {
		var s Session
		err := rows.Scan(&s.Session, &s.User, &s.FirstAt, &s.LastAt, &s.Traces, &s.Credits)
		out = append(out, s)
		return err
	})
	return out, err
}

// SessionTraces gives the traces of one session in order of time, at most most.
func (r *Reader) SessionTraces(ctx context.Context, session string, most int) ([]Trace, error) {
	var a args
	q := "SELECT " + traceColumns + " FROM {saga}.trace FINAL WHERE " + where(&a, r.Tenant, r.Clock.Now(), domain.Filter{Session: session}) +
		" ORDER BY first_at, trace LIMIT " + a.number(uint64(most))
	out, err := r.traces(ctx, q, a)
	if err != nil {
		return nil, err
	}
	return out, r.values(ctx, out)
}

// Users gives the users of the traces that pass the filter, the one last seen first, with the mean of each of
// their scores over those traces.
func (r *Reader) Users(ctx context.Context, f domain.Filter, after *After, limit int) ([]User, error) {
	now := r.Clock.Now()
	var a args
	q := "SELECT user, count(), sum(credits), max(last_at) AS seen FROM {saga}.trace FINAL WHERE " +
		where(&a, r.Tenant, now, f) + " AND user != '' GROUP BY user"
	if after != nil {
		q += " HAVING (seen, user) < (" + a.instant(after.At) + ", " + a.text(after.ID) + ")"
	}
	q += " ORDER BY seen DESC, user DESC LIMIT " + a.number(uint64(limit))
	out := []User{}
	err := r.each(ctx, q, a, func(rows driver.Rows) error {
		u := User{Scores: []Average{}}
		err := rows.Scan(&u.User, &u.Traces, &u.Credits, &u.LastAt)
		out = append(out, u)
		return err
	})
	if err != nil || len(out) == 0 {
		return out, err
	}

	at := map[string]*User{}
	ids := make([]string, len(out))
	for i := range out {
		at[out[i].User], ids[i] = &out[i], out[i].User
	}
	a = nil
	tenant := a.text(r.Tenant)
	traces := "SELECT trace, user FROM {saga}.trace FINAL WHERE " + where(&a, r.Tenant, now, f) + " AND user IN " + a.list(ids)
	q = "SELECT t.user, s.name, avg(s.value_number), count() FROM (SELECT trace, name, value_number FROM {saga}.score FINAL" +
		" WHERE tenant = " + tenant + " AND removed = 0 AND value_text = '' AND trace IN (SELECT trace FROM (" + traces +
		"))) AS s INNER JOIN (" + traces + ") AS t ON s.trace = t.trace GROUP BY t.user, s.name ORDER BY t.user, s.name" +
		" LIMIT " + a.number(mostScores)
	return out, r.each(ctx, q, a, func(rows driver.Rows) error {
		var user string
		var v Average
		if err := rows.Scan(&user, &v.Name, &v.Average, &v.Count); err != nil {
			return err
		}
		if u := at[user]; u != nil {
			u.Scores = append(u.Scores, v)
		}
		return nil
	})
}
