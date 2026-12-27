//go:build integration

package app

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/opened"
	"github.com/stretchr/testify/require"
)

func TestContentOpened_TraceOfSomebodyElse_OneEvent(t *testing.T) {
	r := queryService(t)
	events := testkit.Queue(r.s.stack.Tenant, testkit.Clock(time.Now()))
	r.queries.Record = &opened.Record{Events: events, Clock: clock.System{}, Whose: r.reader.Whose}
	r.write(t, r.span("tr-1", "c1", time.Minute, func(s *domain.Span) { s.User, s.Input = "usr_somebody", "said" }),
		r.span("tr-facts", "c1", time.Minute, func(s *domain.Span) { s.User = "usr_somebody" }))
	for _, path := range []string{"/saga/v1/traces/tr-1", "/saga/v1/traces/tr-1", "/saga/v1/traces/tr-facts"} {
		status, _ := r.do(t, r.dev, "GET", path, "")
		require.Equal(t, 200, status)
	}
	status, _ := r.do(t, r.see, "GET", "/saga/v1/traces/tr-1", "")
	require.Equal(t, 200, status)
	sent := events.Sent(opened.Subject)
	require.Len(t, sent, 1, "one for the developer; none for facts alone")
	b, err := json.Marshal(sent[0].Message.Data)
	require.NoError(t, err)
	require.JSONEq(t, `{"trace":"tr-1","user":"usr_somebody"}`, string(b))
}
