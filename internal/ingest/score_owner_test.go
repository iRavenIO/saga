package ingest

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/saga/internal/apitest"
	"github.com/iRavenIO/saga/internal/chq"
)

// The ids of the scores that were written before a score named its application must not change: a score given again would
// stand beside the old one and count twice.
func TestScoreID_AsBefore(t *testing.T) {
	require.Equal(t, "scr_6beytaef7c86y3337ktw2q490f", scoreID("tnt_x", "tr", "sp", "name:liked", By{Source: "user", Author: "usr_a"}))
	// No giver has the id of another.
	seen := map[string]bool{}
	for _, by := range []By{{Source: "user", Author: "usr_a"}, {Source: "user", Author: "usr_a", App: "x"}, {Source: "user", Author: "usr_a", App: "y"},
		{Source: "judge", Judge: "x"}, {Source: "judge", App: "x"}, {Source: "judge", Judge: "y"}, {Source: "review", Author: "usr_a"}} {
		id := scoreID("tnt_x", "tr", "sp", "name:liked", by)
		require.False(t, seen[id], by)
		seen[id] = true
	}
}

// Two applications of one user, and the user without one, each have a score of their own on the same thing. Each replaces
// its own and nobody else's.
func TestScores_AnApplicationReplacesOnlyItsOwn(t *testing.T) {
	s := serve(t, "content")
	s.store.owners = map[string]chq.Owned{"tr": of(userA, "")}
	give := func(credential string, value int) chq.NewScore {
		t.Helper()
		status, body := s.post(credential, scoresPath, obj{"scores": []obj{{"trace": "tr", "name": "liked", "value": value}}})
		require.Equal(t, 202, status, body)
		all := s.store.stored()
		return all[len(all)-1]
	}
	app := func(id, role string) string {
		return s.issuer.AppToken(t, obj{"sub": userA, "cid": id, "role": role}, "saga.ingest")
	}
	first, second, person := give(app("cli_one", "member"), 1), give(app("cli_two", "member"), 0), give(s.user(userA), 1)
	require.Equal(t, []string{"cli_one", "cli_two", ""}, []string{first.App, second.App, person.App})
	require.NotEqual(t, first.ID, second.ID)
	require.NotEqual(t, first.ID, person.ID)
	require.NotEqual(t, second.ID, person.ID)
	require.Equal(t, first.ID, give(app("cli_one", "member"), 0).ID)
	// The role of the user makes no reviewer of an application.
	owner := give(app("cli_one", "owner"), 1)
	require.Equal(t, first.ID, owner.ID)
	require.Equal(t, "user", owner.Source)

	// No request says for which application it speaks.
	status, _ := s.post(app("cli_two", "member"), scoresPath, obj{"scores": []obj{{"trace": "tr", "name": "liked", "value": 1, "app": "cli_one"}}})
	require.Equal(t, 400, status)
}

func TestScore_Remove(t *testing.T) {
	s := serve(t, "content")
	s.store.owners = map[string]chq.Owned{"tr": of(userA, "")}
	app := s.issuer.AppToken(t, obj{"sub": userA, "cid": "cli_one", "role": "owner"}, "saga.ingest", "saga.scores.write")
	status, body := s.post(app, scoresPath, obj{"scores": []obj{{"trace": "tr", "name": "liked", "value": 1}}})
	require.Equal(t, 202, status, body)
	id := s.store.stored()[0].ID
	remove := func(credential, path string) int {
		t.Helper()
		r := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, scoresPath+"/"+path, nil)
		if credential != "" {
			r.Header.Set("Authorization", "Bearer "+credential)
		}
		w := httptest.NewRecorder()
		s.served.ServeHTTP(w, r)
		apitest.Answer(t, "DELETE", scoresPath+"/"+id, w.Code, w.Body.Bytes())
		return w.Code
	}
	right := id + "?trace=tr"
	for name, c := range map[string]struct {
		credential string
		status     int
	}{
		"nobody":           {"", 401},
		"its application":  {app, 403},
		"its user":         {s.user(userA), 403},
		"a reader":         {s.issuer.Token(t, obj{"sub": userB, "role": "reader"}), 403},
		"a user's own key": {s.issuer.KeyWith(t, obj{"user": userA}, "saga.ingest", "saga.scores.write"), 403},
		"a key that sends": {s.issuer.Key(t, "saga.ingest"), 403},
	} {
		require.Equal(t, c.status, remove(c.credential, right), name)
	}
	require.Len(t, s.store.stored(), 1)
	may := s.issuer.Token(t, obj{"sub": userB, "role": reviewer})
	require.Equal(t, 400, remove(may, id))
	require.Equal(t, 404, remove(may, id+"?trace=other"))
	require.Equal(t, 404, remove(may, "scr_x?trace=tr"))
	require.Equal(t, 204, remove(may, right))
	require.Empty(t, s.store.stored())
	require.Equal(t, 404, remove(may, right))
}
