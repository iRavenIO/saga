package retain

import (
	"encoding/json"
	"testing"

	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/store"
)

// Nothing here has a store: whatever is touched would panic.
func TestDeletedUser_NotAUser_NothingTouched(t *testing.T) {
	u := &Users{Tenant: "ours", Deletions: &store.Deletions{Tenant: "ours"}}
	for name, m := range map[string]queue.Message{
		"no id":          {Tenant: "ours", Data: json.RawMessage(`{}`)},
		"empty":          {Tenant: "ours", Data: json.RawMessage(`{"user":""}`)},
		"a key":          {Tenant: "ours", Data: json.RawMessage(`{"user":"key_01hzzzzzzzzzzzzzzzzzzzzzzz"}`)},
		"a pattern":      {Tenant: "ours", Data: json.RawMessage(`{"user":"usr_%"}`)},
		"no JSON":        {Tenant: "ours", Data: json.RawMessage(`usr`)},
		"another tenant": {Tenant: "other", Data: json.RawMessage(`{"user":"usr_01hzzzzzzzzzzzzzzzzzzzzzzz"}`)},
	} {
		if err := u.Deleted(t.Context(), m); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, id := range []string{"", "usr_", "key_01hzzzzzzzzzzzzzzzzzzzzzzz"} {
		var s chq.Spans
		_, listed := s.TracesOf(t.Context(), "ours", id, "", 1)
		_, items := s.ItemsOf(t.Context(), "ours", id, nil)
		_, files := s.FilesOf(t.Context(), "ours", id, nil, nil)
		_, ended := u.Deletions.RemovePerson(t.Context(), id)
		_, tried := u.remove(t.Context(), &store.DeletedUser{ID: id})
		for what, err := range map[string]error{"list": listed, "items": items, "files": files,
			"spans": s.Empty(t.Context(), "ours", id, chq.Theirs{}, nil), "traces": s.EmptyTraces(t.Context(), "ours", id, nil), "owned": s.Reclaim(t.Context(), "ours", id, nil),
			"rqlite": ended, "row": u.Deletions.Add(t.Context(), id), "try": tried} {
			if err == nil {
				t.Errorf("%q: %s went on", id, what)
			}
		}
	}
}
