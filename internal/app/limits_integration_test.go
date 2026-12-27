//go:build integration

package app

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/iRavenIO/saga/internal/chq"
	"github.com/stretchr/testify/require"
)

// The settings of a mask can be the very words it hides.
func TestMasks_ConfigOnlyForWhoMayWriteAndNeverKept(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	a := routes(t, s)
	admin, reader := a.token(t, "admin"), a.token(t, "reader")
	post := `{"detector":"words","config":{"words":["project-zanzibar"]}}`
	key := "mask-" + s.stack.Tenant
	status, body := a.do(t, admin, "POST", "/saga/v1/masks", post, "Idempotency-Key", key)
	require.Equal(t, http.StatusCreated, status, body)
	id := made(t, body).ID
	require.NotContains(t, dump(t, s.store), "project-zanzibar", "the answer of the create is kept in the cache")
	for _, path := range []string{"/saga/v1/masks", "/saga/v1/masks/" + id} {
		status, body = a.do(t, reader, "GET", path, "")
		require.Equal(t, http.StatusOK, status)
		require.NotContains(t, body, "project-zanzibar")
		require.NotContains(t, body, `"config"`)
		status, body = a.do(t, admin, "GET", path, "")
		require.Equal(t, http.StatusOK, status)
		require.Contains(t, body, "project-zanzibar")
	}
}

func TestViews_AtMostAHundredForOneOwner(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	a := routes(t, s)
	one, two := a.token(t, "reader"), a.token(t, "reader")
	view := `{"name":"n","page":"traces","filter":{}}`
	for n := range 100 {
		status, body := a.do(t, one, "POST", "/saga/v1/views", view)
		require.Equal(t, http.StatusCreated, status, "%d %s", n, body)
	}
	status, body := a.do(t, one, "POST", "/saga/v1/views", view)
	require.Equal(t, http.StatusBadRequest, status, body)
	require.Contains(t, body, `"field":"views"`)
	status, body = a.do(t, two, "POST", "/saga/v1/views", view)
	require.Equal(t, http.StatusCreated, status, body)
	require.Equal(t, []string{"101"}, read(t, s.db, "SELECT CAST(count(*) AS TEXT) FROM saga_view"))
}

// Who fills a trace that others may write to does not take their room in it: the owner without a key and with one,
// and the servers of the installation.
func TestIngest_SpansOfATrace_CountedForEachCaller(t *testing.T) {
	p := ingesting(t)
	w := p.writer(chq.Spans{Conn: p.trace.Conn, In: here})
	w.Most = 2
	send := func(user, key string, spans ...string) {
		for _, span := range spans {
			require.NoError(t, w.Write(t.Context(), deliveries(t, record("shared", span, m{"user": user, "key": key, "source": "huginn"}))),
				fmt.Sprint(user, key, span))
		}
	}
	send("usr_owner", "", "o1", "o2", "o3")
	send("usr_owner", "key_own", "x1", "x2", "x3")
	send("", "key_a", "k1", "k2", "k3")
	send("", "key_b", "b1")
	require.Equal(t, []string{"b1,k1,k2,o1,o2,x1,x2"},
		p.one(t, "SELECT arrayStringConcat(arraySort(groupUniqArray(span)), ',') FROM {saga}.span WHERE trace = 'shared'"))
	// The calls beyond the bound have a trace each.
	require.Equal(t, []string{"3 k3,o3,x3"}, p.one(t, "SELECT concat(toString(uniqExact(trace)), ' ',"+
		" arrayStringConcat(arraySort(groupUniqArray(span)), ',')) FROM {saga}.span WHERE trace != 'shared'"))
}
