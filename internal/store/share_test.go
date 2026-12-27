package store

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/stretchr/testify/require"
)

// Whatever the store takes for equal, a link opens only under its own hash.
func TestShares_Open_ComparesTheHash(t *testing.T) {
	kept := strings.Repeat("ab", 32)
	db := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), "token_hash = ?") {
			t.Errorf("another statement: %s", body)
		}
		_, _ = io.WriteString(w, `{"results":[{"columns":["id"],"types":["text"],"values":[["shr_1","tr","`+kept+
			`",1,1,"user","usr_1","","",1,2,0]]}]}`)
	}))
	defer db.Close()
	conn, err := rq.Open(db.URL)
	require.NoError(t, err)
	s := &Shares{DB: conn, Tenant: "tnt_1", Clock: clock.System{}}
	got, err := s.Open(t.Context(), kept)
	require.NoError(t, err)
	require.Equal(t, "tr", got.Trace)
	require.Equal(t, time.UnixMilli(2).UTC(), got.ExpiresAt)
	for _, other := range []string{strings.ToUpper(kept), kept[2:], strings.Repeat("0", 64), ""} {
		_, err := s.Open(t.Context(), other)
		require.ErrorIs(t, err, ErrNoShare, other)
	}
}
