//go:build integration

package app

import (
	"bufio"
	"net/http"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The query service only reads: it is not ready while the store that is chosen has no tables of Saga, and is
// ready once they are made.
func TestQuery_NotReadyUntilTheTablesAreThere(t *testing.T) {
	s := prepare(t)
	s.writeSettings(t, "")
	s.migrate(t)
	s.writeSettings(t, s.stack.Var("DEV_TRACE_STORE_NATIVE"))

	internal := freeAddress(t)
	cmd := exec.CommandContext(t.Context(), s.program, "query")
	cmd.Env = append(s.env, "ODIN_HTTP_ADDR="+freeAddress(t), "ODIN_INTERNAL_ADDR="+internal)
	pipe, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	lines := bufio.NewScanner(pipe)
	var log strings.Builder
	until := func(word, never string) {
		t.Helper()
		for lines.Scan() {
			log.WriteString(lines.Text() + "\n")
			if never != "" {
				require.NotContains(t, lines.Text(), never)
			}
			if strings.Contains(lines.Text(), word) {
				return
			}
		}
		require.FailNow(t, "the service ended", log.String())
	}
	readyz := func() int {
		res, err := http.Get("http://" + internal + "/readyz")
		require.NoError(t, err)
		require.NoError(t, res.Body.Close())
		return res.StatusCode
	}

	until(`"trace_store.behind"`, `"service.ready"`)
	require.Equal(t, http.StatusServiceUnavailable, readyz())
	s.migrate(t)
	until(`"service.ready"`, "")
	require.Equal(t, http.StatusOK, readyz())
}
