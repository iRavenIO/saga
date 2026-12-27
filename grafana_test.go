package saga

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// What a query of a shipped dashboard may read: the grants of 0002_users.sql, and the server's list of tables,
// which holds the names of the installation's databases.
var allowedTables = []string{"${saga}.span_facts", "${saga}.trace", "${saga}.score", "${odin}.event", "system.tables"}

func TestDashboards_ParseAndUseOnlyAllowedTables(t *testing.T) {
	files, err := filepath.Glob("dashboards/*.json")
	require.NoError(t, err)
	require.Len(t, files, 10)
	from := regexp.MustCompile(`(?i)\b(?:from|join)\s+([^\s(),]+)`)
	content := regexp.MustCompile(`(?i)\b(input|output|media|comment)\b|\bmerge\s*\(|\bremote\s*\(|\bdictGet`)
	var query func(path string, v any, check func(string))
	query = func(path string, v any, check func(string)) {
		switch v := v.(type) {
		case map[string]any:
			for key, x := range v {
				if text, ok := x.(string); ok && (key == "rawSql" || key == "query" && v["type"] == "query") {
					check(text)
				}
				query(path, x, check)
			}
		case []any:
			for _, x := range v {
				query(path, x, check)
			}
		}
	}
	for _, path := range files {
		b, err := os.ReadFile(path)
		require.NoError(t, err)
		var d struct {
			Title  string `json:"title"`
			Panels []struct {
				Title       string `json:"title"`
				FieldConfig struct {
					Defaults struct {
						NoValue string `json:"noValue"`
					} `json:"defaults"`
				} `json:"fieldConfig"`
				Targets []struct {
					RawSQL string `json:"rawSql"`
				} `json:"targets"`
			} `json:"panels"`
		}
		require.NoError(t, json.Unmarshal(b, &d), path)
		require.NotEmpty(t, d.Title, path)
		require.NotEmpty(t, d.Panels, path)
		for _, p := range d.Panels {
			require.NotEmpty(t, p.FieldConfig.Defaults.NoValue, "%s, %s: nothing is said when there is no data", path, p.Title)
			require.Len(t, p.Targets, 1, path)
			sql := p.Targets[0].RawSQL
			// FINAL on a view does nothing, and each series over time by a chosen value has a bound.
			require.NotContains(t, sql, "span_facts FINAL", "%s, %s", path, p.Title)
			if strings.Contains(sql, " AS series,") && strings.Contains(sql, "AS time") && !strings.Contains(sql, "'calls' AS series") {
				require.Contains(t, sql, "LIMIT 20", "%s, %s", path, p.Title)
			}
			// Tokens and credits are on a call and again on what holds it.
			if regexp.MustCompile(`sum\([a-z_]*(token|credits)`).MatchString(sql) {
				require.Contains(t, sql, "kind = 'call'", "%s, %s", path, p.Title)
			}
		}
		var all any
		require.NoError(t, json.Unmarshal(b, &all))
		query(path, all, func(sql string) {
			require.False(t, content.MatchString(sql), "%s: %s", path, sql)
			for _, m := range from.FindAllStringSubmatch(sql, -1) {
				require.Contains(t, allowedTables, m[1], "%s: %s", path, sql)
			}
		})
	}
}

func TestGrafana_SignInAndSourceHoldNoSecretAndNoName(t *testing.T) {
	ini, err := os.ReadFile("grafana/grafana.ini")
	require.NoError(t, err)
	for _, line := range []string{
		"disable_login_form = true", "client_id = cli_grafana", "client_secret = $__env{ODIN_GRAFANA_CLIENT_SECRET}",
		"use_pkce = true", "secret_key = $__env{ODIN_GRAFANA_SECRET_KEY}", "disable_initial_admin_creation = true", "role_attribute_strict = true",
		"role_attribute_path = (role == 'owner' || role == 'admin') && 'Admin' || role == 'developer' && 'Editor' || role == 'reader' && 'Viewer'",
	} {
		require.Contains(t, strings.Split(string(ini), "\n"), line)
	}
	source, err := os.ReadFile("grafana/provisioning/datasources/clickhouse.yaml")
	require.NoError(t, err)
	require.Contains(t, string(source), "username: $ODIN_CLICKHOUSE_USER\n")
	require.Contains(t, string(source), "password: $ODIN_CLICKHOUSE_PASSWORD\n")
	require.Contains(t, string(source), "\n      queryTimeout: \"30\"\n")
	require.Equal(t, 1, strings.Count(string(source), "type: "))
	require.NoError(t, fs.WalkDir(os.DirFS("dashboards"), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(filepath.Join("dashboards", path))
		require.NotContains(t, string(b), "odin_saga", path)
		return err
	}))
}
