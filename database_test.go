package saga

import (
	"crypto/sha256"
	"encoding/hex"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

var (
	sqlComment = regexp.MustCompile(`--[^\n]*`)
	// fixedIn finds a database with a fixed name in a migration, and fixedAfter in a text of the code, where names of
	// settings, permissions and subjects look the same: there it stands after a word of SQL.
	fixedIn    = regexp.MustCompile("(?:^|[^\\w.{'])`?(?:odin|huginn|saga)`?\\.`?[a-z_]+|\\bodin_grafana")
	fixedAfter = regexp.MustCompile("(?is)\\b(?:FROM|JOIN|INTO|TABLE|VIEW|UPDATE|EXISTS|DATABASE|ON|TO|DESCRIBE|TRUNCATE)\\s+`?(?:odin|huginn|saga)`?(?:\\.|\\s|$)|\\b(?:database\\s*=|DB|merge\\()\\s*'(?:odin|huginn|saga)'|\\bodin_grafana")
)

// No statement names a database that is the same for every installation: {saga} stands for it.
func TestNoStatementNamesAFixedDatabase(t *testing.T) {
	for text, found := range map[string]bool{"SELECT a FROM saga.span": true, "INSERT INTO\n\thuginn.usage": true, "FROM `saga`.span": true,
		"database = 'saga'": true, "DROP DATABASE saga": true, "SELECT a FROM {saga}.span": false, "saga.traces.read": false, "odin.cmd.saga.trace": false} {
		require.Equal(t, found, fixedAfter.MatchString(text), text)
	}
	require.True(t, fixedIn.MatchString("GRANT SELECT ON saga.trace TO x"))
	require.False(t, fixedIn.MatchString("GRANT SELECT ON {saga}.trace TO {odin}_grafana"))

	sql, code := 0, 0
	require.NoError(t, fs.WalkDir(Migrations, "migrations/clickhouse", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		sql++
		b, err := fs.ReadFile(Migrations, path)
		require.NoError(t, err)
		require.Empty(t, fixedIn.FindString(sqlComment.ReplaceAllString(string(b), "")), path)
		return nil
	}))
	require.Greater(t, sql, 8)
	require.NoError(t, filepath.WalkDir("internal", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") {
			return err
		}
		// A unit test may say what must not be; the tests on the stores are held to the rule too.
		if strings.HasSuffix(path, "_test.go") && !strings.HasSuffix(path, "_integration_test.go") {
			return nil
		}
		files := token.NewFileSet()
		f, err := parser.ParseFile(files, path, nil, 0)
		require.NoError(t, err)
		ast.Inspect(f, func(n ast.Node) bool {
			if l, ok := n.(*ast.BasicLit); ok && l.Kind == token.STRING {
				code++
				text, err := strconv.Unquote(l.Value)
				require.NoError(t, err)
				require.Empty(t, fixedAfter.FindString(text), files.Position(l.Pos()))
			}
			return true
		})
		return nil
	}))
	require.Greater(t, code, 1000)
}

// A stack that has applied these files goes on: with the bare names they are, to the byte, what they were.
func TestMigrations_AsBeforeForADevelopmentStack(t *testing.T) {
	for name, sum := range map[string]string{
		"0001_init.sql":     "69d6091199931c01a69e4549f4eafec2763d1c45cd5783d1cc398c30c265b422",
		"0002_users.sql":    "a9927e2bd6363b9dfeade6cde61fea8a04b481833bc82f2fc0518ea408f07efc",
		"0003_path.sql":     "4ae6c8e1e1eba77a23bd0e3bece947b23eae6d768763dd5a23beafa2990d47d1",
		"0004_owner.sql":    "5cc58c6a7bb66abf77a82600ed3d7e49ffcff84dd9027271ebe38a73cb571d12",
		"0005_comment.sql":  "7831c364969b81d7be11ffba97edfb4c25330b3615f4972bc75fbacddbe4230a",
		"0006_search.sql":   "215e3c72b7f52ca4c6b9e097e0331de1a71891fa04169492879a9ef535ebc52e",
		"0007_call_end.sql": "d9c5c64478f0f8d44673a36a329b5a6f68f6de7a2dbadea9eba65411605b6e6c",
	} {
		b, err := fs.ReadFile(Migrations, "migrations/clickhouse/"+name)
		require.NoError(t, err)
		text := strings.NewReplacer("{saga}", "saga", "{huginn}", "huginn", "{odin}", "odin").Replace(string(b))
		got := sha256.Sum256([]byte(text))
		require.Equal(t, sum, hex.EncodeToString(got[:]), name)
	}
}
