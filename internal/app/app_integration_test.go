//go:build integration

// The tests that need tables are all in this package: the migrations fix the names of the tables and of the
// user for Grafana, so the tests of this package run one after the other; only parts of one test that share
// nothing they change run at once. Nothing that was there before is
// changed: a test that finds tables of Saga, or that user, does not run.
package app

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/instance"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/sealer"
	"github.com/iRavenIO/odin/pkg/testkit"
	root "github.com/iRavenIO/saga"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/ingest"
)

const (
	rqliteTables = `SELECT type || ' ' || name || ' ' || COALESCE(sql, '') FROM sqlite_master
		WHERE tbl_name LIKE 'saga\_%' ESCAPE '\' ORDER BY name`
	traceTables = `SELECT name, concat(toString(uuid), ' ', create_table_query) FROM system.tables
		WHERE database = '{saga}' ORDER BY name`
	grafanaUser = `SELECT name, name FROM system.users WHERE name = '{odin}_grafana'`
)

// here is the installation of the development stack. prepare sets it.
var here instance.Name

// tables is the trace store as its administrator sees it. A statement says {saga} for the database, as in the code.
type tables struct{ *ch.Conn }

func (c *tables) Exec(ctx context.Context, q string, args ...any) error {
	return c.Conn.Exec(ctx, chq.Statement(here, q), args...)
}

func (c *tables) Query(ctx context.Context, q string, args ...any) (driver.Rows, error) {
	return c.Conn.Query(ctx, chq.Statement(here, q), args...)
}

func (c *tables) Strings(ctx context.Context, q string) ([][2]string, error) {
	return c.Conn.Strings(ctx, chq.Statement(here, q))
}

func (c *tables) Insert(ctx context.Context, table string, rows [][]any) error {
	return c.Conn.Insert(ctx, chq.Statement(here, table), rows)
}

type setup struct {
	stack   *testkit.Env
	store   cache.Client
	token   string
	db      *rq.DB
	trace   *tables
	program string
	env     []string
	// password is the one the settings hold for the user for Grafana.
	password string
	// more are further settings of the entry.
	more map[string]any
	// objects adds the development object store to the entry.
	objects bool
}

// prepare builds the program and gives it empty stores. What the test makes is removed, also when it fails.
func prepare(t *testing.T) *setup {
	t.Helper()
	stack := testkit.Stack(t)
	here = stack.Name()
	s := &setup{stack: stack, store: stack.Cache(), token: stack.KeyServiceTokenFile()}
	stack.Queue()
	s.trace = &tables{stack.ClickHouse("default")}
	db, err := rq.Open(stack.Var("ODIN_SAGA_DB_URL"))
	require.NoError(t, err)
	s.db = db
	if found := read(t, db, rqliteTables); len(found) != 0 {
		t.Skipf("NOT RUN: the stack already holds %d tables and indexes of Saga", len(found))
	}
	if found := s.rows(t, traceTables); len(found) != 0 {
		t.Skipf("NOT RUN: the trace store already holds %d tables of Saga", len(found))
	}
	if len(s.rows(t, grafanaUser)) != 0 {
		t.Skipf("NOT RUN: the trace store already has the user %s", chq.GrafanaUser(here))
	}
	hadDatabase := len(s.rows(t, `SELECT name, name FROM system.databases WHERE name = '{saga}'`)) == 1
	removeNewKeys(t, s.store)
	removeNewConsumer(t, stack)
	t.Cleanup(func() {
		ctx := context.Background()
		for _, row := range s.rows(t, traceTables) {
			kind := "TABLE"
			if strings.Contains(row[1], "CREATE DICTIONARY") {
				kind = "DICTIONARY"
			}
			require.NoError(t, s.trace.Exec(ctx, "DROP "+kind+" IF EXISTS {saga}.`"+row[0]+"` SYNC"))
		}
		if !hadDatabase {
			require.NoError(t, s.trace.Exec(ctx, "DROP DATABASE IF EXISTS {saga} SYNC"))
		}
		require.NoError(t, s.trace.Exec(ctx, "DROP USER IF EXISTS "+chq.GrafanaUser(here)))
		var drop []rq.Stmt
		for _, name := range read(t, db, `SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'saga\_%' ESCAPE '\'`) {
			drop = append(drop, rq.Stmt{SQL: "DROP TABLE " + name})
		}
		if len(drop) > 0 {
			_, err := db.Exec(ctx, drop...)
			require.NoError(t, err)
		}
	})

	entry := cache.Key("odin", "install")
	keepEntry(t, s.store, entry)
	setEntry(t, s.store, entry, map[string]any{"v": 1, "state": "installed", "version": "0.0.0", "upgrading_to": "", "tenant": stack.Tenant})
	keepEntry(t, s.store, cache.Key("odin", "settings", "saga"))
	s.password = "pw-" + rand.Text()
	s.writeSettings(t, stack.Var("DEV_TRACE_STORE_NATIVE"))

	s.program = filepath.Join(t.TempDir(), "saga")
	// With the race detector: a program that touches one thing from two sides at once fails here, and not some day.
	out, err := exec.Command("go", "build", "-race", "-o", s.program, "../../cmd/saga").CombinedOutput()
	require.NoError(t, err, string(out))
	s.env = append(os.Environ(), "ODIN_NAME="+here.String(), "ODIN_TENANT_ID="+stack.Tenant, "ODIN_KEYSERVICE_TOKEN_FILE="+s.token)
	for _, name := range []string{"ODIN_BASE_URL", "ODIN_SAGA_DB_URL", "ODIN_CACHE_URL", "ODIN_QUEUE_URL", "ODIN_KEYSERVICE_URL"} {
		s.env = append(s.env, name+"="+stack.Var(name))
	}
	return s
}

// removeNewKeys removes, at the end, the keys of Saga in the cache that were not there before.
func removeNewKeys(t *testing.T, store cache.Client) {
	t.Helper()
	list := func() map[string]bool {
		v, err := store.Run(context.Background(), cache.NewScript("return redis.call('KEYS', 'saga:*')"), nil)
		require.NoError(t, err)
		out := map[string]bool{}
		for _, k := range v.([]any) {
			out[k.(string)] = true
		}
		return out
	}
	before := list()
	t.Cleanup(func() {
		for k := range list() {
			if !before[k] {
				require.NoError(t, store.Del(context.Background(), k))
			}
		}
	})
}

// removeNewConsumer removes, at the end, the writer's consumer on the shared stream when it was not there before.
func removeNewConsumer(t *testing.T, stack *testkit.Env) {
	t.Helper()
	nc, err := nats.Connect(stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	if _, err := js.Consumer(context.Background(), ingest.Stream, ingest.Name); !errors.Is(err, jetstream.ErrConsumerNotFound) &&
		!errors.Is(err, jetstream.ErrStreamNotFound) {
		require.NoError(t, err)
		return
	}
	t.Cleanup(func() {
		err := js.DeleteConsumer(context.Background(), ingest.Stream, ingest.Name)
		if !errors.Is(err, jetstream.ErrConsumerNotFound) {
			require.NoError(t, err)
		}
	})
}

// writeSettings stands in for Odin's config service: it writes Saga's entry with the development trace store at
// the given address, or with no trace store when the address is empty, and with the password of s.
func (s *setup) writeSettings(t *testing.T, endpoint string) {
	t.Helper()
	seal, err := sealer.OpenWithTokenFile(s.stack.Var("ODIN_KEYSERVICE_URL"), s.token, here)
	require.NoError(t, err)
	value := func(v any) map[string]any { return map[string]any{"value": v, "version": 1} }
	secret := func(name, plain string) map[string]any {
		sealed, err := seal.Seal(context.Background(), "odin-saga-settings", []byte(plain), "settings/"+name)
		require.NoError(t, err)
		return value(map[string]string{"sealed": sealed})
	}
	values := map[string]any{root.GrafanaPassword: secret(root.GrafanaPassword, s.password)}
	for name, v := range s.more {
		values[name] = value(v)
	}
	if endpoint != "" {
		values[traceStore+"endpoint"] = value(endpoint)
		values[traceStore+"user"] = value(s.stack.Var("DEV_TRACE_STORE_USER"))
		values[traceStore+"password"] = secret(traceStore+"password", s.stack.Var("DEV_TRACE_STORE_PASSWORD"))
		values[traceStore+"secure"] = value(false)
	}
	if s.objects {
		const at = "odin.resource.object_store."
		for name, from := range map[string]string{"endpoint": "DEV_OBJECT_STORE_ENDPOINT", "region": "DEV_OBJECT_STORE_REGION",
			"bucket": "DEV_OBJECT_STORE_BUCKET", "access_key": "DEV_OBJECT_STORE_ACCESS_KEY"} {
			values[at+name] = value(s.stack.Var(from))
		}
		values[at+"secret_key"] = secret(at+"secret_key", s.stack.Var("DEV_OBJECT_STORE_SECRET_KEY"))
		values[at+"path_style"] = value(true)
	}
	setEntry(t, s.store, cache.Key("odin", "settings", "saga"), map[string]any{"v": 1, "values": values})
}

func setEntry(t *testing.T, store cache.Client, key string, v any) {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	require.NoError(t, store.Set(context.Background(), key, string(b), 0))
}

// keepEntry puts the shared entry back as it was, with its time to live, or removes it.
func keepEntry(t *testing.T, store cache.Client, key string) {
	t.Helper()
	ctx := context.Background()
	was, found, err := store.Get(ctx, key)
	require.NoError(t, err)
	got, err := store.Run(ctx, cache.NewScript("return redis.call('PTTL', KEYS[1])"), []string{key})
	require.NoError(t, err)
	left, ok := got.(int64)
	require.True(t, ok, "the time to live cannot be read")
	t.Cleanup(func() {
		if found {
			require.NoError(t, store.Set(ctx, key, was, time.Duration(max(left, 0))*time.Millisecond))
		} else {
			require.NoError(t, store.Del(ctx, key))
		}
	})
}

// read returns the first column of every row.
func read(t *testing.T, db *rq.DB, sql string) []string {
	t.Helper()
	rows, err := db.Query(context.Background(), rq.Strong, rq.Stmt{SQL: sql})
	require.NoError(t, err)
	var out []string
	for rows.Next() {
		var v string
		require.NoError(t, rows.Scan(&v))
		out = append(out, v)
	}
	return out
}

func (s *setup) rows(t *testing.T, sql string) [][2]string {
	t.Helper()
	rows, err := s.trace.Strings(context.Background(), sql)
	require.NoError(t, err)
	return rows
}

// migrate runs the job, and returns what it wrote. No password is ever in it.
func (s *setup) migrate(t *testing.T) string {
	t.Helper()
	cmd := exec.Command(s.program, "migrate")
	cmd.Env = s.env
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
	s.noSecretIn(t, string(out))
	return string(out)
}

func (s *setup) noSecretIn(t *testing.T, log string) {
	t.Helper()
	require.NotContains(t, log, s.password)
	require.NotContains(t, log, s.stack.Var("DEV_TRACE_STORE_PASSWORD"))
	require.NotContains(t, log, "IDENTIFIED")
}

// grafana is a connection of the user for Grafana.
func (s *setup) grafana(t *testing.T, password string) *tables {
	t.Helper()
	c, err := ch.Open(ch.Config{Address: s.stack.Var("DEV_TRACE_STORE_NATIVE"), User: chq.GrafanaUser(here), Password: password})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return &tables{c}
}

// run sends a statement and reads its whole answer.
func run(c *tables, sql string) error {
	rows, err := c.Query(context.Background(), sql)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
	}
	return rows.Err()
}

func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

// slots bounds how many parts of a test run at once.
var slots = make(chan struct{}, 3)

// atOnce runs t beside its siblings. Only a part that shares nothing it changes may call it.
func atOnce(t *testing.T) {
	t.Helper()
	t.Parallel()
	slots <- struct{}{}
	t.Cleanup(func() { <-slots })
}

func TestServices_StartReadyAndStopOnSIGTERM(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	// A new password, which the running ingest service gives the user. It is written before any service starts:
	// the services run at once, each on ports of its own, and only ingest reads from the queue.
	s.password = "pw-" + rand.Text()
	s.writeSettings(t, s.stack.Var("DEV_TRACE_STORE_NATIVE"))
	for _, service := range Services {
		t.Run(service, func(t *testing.T) {
			atOnce(t)
			public, internal := freeAddress(t), freeAddress(t)
			cmd := exec.CommandContext(t.Context(), s.program, service)
			cmd.Env = append(slices.Clone(s.env), "ODIN_HTTP_ADDR="+public, "ODIN_INTERNAL_ADDR="+internal)
			pipe, err := cmd.StdoutPipe()
			require.NoError(t, err)
			var faults strings.Builder
			cmd.Stderr = &faults
			require.NoError(t, cmd.Start())
			t.Cleanup(func() { _ = cmd.Process.Kill() })

			// The log is read line by line, so that nothing is waited for by the clock.
			want := map[string]bool{`"service.ready"`: true}
			if service == "ingest" {
				want[`"grafana.password_set"`] = true
			}
			var log strings.Builder
			lines := bufio.NewScanner(pipe)
			for len(want) > 0 {
				require.True(t, lines.Scan(), "the service ended:\n%s%s", log.String(), faults.String())
				log.WriteString(lines.Text() + "\n")
				for word := range want {
					if strings.Contains(lines.Text(), word) {
						delete(want, word)
					}
				}
			}
			for path, status := range map[string]int{
				"http://" + internal + "/healthz": 200, "http://" + internal + "/readyz": 200,
				"http://" + internal + "/metrics": 200, "http://" + public + "/readyz": 404,
			} {
				answer, err := http.Get(path)
				require.NoError(t, err)
				require.NoError(t, answer.Body.Close())
				require.Equal(t, status, answer.StatusCode, path)
			}
			if service == "ingest" {
				require.NoError(t, run(s.grafana(t, s.password), "SELECT 1"))
			}

			require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
			for lines.Scan() {
				log.WriteString(lines.Text() + "\n")
			}
			require.NoError(t, cmd.Wait(), "%s%s", log.String(), faults.String())
			s.noSecretIn(t, log.String()+faults.String())
		})
	}
}

func TestMigrate_WithoutTraceStore(t *testing.T) {
	s := prepare(t)
	s.writeSettings(t, "")
	require.Contains(t, s.migrate(t), "trace_store.not_set")
	require.Empty(t, s.rows(t, traceTables))
	require.Empty(t, s.rows(t, grafanaUser))
	require.NotEmpty(t, read(t, s.db, rqliteTables))
}

func TestMigrate_TwiceIsSame(t *testing.T) {
	s := prepare(t)

	// Two at once, on empty stores.
	outs, errs := make([]string, 2), make([]error, 2)
	done := make(chan int)
	for i := range outs {
		go func() {
			cmd := exec.Command(s.program, "migrate")
			cmd.Env = s.env
			out, err := cmd.CombinedOutput()
			outs[i], errs[i] = string(out), err
			done <- i
		}()
	}
	<-done
	<-done
	for i := range outs {
		require.NoError(t, errs[i], outs[i])
		s.noSecretIn(t, outs[i])
	}

	state := func() []any {
		return []any{
			read(t, s.db, rqliteTables),
			read(t, s.db, `SELECT number || ' ' || sha256 || ' ' || applied_at FROM saga_schema_migration ORDER BY number`),
			s.rows(t, traceTables),
			s.rows(t, `SELECT toString(number), concat(sha256, toString(applied_at)) FROM {saga}.schema_migration FINAL ORDER BY number`),
			s.one(t, "SHOW CREATE USER "+chq.GrafanaUser(here)),
			s.one(t, "SHOW GRANTS FOR "+chq.GrafanaUser(here)),
		}
	}
	first := state()
	for _, table := range []string{"mask", "view", "alert_rule", "score_config", "review_queue", "review_item", "dataset",
		"experiment", "judge", "prompt", "prompt_version", "prompt_label", "export", "lease", "alert_news"} {
		columns := read(t, s.db, `SELECT name FROM pragma_table_info('saga_`+table+`')`)
		require.Subset(t, columns, []string{"tenant_id", "created_at", "updated_at"}, table)
	}
	var names []string
	for _, row := range s.rows(t, traceTables) {
		names = append(names, row[0])
	}
	require.ElementsMatch(t, []string{"span", "span_facts", "trace", "score", "media", "dataset_item", "experiment_row",
		"call_end", "call_end_fill", "schema_migration"}, names)

	out := s.migrate(t)
	require.Contains(t, out, "grafana.password_unchanged")
	require.NotContains(t, out, "grafana.password_set")
	require.Equal(t, first, state())
	require.NoError(t, run(s.grafana(t, s.password), "SELECT 1"))

	// A changed password replaces the old one.
	old := s.password
	s.password = "pw-" + rand.Text()
	s.writeSettings(t, s.stack.Var("DEV_TRACE_STORE_NATIVE"))
	require.Contains(t, s.migrate(t), "grafana.password_set")
	require.NoError(t, run(s.grafana(t, s.password), "SELECT 1"))
	require.Error(t, run(s.grafana(t, old), "SELECT 1"))
}

// one returns every line of a one-column answer.
func (s *setup) one(t *testing.T, sql string) []string {
	t.Helper()
	rows, err := s.trace.Query(context.Background(), sql)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var v string
		require.NoError(t, rows.Scan(&v))
		out = append(out, v)
	}
	require.NoError(t, rows.Err())
	return out
}
