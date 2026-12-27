// Package scripts tests the scripts of this folder.
package scripts

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

type repo struct {
	t   *testing.T
	dir string
}

func newRepo(t *testing.T) *repo {
	t.Helper()
	_, err := exec.LookPath("git")
	require.NoError(t, err, "the test of the release check needs git")
	r := &repo{t, t.TempDir()}
	r.git("init", "-q")
	r.write("migrations/0001_a.sql", "one")
	r.write("migrations/clickhouse/0001_a.sql", "one")
	r.write("forms.txt", "a 1\n")
	r.commit("0.1.0")
	return r
}

// env keeps the machine's own git settings out of the test's repository.
func (r *repo) env() []string {
	return append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null",
		"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.com", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.com")
}

func (r *repo) git(args ...string) {
	r.t.Helper()
	c := exec.Command("git", args...)
	c.Dir, c.Env = r.dir, r.env()
	out, err := c.CombinedOutput()
	require.NoError(r.t, err, string(out))
}

func (r *repo) write(name, text string) {
	r.t.Helper()
	p := filepath.Join(r.dir, name)
	require.NoError(r.t, os.MkdirAll(filepath.Dir(p), 0o755))
	require.NoError(r.t, os.WriteFile(p, []byte(text), 0o600))
}

func (r *repo) commit(tag string) {
	r.t.Helper()
	r.git("add", "-A")
	r.git("commit", "-q", "--allow-empty", "-m", "x")
	if tag != "" {
		r.git("tag", tag)
	}
}

func (r *repo) check(tag string) (int, string) {
	r.t.Helper()
	script, err := filepath.Abs("check-release.sh")
	require.NoError(r.t, err)
	c := exec.Command("bash", script, tag)
	c.Dir, c.Env = r.dir, r.env()
	out, _ := c.CombinedOutput()
	return c.ProcessState.ExitCode(), string(out)
}

func (r *repo) want(status int, tag string) {
	r.t.Helper()
	got, out := r.check(tag)
	require.Equal(r.t, status, got, out)
}

func TestPatch_WithNothingChangedPasses(t *testing.T) {
	r := newRepo(t)
	r.write("main.go", "x")
	r.commit("0.1.1")
	r.want(0, "0.1.1")
	r.want(0, "0.1.0")
}

func TestPatch_WithANewMigrationFails(t *testing.T) {
	for _, name := range []string{"migrations/0002_b.sql", "migrations/clickhouse/0002_b.sql"} {
		r := newRepo(t)
		r.write(name, "two")
		r.commit("0.1.1")
		r.want(1, "0.1.1")
	}
}

func TestPatch_WithChangedFormsFails(t *testing.T) {
	r := newRepo(t)
	r.write("forms.txt", "a 2\n")
	r.commit("")
	r.want(1, "0.1.1") // the tag does not exist yet
	r.want(0, "0.2.0")
}

func TestMinor_Passes_AndItsPatchIsComparedWithIt(t *testing.T) {
	r := newRepo(t)
	r.write("migrations/0002_b.sql", "two")
	r.commit("0.2.0")
	r.want(0, "0.2.0")
	r.commit("0.2.10")
	r.write("migrations/0003_c.sql", "three")
	r.commit("0.2.11")
	r.want(1, "0.2.11")
}

func TestOldMigration_ChangedFailsAtAnyTag(t *testing.T) {
	for _, tag := range []string{"0.1.1", "0.2.0", "1.0.0"} {
		r := newRepo(t)
		r.write("migrations/0001_a.sql", "changed")
		r.commit(tag)
		r.want(1, tag)
		r = newRepo(t)
		require.NoError(t, os.Remove(filepath.Join(r.dir, "migrations/0001_a.sql")))
		r.commit(tag)
		r.want(1, tag)
	}
}

func TestTag_WrongFormIsRefused(t *testing.T) {
	r := newRepo(t)
	for _, bad := range []string{"", "v0.1.0", "0.1", "0.1.0-beta", "0.1.0; true"} {
		r.want(2, bad)
	}
}

func TestTags_WithAnythingBeforeTheNumberAreNotRead(t *testing.T) {
	r := newRepo(t)
	r.git("tag", "-d", "0.1.0")
	r.git("tag", "v0.1.0")
	r.write("migrations/0001_a.sql", "changed")
	r.commit("0.1.1")
	r.want(0, "0.1.1")
}

func TestFirstTag_Passes(t *testing.T) {
	r := newRepo(t)
	r.git("tag", "-d", "0.1.0")
	r.want(0, "0.4.0") // not made yet
	r.git("tag", "0.4.0")
	r.want(0, "0.4.0")
	r.want(0, "0.4.1")
}

func TestPatch_AfterAReleaseWithNoFormsFilePasses(t *testing.T) {
	r := newRepo(t)
	require.NoError(t, os.Remove(filepath.Join(r.dir, "forms.txt")))
	r.commit("0.3.0")
	r.write("forms.txt", "a 1\n")
	r.commit("0.3.1")
	r.want(0, "0.3.1")
}

func TestTextBesideTheMigrations_IsNoMigration(t *testing.T) {
	r := newRepo(t)
	r.write("migrations/README.md", "one")
	r.commit("0.1.1")
	r.write("migrations/README.md", "two")
	r.commit("0.1.2")
	r.want(0, "0.1.2")
}

func TestNamesInBraces_AreComparedAsTheyAreSent(t *testing.T) {
	const name = "migrations/clickhouse/0002_names.sql"
	for _, c := range []struct {
		now    string
		status int
	}{
		{"CREATE TABLE {odin}.a, {huginn}.b, {saga}.c", 0},
		{"CREATE TABLE {odin}.a, {huginn}.b, {saga}.changed", 1},
		{"CREATE TABLE {saga}.a, {huginn}.b, {saga}.c", 1},
		{"CREATE TABLE {other}.a, huginn.b, saga.c", 1},
	} {
		r := newRepo(t)
		r.write(name, "CREATE TABLE odin.a, huginn.b, saga.c")
		r.commit("0.2.0")
		r.write(name, c.now)
		r.commit("0.3.0")
		r.want(c.status, "0.3.0")
	}
}

// record writes the list of released migrations and commits it without a tag.
func (r *repo) record() {
	r.t.Helper()
	status, out := r.check("--record")
	require.Zero(r.t, status, out)
	r.commit("")
}

func TestList_ProtectsARepositoryWithoutItsOldTags(t *testing.T) {
	for _, name := range []string{"migrations/0001_a.sql", "migrations/clickhouse/0001_a.sql"} {
		r := newRepo(t)
		r.git("tag", "-d", "0.1.0")
		r.record()
		r.want(0, "0.2.0")
		r.write(name, "changed")
		r.commit("")
		r.want(1, "0.2.0")
		status, out := r.check("--record")
		require.Equal(t, 1, status, "a changed migration is never recorded anew")
		require.Contains(t, out, name)
		require.NoError(t, os.Remove(filepath.Join(r.dir, name)))
		r.commit("")
		r.want(1, "0.2.0")
	}
}

func TestList_NamesEveryMigrationOfARelease(t *testing.T) {
	r := newRepo(t)
	r.record()
	r.write("migrations/0002_b.sql", "two")
	r.commit("")
	status, out := r.check("0.2.0")
	require.Equal(t, 1, status)
	require.Contains(t, out, "--record")
	r.record()
	r.want(0, "0.2.0")
}

func TestNoListAndNoTag_IsSaid(t *testing.T) {
	r := newRepo(t)
	r.git("tag", "-d", "0.1.0")
	status, out := r.check("0.2.0")
	require.Zero(t, status)
	require.Contains(t, out, "no migration was compared")
}
