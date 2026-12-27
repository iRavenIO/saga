// Package apitest holds the answers of real handlers against openapi.yaml, for tests only.
package apitest

import (
	"encoding/json"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
)

var load = sync.OnceValues(func() (*openapi3.T, error) {
	_, here, _, _ := runtime.Caller(0)
	return openapi3.NewLoader().LoadFromFile(filepath.Join(filepath.Dir(here), "..", "..", "openapi.yaml"))
})

// Operation finds the described operation of a request.
func Operation(t testing.TB, method, path string) *openapi3.Operation {
	t.Helper()
	doc, err := load()
	if err != nil {
		t.Fatal(err)
	}
	path, _, _ = strings.Cut(path, "?")
	want := strings.Split(path, "/")
	var found *openapi3.PathItem
	literal := -1
	for template, item := range doc.Paths.Map() {
		parts := strings.Split(template, "/")
		rest := strings.HasSuffix(template, "{path}")
		if len(parts) != len(want) && !(rest && len(want) >= len(parts)) {
			continue
		}
		n, ok := 0, true
		for i, p := range parts {
			switch {
			case p == want[i]:
				n++
			case !strings.HasPrefix(p, "{"):
				ok = false
			}
		}
		if ok && n > literal {
			found, literal = item, n
		}
	}
	if found == nil || found.GetOperation(method) == nil {
		t.Fatalf("openapi.yaml does not describe %s %s", method, path)
	}
	return found.GetOperation(method)
}

// Answer fails the test when an answer is not what openapi.yaml says. An answer that is not JSON (a stream) is
// not looked at.
func Answer(t testing.TB, method, path string, status int, body []byte) {
	t.Helper()
	var value any
	if len(body) > 0 && json.Unmarshal(body, &value) != nil {
		return
	}
	op := Operation(t, method, path)
	response := op.Responses.Value(strconv.Itoa(status))
	if response == nil && status >= 400 {
		response = op.Responses.Value("default")
	}
	if response == nil {
		t.Errorf("openapi.yaml: %s %s has no answer %d", method, path, status)
		return
	}
	media := response.Value.Content.Get("application/json")
	if media == nil {
		// A file of another type is not looked at, though a few of its bytes can read as JSON.
		if value != nil && len(response.Value.Content) == 0 {
			t.Errorf("openapi.yaml: %s %s %d says no body, got %s", method, path, status, body)
		}
		return
	}
	if c := response.Value.Content; len(body) == 0 && (c.Get("text/event-stream") != nil || c.Get("application/x-protobuf") != nil) {
		return // a stream that sent nothing, or a protobuf message without a field
	}
	if err := media.Schema.Value.VisitJSON(value, openapi3.MultiErrors()); err != nil {
		t.Errorf("openapi.yaml: %s %s %d does not fit: %v\n%s", method, path, status, err, body)
	}
}

// Fields fails the test when the described request body does not name exactly the JSON fields of body,
// without those in not.
func Fields(t testing.TB, method, path string, body any, not ...string) {
	t.Helper()
	op := Operation(t, method, path)
	if op.RequestBody == nil {
		t.Fatalf("openapi.yaml: %s %s has no body", method, path)
	}
	var described, read []string
	for name := range op.RequestBody.Value.Content.Get("application/json").Schema.Value.Properties {
		described = append(described, name)
	}
	for f := range reflect.TypeOf(body).Fields() {
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if !slices.Contains(not, name) {
			read = append(read, name)
		}
	}
	slices.Sort(described)
	slices.Sort(read)
	if !slices.Equal(described, read) {
		t.Errorf("openapi.yaml: %s %s describes %v, the handler reads %v", method, path, described, read)
	}
}
