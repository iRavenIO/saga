package ingest

import (
	"compress/gzip"
	"encoding/binary"
	"errors"
	"io"
	"mime"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/ingest/otlp"
)

const (
	typeProtobuf = "application/x-protobuf"
	typeJSON     = "application/json"
)

// refusals counts the spans that were not taken, by the field and the rule they broke. A span in the trace of another is
// not among them: the route does not know of it, and the sender is not to know either.
type refusals map[domain.Invalid]int

func (r refusals) total() (n int) {
	for _, of := range r {
		n += of
	}
	return n
}

// String names the fields and the rules, which are ours, and nothing that was sent.
func (r refusals) String() string {
	list := make([]string, 0, len(r))
	for why, n := range r {
		list = append(list, why.Field+" "+why.Rule+" "+strconv.Itoa(n))
	}
	slices.Sort(list)
	return "spans that were not taken, by field and rule: " + strings.Join(list, ", ")
}

// postOTLP takes the spans of a standard OpenTelemetry library. It is a second door to the same batch as postSpans.
func (h *Handlers) postOTLP(w http.ResponseWriter, r *http.Request) error {
	b, err := h.begin(r, fromOTLP)
	if err != nil {
		return err
	}
	asJSON, err := otlpType(r)
	if err != nil {
		return err
	}
	spans, err := readOTLP(r, asJSON)
	if err != nil {
		return err
	}
	refused := refusals{}
	for _, v := range spans {
		s, err := v.Record()
		if err == nil {
			err = b.add(s)
		}
		var wrong *domain.Invalid
		if errors.As(err, &wrong) {
			refused[*wrong]++
		} else if err != nil {
			return err
		}
	}
	if err := b.send(r.Context()); err != nil {
		return err
	}
	return answerOTLP(w, asJSON, refused)
}

// otlpType tells JSON from protobuf, and refuses every other type.
func otlpType(r *http.Request) (asJSON bool, err error) {
	typ, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	charset, named := params["charset"]
	if err != nil || typ != typeProtobuf && typ != typeJSON || named && !strings.EqualFold(charset, "utf-8") {
		return false, httpx.Invalid("content-type")
	}
	return typ == typeJSON, nil
}

// readOTLP reads the spans of a body. Both what is sent and what it unpacks to are bounded while they are read.
func readOTLP(r *http.Request, asJSON bool) ([]*otlp.Span, error) {
	tooLarge := errs.New("invalid_request", map[string]any{"max_bytes": mostSpanBytes})
	if r.ContentLength > mostSpanBytes {
		return nil, tooLarge
	}
	sent := &capped{r: r.Body, left: mostSpanBytes}
	body := sent
	switch packed := r.Header.Values("Content-Encoding"); {
	case len(packed) == 0:
	case len(packed) == 1 && strings.EqualFold(packed[0], "gzip"):
		z, err := gzip.NewReader(sent)
		if err != nil {
			return nil, httpx.Invalid("content-encoding")
		}
		body = &capped{r: z, left: mostSpanBytes}
	default:
		return nil, httpx.Invalid("content-encoding")
	}
	spans, err := otlp.Decode(body, asJSON, mostSpanBytes)
	var bound *otlp.Bound
	switch {
	case err == nil && !body.broken:
		return spans, nil
	case sent.over || body.over || errors.Is(err, otlp.ErrTooLarge):
		return nil, tooLarge
	case errors.As(err, &bound):
		return nil, errs.New("invalid_request", map[string]any{"field": bound.Field, "max": bound.Max})
	}
	return nil, errs.New("invalid_request")
}

// answerOTLP writes an ExportTraceServiceResponse. partial_success is there only when a span was refused.
func answerOTLP(w http.ResponseWriter, asJSON bool, refused refusals) error {
	n, why := refused.total(), refused.String()
	if asJSON {
		answer := map[string]any{}
		if n > 0 {
			answer["partialSuccess"] = map[string]string{"rejectedSpans": strconv.Itoa(n), "errorMessage": why}
		}
		return httpx.JSON(w, http.StatusAccepted, answer)
	}
	var body []byte
	if n > 0 {
		// rejected_spans is field 1, a number, and error_message field 2, a text.
		partial := binary.AppendUvarint([]byte{1 << 3}, uint64(n))
		partial = append(binary.AppendUvarint(append(partial, 2<<3|2), uint64(len(why))), why...)
		body = append(binary.AppendUvarint([]byte{1<<3 | 2}, uint64(len(partial))), partial...)
	}
	w.Header().Set("Content-Type", typeProtobuf)
	w.WriteHeader(http.StatusAccepted)
	_, err := io.Writer(w).Write(body)
	return err
}
