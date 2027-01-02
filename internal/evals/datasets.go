package evals

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/once"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
)

const (
	mostItems     = 1000
	mostPerson    = 64
	mostItemBytes = 8 << 20
	mostSpans     = 10_000
	someSpans     = 1000
	itemPage      = 100
)

type dataset struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Version     int64  `json:"version"`
	Items       int64  `json:"items"`
	EditVersion int64  `json:"edit_version"`

	HeldOut *domain.Parts `json:"held_out,omitempty"`
	// Sizes is only in the answer about one dataset, and not while items have no group. It has the two parts of a dataset
	// with a held-out part, and else All.
	Sizes *sizes `json:"sizes,omitempty"`
}

// sizes is how much the held-out part of a dataset holds and how much the rest.
type sizes struct {
	All     *partSize `json:"all,omitempty"`
	HeldOut *partSize `json:"held_out,omitempty"`
	Rest    *partSize `json:"rest,omitempty"`
}

// partSize is how much a part holds, and how much a comparison on it can show.
type partSize struct {
	chq.Size
	Shows shows `json:"shows"`
}

func showDataset(d store.Dataset) dataset {
	return dataset{ID: d.ID, Name: d.Name, Description: d.Description, Version: d.ItemVersion, Items: d.Items, EditVersion: d.Version, HeldOut: d.HeldOut}
}

type datasetItem struct {
	ID        string          `json:"id"`
	Version   uint32          `json:"version"`
	Input     json.RawMessage `json:"input"`
	Expected  json.RawMessage `json:"expected"`
	Meta      json.RawMessage `json:"meta"`
	FromTrace *string         `json:"from_trace,omitempty"`
	FromSpan  *string         `json:"from_span,omitempty"`
	AddedAt   time.Time       `json:"added_at"`
	Group     string          `json:"group"`
	Person    string          `json:"person,omitempty"`
	Outside   *bool           `json:"outside,omitempty"`
}

// shown is a side of an item in an answer: an object or a list as it is, and everything else as a text.
func shown(text string) json.RawMessage {
	if at := strings.TrimLeft(text, " \t\r\n"); at != "" && (at[0] == '{' || at[0] == '[') && json.Valid([]byte(text)) {
		return json.RawMessage(text)
	}
	b, _ := json.Marshal(text)
	return b
}

// kept is a side of an item as it is stored: the JSON of an object or a list, or the text itself.
func kept(raw json.RawMessage) (string, bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", true
	}
	if raw[0] == '{' || raw[0] == '[' {
		var out bytes.Buffer
		err := json.Compact(&out, raw)
		return out.String(), err == nil
	}
	var text string
	return text, json.Unmarshal(raw, &text) == nil
}

func showDatasetItem(i chq.Item) datasetItem {
	return datasetItem{i.ID, i.Version, shown(i.Input), shown(i.Expected), json.RawMessage(i.Meta), &i.FromTrace, &i.FromSpan, i.AddedAt, i.Group, i.Person, nil}
}

func datasetFault(err error) error { return fault(err, "datasets") }

func (h *Handlers) ofPath(r *http.Request) (store.Dataset, error) {
	id, err := pathID(r, "id", "dts")
	if err != nil {
		return store.Dataset{}, err
	}
	d, err := h.Datasets.Get(r.Context(), id)
	return d, datasetFault(err)
}

func (h *Handlers) listDatasets(w http.ResponseWriter, r *http.Request) error {
	list, err := h.Datasets.List(r.Context())
	if err != nil {
		return datasetFault(err)
	}
	out := make([]dataset, len(list))
	for i, d := range list {
		out[i] = showDataset(d)
	}
	return onePage(w, "datasets", out)
}

func (h *Handlers) getDataset(w http.ResponseWriter, r *http.Request) error {
	d, err := h.ofPath(r)
	if err != nil {
		return err
	}
	out := showDataset(d)
	if out.Sizes, err = h.sizes(r.Context(), d); err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, out)
}

func (h *Handlers) sizes(ctx context.Context, d store.Dataset) (*sizes, error) {
	left, err := h.Traces.Ungrouped(ctx, d.ID, d.ItemVersion)
	if err != nil || left > 0 {
		return nil, err
	}
	var out sizes
	size := func(pick chq.Pick) (*partSize, error) {
		s, err := h.Traces.SizeOf(ctx, d.ID, d.ItemVersion, pick)
		return &partSize{s, showsWith(s.Groups)}, err
	}
	if d.HeldOut == nil {
		out.All, err = size(chq.Pick{})
		return &out, err
	}
	if out.HeldOut, err = size(chq.Pick{In: d.HeldOut}); err != nil {
		return nil, err
	}
	out.Rest, err = size(chq.Pick{Out: d.HeldOut})
	return &out, err
}

func checkDataset(name, description string, held *domain.Parts) error {
	if held != nil && !held.Valid() {
		return httpx.Invalid("held_out")
	}
	if !okName(name, mostName) {
		return httpx.Invalid("name")
	}
	if utf8.RuneCountInString(description) > mostDescription {
		return httpx.Invalid("description")
	}
	return nil
}

func (h *Handlers) createDataset(w http.ResponseWriter, r *http.Request) error {
	if id, ok := once.Found(r.Context()); ok {
		v, err := h.Datasets.Get(r.Context(), id)
		if err != nil {
			return datasetFault(err)
		}
		return httpx.JSON(w, http.StatusCreated, showDataset(v))
	}
	var in struct {
		Name        string `json:"name"`
		Description string `json:"description"`

		HeldOut *domain.Parts `json:"held_out"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	if err := checkDataset(in.Name, in.Description, in.HeldOut); err != nil {
		return err
	}
	d, err := h.Datasets.Create(r.Context(), in.Name, in.Description, in.HeldOut)
	if err != nil {
		return datasetFault(err)
	}
	return httpx.JSON(w, http.StatusCreated, showDataset(d))
}

func (h *Handlers) changeDataset(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r, "id", "dts")
	if err != nil {
		return err
	}
	var in struct {
		Version     *int64  `json:"version"`
		Name        *string `json:"name"`
		Description *string `json:"description"`

		HeldOut *domain.Parts `json:"held_out"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	if in.Version == nil {
		return httpx.Invalid("version")
	}
	d, err := h.Datasets.Change(r.Context(), id, *in.Version, func(d *store.Dataset) error {
		set(&d.Name, in.Name)
		set(&d.Description, in.Description)
		held := cmp.Or(in.HeldOut, d.HeldOut)
		if err := checkDataset(d.Name, d.Description, held); err != nil {
			return err
		}
		return holdOut(d, held)
	})
	if err != nil {
		return datasetFault(err)
	}
	return httpx.JSON(w, http.StatusOK, showDataset(d))
}

// holdOut names the held-out part of a dataset, once and only while nothing of it was seen.
func holdOut(d *store.Dataset, held *domain.Parts) error {
	switch {
	case held == nil:
		return nil
	case d.HeldOut != nil && d.HeldOut.Text() == held.Text():
		return nil
	case d.HeldOut != nil:
		return errs.New("held_out_fixed")
	}
	if seen, err := d.Seen(*held); err != nil {
		return err
	} else if seen {
		return errs.New("held_out_seen")
	}
	d.HeldOut = held
	return nil
}

func (h *Handlers) deleteDataset(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r, "id", "dts")
	if err != nil {
		return err
	}
	// Without the trace store the items would stay for ever with nothing that names them.
	spans, err := h.Write(r.Context())
	if err != nil {
		return traceFault(r.Context(), err)
	}
	if err := h.Datasets.Delete(r.Context(), id); err != nil {
		return datasetFault(err)
	}
	if err := spans.DropDataset(r.Context(), h.Tenant, id); err != nil {
		return traceFault(r.Context(), err)
	}
	return httpx.NoContent(w)
}

// versionOf reads the parameter version, which is the present version when it is not there.
func versionOf(r *http.Request, d store.Dataset) (int64, error) {
	s := r.URL.Query().Get("version")
	if s == "" {
		return d.ItemVersion, nil
	}
	n, err := strconv.ParseInt(s, 10, 32)
	if err != nil || n < 0 || n > d.ItemVersion {
		return 0, httpx.Invalid("version")
	}
	return n, nil
}

func (h *Handlers) listItems(w http.ResponseWriter, r *http.Request) error {
	d, err := h.ofPath(r)
	if err != nil {
		return err
	}
	page, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	version, err := versionOf(r, d)
	if err != nil {
		return err
	}
	after, err := itemCursor(page.Cursor)
	if err != nil {
		return err
	}
	pick, err := picked(r)
	if err != nil {
		return err
	}
	items, more, err := h.Traces.Items(r.Context(), d.ID, version, pick, after, page.Limit)
	if err != nil {
		return err
	}
	out := make([]datasetItem, len(items))
	for i, v := range items {
		if pick.In != nil && !pick.Has(d.ID, v.Group) {
			return errs.New("groups_not_ready")
		}
		out[i] = showDatasetItem(v)
	}
	if err := h.origins(r.Context(), d.ID, items, out); err != nil {
		return err
	}
	if !holds(r, readContent) {
		for i := range out {
			out[i].FromTrace, out[i].FromSpan = nil, nil
		}
	}
	h.Record.Open(r.Context(), credential.From(r.Context()), from(items)...)
	w.Header().Set("Cache-Control", "private, no-store")
	return httpx.JSON(w, http.StatusOK, map[string]any{"items": out, "version": version, "next_cursor": cursorAfter(more, func() string { return items[len(items)-1].ID })})
}

// origins fills in of each item whose it is and whether it came from outside. Both are said of an item that was made from a trace
// only while the trace is stored.
func (h *Handlers) origins(ctx context.Context, dataset string, items []chq.Item, out []datasetItem) error {
	no, traces, calls := false, []string{}, [][2]string{}
	for i, v := range items {
		if v.FromTrace == "" {
			out[i].Outside = &no
			continue
		}
		traces, calls = append(traces, v.FromTrace), append(calls, [2]string{v.FromTrace, v.FromSpan})
	}
	if len(traces) == 0 {
		return nil
	}
	who, err := h.Traces.WhoOf(ctx, traces)
	if err != nil {
		return err
	}
	tagged := map[[2]string]bool{}
	if tag := h.OutsideTag(); tag != "" {
		if tagged, err = h.Traces.Tagged(ctx, calls, tag); err != nil {
			return err
		}
	}
	secret, err := h.Datasets.Secret(ctx, dataset)
	if err != nil {
		return datasetFault(err)
	}
	for i, v := range items {
		if v.FromTrace == "" {
			continue
		}
		if user := who[v.FromTrace].User; user != "" {
			out[i].Person = personOf(secret, user)
		}
		if outside, known := tagged[[2]string{v.FromTrace, v.FromSpan}]; known {
			out[i].Outside = &outside
		}
	}
	return nil
}

// personOf stands for a person in one dataset.
func personOf(secret []byte, person string) string {
	m := hmac.New(sha256.New, secret)
	m.Write([]byte(person))
	return hex.EncodeToString(m.Sum(nil)[:16])
}

// picked reads the parameters of and take, which come together.
func picked(r *http.Request) (chq.Pick, error) {
	q := r.URL.Query()
	if !q.Has("of") && !q.Has("take") {
		return chq.Pick{}, nil
	}
	var p domain.Parts
	var err error
	if p.Of, err = strconv.Atoi(q.Get("of")); err != nil {
		return chq.Pick{}, httpx.Invalid("of")
	}
	for _, s := range strings.Split(q.Get("take"), ",") {
		n, err := strconv.Atoi(s)
		if err != nil {
			return chq.Pick{}, httpx.Invalid("take")
		}
		p.Take = append(p.Take, n)
	}
	if !p.Valid() {
		return chq.Pick{}, httpx.Invalid("take")
	}
	return chq.Pick{In: &p}, nil
}

// itemCursor is the item after which a page begins.
func itemCursor(s string) (string, error) {
	var after string
	if s == "" {
		return "", nil
	}
	if err := httpx.DecodeCursor(s, &after); err != nil {
		return "", err
	}
	if len(after) > 64 {
		return "", httpx.Invalid("cursor")
	}
	return after, nil
}

func cursorAfter(more bool, last func() string) *string {
	if !more {
		return nil
	}
	c := httpx.EncodeCursor(last())
	return &c
}

// countTries bounds how often the items are counted anew because others write at the same time.
const countTries = 10

// counted writes how many items the dataset has now, and gives how many came with this version. A version that came
// after it has its items too, and may have been counted before they were there. Two who count at once can write in the
// wrong order, so each looks again until what is written is what it counts.
func (h *Handlers) counted(ctx context.Context, id string, version int64) (int64, error) {
	_, came, err := h.Traces.CountItems(ctx, id, version, chq.Pick{})
	if err != nil {
		return 0, err
	}
	for range countTries {
		d, err := h.Datasets.Get(ctx, id)
		if err != nil {
			return 0, datasetFault(err)
		}
		all, _, err := h.Traces.CountItems(ctx, id, d.ItemVersion, chq.Pick{})
		if err != nil {
			return 0, err
		}
		if all == d.Items {
			break
		}
		if err := h.Datasets.Counted(ctx, id, d.ItemVersion, all); err != nil {
			return 0, datasetFault(err)
		}
	}
	return came, nil
}

func (h *Handlers) addItems(w http.ResponseWriter, r *http.Request) error {
	d, err := h.ofPath(r)
	if err != nil {
		return err
	}
	var in struct {
		Items []struct {
			Input    json.RawMessage `json:"input"`
			Expected json.RawMessage `json:"expected"`
			Meta     json.RawMessage `json:"meta"`
			Group    *string         `json:"group"`
			Person   *string         `json:"person"`
		} `json:"items"`
	}
	if err := httpx.Decode(r, &in, mostItemBytes); err != nil {
		return err
	}
	if len(in.Items) == 0 || len(in.Items) > mostItems {
		return httpx.Invalid("items")
	}
	items, added := make([]chq.Item, len(in.Items)), make([]string, len(in.Items))
	var secret []byte
	for i, v := range in.Items {
		wrong := func(field string) error {
			return errs.New("invalid_request", map[string]any{"index": i, "field": field})
		}
		item := chq.Item{Meta: "{}"}
		var ok bool
		if item.Input, ok = kept(v.Input); !ok || item.Input == "" {
			return wrong("input")
		}
		if item.Expected, ok = kept(v.Expected); !ok {
			return wrong("expected")
		}
		if len(v.Meta) > 0 && string(v.Meta) != "null" {
			if v.Meta[0] != '{' {
				return wrong("meta")
			}
			item.Meta = string(v.Meta)
		}
		if v.Group != nil && !okName(*v.Group, mostName) {
			return wrong("group")
		}
		item.Group = groupOf(d.ID, v.Group, item.Input)
		if v.Person != nil {
			if !okName(*v.Person, mostPerson) {
				return wrong("person")
			}
			if secret == nil {
				if secret, err = h.Datasets.Secret(r.Context(), d.ID); err != nil {
					return datasetFault(err)
				}
			}
			item.Person = personOf(secret, *v.Person)
		}
		items[i] = item
	}
	spans, err := h.Write(r.Context())
	if err != nil {
		return traceFault(r.Context(), err)
	}
	to, err := h.Datasets.NextVersion(r.Context(), d.ID)
	if err != nil {
		return datasetFault(err)
	}
	// A repeated request has the same write, so its rows replace those that are there.
	for i := range items {
		items[i].ID, items[i].AddedAt = to.Item(i), to.At
		added[i] = items[i].ID
	}
	if err := spans.AddItems(r.Context(), h.Tenant, d.ID, to.Version, items); err != nil {
		return traceFault(r.Context(), err)
	}
	if _, err := h.counted(r.Context(), d.ID, to.Version); err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusCreated, map[string]any{"ids": added, "version": to.Version})
}

func (h *Handlers) removeItem(w http.ResponseWriter, r *http.Request) error {
	d, err := h.ofPath(r)
	if err != nil {
		return err
	}
	item, err := pathID(r, "item", "dsi")
	if err != nil {
		return err
	}
	there, err := h.Traces.HasItem(r.Context(), d.ID, item)
	if err != nil {
		return err
	}
	if !there {
		return errs.New("not_found")
	}
	spans, err := h.Write(r.Context())
	if err != nil {
		return traceFault(r.Context(), err)
	}
	to, err := h.Datasets.NextVersion(r.Context(), d.ID)
	if err != nil {
		return datasetFault(err)
	}
	if err := spans.RemoveItem(r.Context(), h.Tenant, d.ID, item, to.Version, h.Clock.Now()); err != nil {
		return traceFault(r.Context(), err)
	}
	if _, err := h.counted(r.Context(), d.ID, to.Version); err != nil {
		return err
	}
	return httpx.NoContent(w)
}

// addSpans makes items of the calls that pass a filter. The route has asked for saga.evals.write. The items show the
// content of these calls, so whoever makes them needs what reading one trace with its content needs.
func (h *Handlers) addSpans(w http.ResponseWriter, r *http.Request) error {
	if err := also(r, readTraces); err != nil {
		return err
	}
	if err := also(r, readContent); err != nil {
		return err
	}
	d, err := h.ofPath(r)
	if err != nil {
		return err
	}
	var in struct {
		Filter json.RawMessage `json:"filter"`
		Limit  *int            `json:"limit"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	limit := someSpans
	set(&limit, in.Limit)
	if limit < 1 || limit > mostSpans {
		return httpx.Invalid("limit")
	}
	var asked domain.Filter
	body := json.NewDecoder(bytes.NewReader(in.Filter))
	body.DisallowUnknownFields()
	if len(in.Filter) == 0 || len(in.Filter) > mostFilter || body.Decode(&asked) != nil || asked.Check() != "" || asked.Q != "" {
		return httpx.Invalid("filter")
	}
	if f := within(asked, h.Clock.Now()); !f.From.Before(f.To) {
		return httpx.Invalid("filter")
	}
	if !h.Kept() {
		return errs.New("content_not_kept")
	}
	spans, err := h.Write(r.Context())
	if err != nil {
		return traceFault(r.Context(), err)
	}
	to, err := h.Datasets.NextVersion(r.Context(), d.ID)
	if err != nil {
		return datasetFault(err)
	}
	if to.Again {
		// The store copies in blocks, so a part can be there. Only what it lacks is still to come.
		_, came, err := h.Traces.CountItems(r.Context(), d.ID, to.Version, chq.Pick{})
		if err != nil {
			return err
		}
		limit -= int(came)
	}
	if limit > 0 {
		if err := spans.AddSpans(r.Context(), h.Tenant, d.ID, to.Version, within(asked, to.At), limit, h.Clock.Now()); err != nil {
			return traceFault(r.Context(), err)
		}
	}
	added, err := h.counted(r.Context(), d.ID, to.Version)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusCreated, map[string]any{"added": added, "version": to.Version})
}

// within gives the filter with both ends of its time: up to now, and a day long, where it names none.
func within(f domain.Filter, now time.Time) domain.Filter {
	if f.To.IsZero() {
		f.To = now.Add(time.Millisecond)
	}
	if f.From.IsZero() {
		f.From = f.To.Add(-24 * time.Hour)
	}
	return f
}

// eachItem gives every picked item of a version in the order of the ids, and holds a page of them at a time.
func (h *Handlers) eachItem(ctx context.Context, id string, version int64, pick chq.Pick, each func(chq.Item) error) error {
	for after, more := "", true; more; {
		var items []chq.Item
		var err error
		if items, more, err = h.Traces.Items(ctx, id, version, pick, after, itemPage); err != nil {
			return err
		}
		for _, v := range items {
			if err := each(v); err != nil {
				return err
			}
			after = v.ID
		}
		more = more && len(items) > 0
	}
	return nil
}

// exportItems gives the items as a file. Content leaves in bulk here, as with the export of traces: the route has asked for
// saga.export, and nothing leaves that is not published first.
func (h *Handlers) exportItems(w http.ResponseWriter, r *http.Request) error {
	if err := also(r, readContent); err != nil {
		return err
	}
	d, err := h.ofPath(r)
	if err != nil {
		return err
	}
	version, err := versionOf(r, d)
	if err != nil {
		return err
	}
	items, _, err := h.Traces.CountItems(r.Context(), d.ID, version, chq.Pick{})
	if err != nil {
		return err
	}
	line, format := plainLine, "jsonl"
	switch r.URL.Query().Get("format") {
	case "", "jsonl":
	case "finetune":
		line, format = trainingLine, "finetune"
		// The number stands before the lines, so the items are read twice.
		skipped := 0
		err := h.eachItem(r.Context(), d.ID, version, chq.Pick{}, func(i chq.Item) error {
			if _, ok := line(i); !ok {
				skipped++
			}
			return nil
		})
		if err != nil {
			return err
		}
		items -= int64(skipped)
		w.Header().Set("odin-skipped", strconv.Itoa(skipped))
	default:
		return httpx.Invalid("format")
	}
	if h.Events.Publish(r.Context(), exported, doer(r), map[string]any{"dataset": d.ID, "version": version, "format": format, "items": items}) != nil {
		w.Header().Del("odin-skipped")
		return errs.New("queue_unavailable")
	}
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Content-Disposition", `attachment; filename="`+d.ID+`.jsonl"`)
	sent := false
	// Only the ids of the traces are held, not the items.
	var given []string
	tell := func() {
		h.Record.Open(r.Context(), credential.From(r.Context()), given...)
		given = given[:0]
	}
	err = h.eachItem(r.Context(), d.ID, version, chq.Pick{}, func(i chq.Item) error {
		text, ok := line(i)
		if !ok {
			return nil
		}
		sent = true
		for _, id := range from([]chq.Item{i}) {
			if !slices.Contains(given, id) {
				given = append(given, id)
			}
		}
		if len(given) >= recordAtOnce {
			tell()
		}
		_, err := w.Write(append(text, '\n'))
		return err
	})
	tell()
	if err != nil && !sent {
		for _, name := range []string{"Content-Type", "Content-Disposition", "odin-skipped"} {
			w.Header().Del(name)
		}
		return err
	}
	if err != nil {
		// Part of the file is out. The connection is cut, so that nobody takes the part for the whole.
		_ = http.NewResponseController(w).SetWriteDeadline(time.Unix(1, 0))
	} else {
		w.WriteHeader(http.StatusOK)
	}
	return nil
}

// recordAtOnce is how many items of an export are recorded in one go.
const recordAtOnce = 100

// from gives the traces whose content these items show.
func from(items []chq.Item) []string {
	var out []string
	for _, i := range items {
		if i.FromTrace != "" && (i.Input != "" || i.Expected != "") && !slices.Contains(out, i.FromTrace) {
			out = append(out, i.FromTrace)
		}
	}
	return out
}

func plainLine(i chq.Item) ([]byte, bool) {
	b, err := json.Marshal(struct {
		Input    json.RawMessage `json:"input"`
		Expected json.RawMessage `json:"expected"`
		Meta     json.RawMessage `json:"meta"`
	}{shown(i.Input), shown(i.Expected), json.RawMessage(i.Meta)})
	return b, err == nil
}

// chatOf gives the messages of an input that is the body of a chat.
func chatOf(input string) (body map[string]json.RawMessage, messages []json.RawMessage, ok bool) {
	if json.Unmarshal([]byte(input), &body) != nil || json.Unmarshal(body["messages"], &messages) != nil || len(messages) == 0 {
		return nil, nil, false
	}
	return body, messages, true
}

// trainingLine is an item in the form that providers take for training: the messages of its input, and what was expected
// as the last answer.
func trainingLine(i chq.Item) ([]byte, bool) {
	_, messages, ok := chatOf(i.Input)
	answer := answerOf(i.Expected)
	if !ok || answer == "" {
		return nil, false
	}
	last, err := json.Marshal(domain.Message{Role: "assistant", Content: answer})
	if err != nil {
		return nil, false
	}
	b, err := json.Marshal(map[string]any{"messages": append(messages, last)})
	return b, err == nil
}

// answerOf is the text of an expected answer: that of the answer of a chat door, whose body a trace keeps, or the text
// itself.
func answerOf(expected string) string {
	if text, err := replyText([]byte(expected)); err == nil {
		return text
	}
	var blocks struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if json.Unmarshal([]byte(expected), &blocks) == nil && len(blocks.Content) > 0 {
		var out strings.Builder
		for _, b := range blocks.Content {
			out.WriteString(b.Text)
		}
		return out.String()
	}
	return expected
}

var errNoReply = errors.New("evals: no answer")

// replyText is the text of the answer of a chat.
func replyText(body []byte) (string, error) {
	var c struct {
		Choices []struct {
			Message struct {
				Content   *string         `json:"content"`
				ToolCalls json.RawMessage `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if json.Unmarshal(body, &c) != nil || len(c.Choices) == 0 {
		return "", errNoReply
	}
	m := c.Choices[0].Message
	if m.Content != nil && *m.Content != "" {
		return *m.Content, nil
	}
	if len(m.ToolCalls) > 0 && string(m.ToolCalls) != "null" {
		return string(m.ToolCalls), nil
	}
	return "", errNoReply
}
