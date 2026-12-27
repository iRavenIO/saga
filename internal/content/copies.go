package content

import (
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
)

// Some answers hold their text a second time, in pieces: token by token with alternatives and the numbers of
// their bytes (logprobs), or word by word or token by token with times (transcriptions). Joining cannot put
// these together again, so while a mask is on their values are replaced by null. The field stays, so that a
// reader sees that there was one. A name inside a string is a text and is not looked at.

// frame is an object or a list that is open while a document is read.
type frame struct {
	key        string // the field that holds it
	object     bool
	start      int // where it begins
	edits      int // how many edits there were when it began
	items      int
	numbers    bool // every item so far is a number
	objects    bool // an item is an object
	worded     bool // an item is an object with the field word
	word       bool // this object has the field word
	kind       string
	inFrom, to int // the value of its field input
}

// replaceable tells whether the value of this frame is a copy of a text. open says that the document ended
// inside it: then what cannot be told apart from a copy is one.
func (f *frame) replaceable(open bool) bool {
	switch f.key {
	case "logprobs", "top_logprobs":
		return true
	case "words":
		return !f.object && (f.worded || open && (f.objects || f.items == 0))
	case "tokens":
		return !f.object && f.numbers && (f.items > 0 || open)
	}
	return false
}

type edit struct{ from, to int }

// copies gives the places of the copies of a text in one JSON document, in order, and the strings that are the
// text of a segment of a transcription. Of a document that ends early, everything from a copy that was not
// read to its end is one place, and cut is true.
func copies(doc string) (edits []edit, segments []piece, cut bool) {
	d := json.NewDecoder(strings.NewReader(doc))
	d.UseNumber()
	var open []*frame
	key, keyed, keyEnd := "", false, 0
	// valueAt is where the value that follows the byte i begins.
	valueAt := func(i int) int {
		for i < len(doc) && strings.IndexByte(" \t\r\n:,", doc[i]) >= 0 {
			i++
		}
		return i
	}
	for {
		before := int(d.InputOffset())
		t, err := d.Token()
		if err != nil {
			if errors.Is(err, io.EOF) && len(open) == 0 {
				return edits, segments, false
			}
			break
		}
		end := int(d.InputOffset())
		var in *frame
		if len(open) > 0 {
			in = open[len(open)-1]
		}
		if delim, ok := t.(json.Delim); ok && (delim == '}' || delim == ']') {
			open = open[:len(open)-1]
			if in.replaceable(false) {
				edits = append(edits[:in.edits], edit{in.start, end})
			}
			// What a tool is called with is content, whatever its fields are called.
			if in.kind == "tool_use" || in.kind == "server_tool_use" {
				edits = slices.DeleteFunc(edits, func(e edit) bool { return e.from >= in.inFrom && e.to <= in.to })
			}
			if len(open) > 0 {
				if up := open[len(open)-1]; up.object && in.key == "input" {
					up.inFrom, up.to = in.start, end
				}
			}
			continue
		}
		if s, ok := t.(string); ok && in != nil && in.object && !keyed {
			key, keyed, keyEnd = s, true, end
			in.word = in.word || s == "word"
			if s == "word" && len(open) > 1 && !open[len(open)-2].object {
				open[len(open)-2].worded = true
			}
			continue
		}
		name := ""
		if keyed {
			name = key
		}
		keyed = false
		if in != nil && !in.object {
			in.items++
			_, number := t.(json.Number)
			in.numbers = in.numbers && number
			in.objects = in.objects || t == json.Delim('{')
		}
		switch v := t.(type) {
		case json.Delim:
			open = append(open, &frame{key: name, object: v == '{', start: end - 1, edits: len(edits), numbers: true})
			continue
		case string:
			if in != nil && name == "type" {
				in.kind = v
			}
			if name == "text" && len(open) > 1 && open[len(open)-2].key == "segments" && !open[len(open)-2].object {
				start := before + strings.IndexByte(doc[before:end], '"')
				segments = append(segments, piece{start, end, v, v})
			}
		}
		if (name == "logprobs" || name == "top_logprobs") && t != nil {
			edits = append(edits, edit{valueAt(keyEnd), end})
		}
	}
	// The document ends early. The outermost copy that was begun takes all that follows its name.
	for _, f := range open {
		if f.replaceable(true) {
			return append(edits[:f.edits], edit{f.start, len(doc)}), segments, true
		}
	}
	if keyed && (key == "logprobs" || key == "top_logprobs" || key == "words" || key == "tokens") {
		if at := valueAt(keyEnd); at < len(doc) {
			edits = append(edits, edit{at, len(doc)})
		}
		return edits, segments, true
	}
	return edits, segments, false
}

// nulled replaces every copy in one JSON document by null.
func nulled(doc string) string {
	edits, _, _ := copies(doc)
	if len(edits) == 0 {
		return doc
	}
	var b strings.Builder
	last := 0
	for _, e := range edits {
		b.WriteString(doc[last:e.from])
		b.WriteString("null")
		last = e.to
	}
	b.WriteString(doc[last:])
	return b.String()
}

// body treats a text that is no stream: in a JSON document, also one that was cut, the copies become null and
// the segments of a transcription are masked as one text. Anything else is returned as it is.
func (m Masks) body(text string, truncated bool) string {
	trimmed := strings.TrimLeft(text, " \t\r\n")
	if !strings.HasPrefix(trimmed, "{") && !strings.HasPrefix(trimmed, "[") || !truncated && !json.Valid([]byte(text)) {
		return text
	}
	text = nulled(text)
	_, segments, _ := copies(text)
	places := make([]int, len(segments))
	for i := range places {
		places[i] = i
	}
	m.join(segments, places, truncated)
	out, ok := rewrite(text, segments)
	if !ok {
		return ""
	}
	return out
}

// nulledEvents does the same in each event of a stream. A line that is no JSON is left for the reader of the
// stream, which refuses or drops it.
func nulledEvents(text string) string {
	lines := strings.SplitAfter(text, "\n")
	for i, line := range lines {
		data, is := strings.CutPrefix(strings.TrimPrefix(line, "\ufeff"), "data:")
		if payload := strings.TrimSpace(data); is && json.Valid([]byte(payload)) {
			lines[i] = strings.Replace(line, payload, nulled(payload), 1)
		}
	}
	return strings.Join(lines, "")
}
