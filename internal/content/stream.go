package content

import (
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/iRavenIO/odin/pkg/detect"
)

// A streamed answer is a list of events (server-sent events), each with a piece of a text. A value is often split
// over several pieces, so the masks also read the pieces of each text joined, and put the result back where the
// pieces stand. The formats are those of chat completions, messages and responses.

// mostDeep bounds the nesting of one event.
const mostDeep = 64

// metadata are the fields that say what an event is and belongs to. They are not text of an answer, and joined
// over all events their ids would read as long numbers.
var metadata = map[string]bool{"id": true, "object": true, "model": true, "type": true, "role": true,
	"finish_reason": true, "stop_reason": true, "system_fingerprint": true, "service_tier": true, "item_id": true,
	"response_id": true, "call_id": true, "status": true, "obfuscation": true, "signature": true}

// indexes say which choice, block, item or part a piece belongs to. content_index is left out: a reader joins
// the output text of one item whatever its part.
var indexes = []string{"index", "output_index", "summary_index"}

// isEventStream tells whether the text begins as a stream of events does.
func isEventStream(text string) bool {
	t := strings.TrimLeft(text, "\ufeff\r\n")
	if strings.HasPrefix(t, "data:") || strings.HasPrefix(t, "event:") {
		return true
	}
	return (strings.HasPrefix(t, ":") || strings.HasPrefix(t, "id:") || strings.HasPrefix(t, "retry:")) &&
		strings.Contains(t, "\ndata:")
}

// readableAnswer tells whether the answer to a request for a stream, which is no stream of events, can still be
// read: one JSON value, such as an error, also one that was cut, or the reference of a file.
func readableAnswer(text string, truncated bool) bool {
	if strings.HasPrefix(text, "odin-media://") {
		return !strings.ContainsAny(text, " \r\n")
	}
	d := json.NewDecoder(strings.NewReader(text))
	var v json.RawMessage
	if err := d.Decode(&v); err != nil {
		return truncated && errors.Is(err, io.ErrUnexpectedEOF)
	}
	return strings.TrimSpace(text[d.InputOffset():]) == ""
}

// piece is one string value of an event: the bytes of the text that hold it, quotes included, and what it says.
type piece struct {
	start, end  int
	said, masks string
}

type stream struct {
	pieces []piece
	// texts holds, for each text of the answer, the places of its pieces in order.
	texts map[string][]int
}

// events masks the joined texts of a stream. ok is false when a line cannot be read, except for a last line
// that the cut broke, which is dropped.
func (m Masks) events(text string, truncated bool) (string, bool) {
	s := &stream{texts: map[string][]int{}}
	for at := 0; at < len(text); {
		end := strings.IndexByte(text[at:], '\n')
		next := at + end + 1
		if end < 0 {
			end, next = len(text)-at, len(text)
		}
		line := strings.TrimRight(text[at:at+end], "\r")
		if at == 0 {
			line = strings.TrimPrefix(line, "\ufeff")
		}
		if !s.line(text, line, at+strings.Index(text[at:at+end], line)) {
			if !truncated || strings.TrimSpace(text[next:]) != "" {
				return "", false
			}
			text = text[:at]
			break
		}
		at = next
	}
	for _, places := range s.texts {
		m.join(s.pieces, places, truncated)
	}
	return rewrite(text, s.pieces)
}

// rewrite puts what the masks made of each piece where the piece stands. The pieces are in the order of the text.
func rewrite(text string, pieces []piece) (string, bool) {
	var b strings.Builder
	last := 0
	for _, p := range pieces {
		if p.masks == p.said {
			continue
		}
		b.WriteString(text[last:p.start])
		var q strings.Builder
		e := json.NewEncoder(&q)
		e.SetEscapeHTML(false)
		if e.Encode(p.masks) != nil {
			return "", false
		}
		b.WriteString(strings.TrimSuffix(q.String(), "\n"))
		last = p.end
	}
	b.WriteString(text[last:])
	return b.String(), true
}

// line reads one line that begins at the byte at of the text.
func (s *stream) line(text, line string, at int) bool {
	data, is := strings.CutPrefix(line, "data:")
	if !is {
		return line == "" || strings.HasPrefix(line, ":") || strings.HasPrefix(line, "event:") ||
			strings.HasPrefix(line, "id:") || strings.HasPrefix(line, "retry:")
	}
	payload := strings.TrimSpace(data)
	if payload == "" || payload == "[DONE]" {
		return true
	}
	root, ok := parse(payload)
	if !ok {
		return false
	}
	at += len("data:") + strings.Index(data, payload)
	s.event(root, at)
	return true
}

// node is a JSON value with the place of a string value in its line.
type node struct {
	key        string
	open       byte // '{', '[', '"' for a string, '0' for anything else
	said       string
	start, end int
	kids       []*node
}

func (n *node) get(key string) string {
	for _, k := range n.kids {
		if k.key == key && (k.open == '"' || k.open == '0') {
			return k.said
		}
	}
	return ""
}

// parse reads one JSON value without recursion.
func parse(payload string) (*node, bool) {
	if !json.Valid([]byte(payload)) {
		return nil, false
	}
	d := json.NewDecoder(strings.NewReader(payload))
	d.UseNumber()
	top := &node{open: '['}
	open := []*node{top}
	key, keyed := "", false
	for {
		before := int(d.InputOffset())
		t, err := d.Token()
		if errors.Is(err, io.EOF) {
			return top.kids[0], true
		}
		if err != nil {
			return nil, false
		}
		in := open[len(open)-1]
		if t == json.Delim('}') || t == json.Delim(']') {
			open = open[:len(open)-1]
			continue
		}
		if str, is := t.(string); is && in.open == '{' && !keyed {
			key, keyed = str, true
			continue
		}
		n := &node{key: key, open: '0'}
		keyed = false
		in.kids = append(in.kids, n)
		switch v := t.(type) {
		case json.Delim:
			if len(open) > mostDeep {
				return nil, false
			}
			n.open = byte(v)
			open = append(open, n)
		case string:
			end := int(d.InputOffset())
			n.open, n.said, n.end = '"', v, end
			n.start = before + strings.IndexByte(payload[before:end], '"')
		case json.Number:
			n.said = v.String()
		}
	}
}

// event adds the string values of one event, each under the name of the text it belongs to.
func (s *stream) event(root *node, at int) {
	kind := ""
	if root.open == '{' {
		kind = root.get("type")
	}
	// The start of a block of the messages format holds the beginning of the text that its deltas go on with.
	block := kind == "content_block_start" || kind == "content_block_delta"
	name := kind
	if block {
		name = "block"
	}
	var walk func(n *node, path string)
	walk = func(n *node, path string) {
		switch n.open {
		case '{':
			for _, i := range indexes {
				if v := n.get(i); v != "" {
					path += "#" + i + "=" + v
				}
			}
			for _, k := range n.kids {
				if k.open == '"' && metadata[k.key] {
					continue
				}
				step := k.key
				switch {
				case block && n == root && (step == "content_block" || step == "delta"):
					step = "piece"
				case block && n.key != "" && (step == "text" || step == "thinking" || step == "partial_json") &&
					(n.key == "content_block" || n.key == "delta"):
					step = "said"
				}
				walk(k, path+"."+step)
			}
		case '[':
			for _, k := range n.kids {
				p := path
				// A choice that does not say which it is counts as the first.
				if n.key == "choices" && k.open == '{' && k.get("index") == "" {
					p += "#index=0"
				}
				walk(k, p)
			}
		case '"':
			s.texts[path] = append(s.texts[path], len(s.pieces))
			s.pieces = append(s.pieces, piece{at + n.start, at + n.end, n.said, n.said})
		}
	}
	walk(root, name)
}

// join runs each mask over one text as a whole and divides the result over its pieces again: a placeholder
// stands in the piece where its find began, and nothing of a find is left in a later one.
func (m Masks) join(pieces []piece, places []int, truncated bool) {
	var b strings.Builder
	for _, i := range places {
		b.WriteString(pieces[i].masks)
	}
	text := b.String()
	safe := len(text)
	if truncated {
		safe = max(0, len(text)-Margin)
	}
	for _, d := range m {
		spans := detect.Find(text, d)
		if len(spans) == 0 {
			continue
		}
		place := "[" + d.Name() + "]"
		var all strings.Builder
		from, next := 0, 0
		for _, i := range places {
			to := from + len(pieces[i].masks)
			var out strings.Builder
			done := from
			for next < len(spans) && spans[next].Start < to {
				f := spans[next]
				if f.Start >= from {
					out.WriteString(text[done:f.Start])
					out.WriteString(place)
				}
				done = f.End
				if f.End > to {
					break
				}
				next++
			}
			if done < to {
				out.WriteString(text[done:to])
			}
			from = to
			pieces[i].masks = out.String()
			all.WriteString(pieces[i].masks)
		}
		text = all.String()
		safe = moved(safe, spans, len(place))
	}
	if safe >= len(text) {
		return
	}
	end, from := endAt(text, safe), 0
	for _, i := range places {
		n := len(pieces[i].masks)
		pieces[i].masks = pieces[i].masks[:min(n, max(0, end-from))]
		from += n
	}
}
