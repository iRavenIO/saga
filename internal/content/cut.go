// Package content cuts and masks the text of a call before anything of it is stored.
package content

import (
	"strings"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/detect"
)

// Margin is how much more than the limit the masks see, so that a find that lies over the limit is whole when
// they judge it. Every built-in find is far shorter.
const Margin = 4 << 10

// Masks are the detectors of the enabled masks, in order of position.
type Masks []detect.Detector

var placeholders = []string{detect.Email, detect.Phone, detect.Card, detect.IBAN, detect.IPAddress, detect.Words,
	detect.Regex, detect.MaxChars}

// Apply runs the masks over one side and cuts it at limit bytes. unfinished says that the text was cut before it
// came here, and streamed that it is the answer to a request for a stream. What the masks could not judge,
// because the text ended there, is not returned: of a text that was cut, nothing that stood in its last Margin
// bytes is kept, wherever the masks moved it to.
//
// readable is false, and nothing is returned, when the text is a stream that cannot be read as one: its pieces
// could hold a value that no mask finds.
func (m Masks) Apply(text string, limit int, unfinished, streamed bool) (out string, cut, readable bool) {
	if len(m) == 0 {
		out, cut = m.whole(text, limit, unfinished)
		return out, cut, true
	}
	truncated := unfinished
	if len(text) > limit+Margin {
		text = text[:boundary(text, limit+Margin)]
		truncated = true
	}
	switch {
	case isEventStream(text):
		var ok bool
		if text, ok = m.events(nulledEvents(text), truncated); !ok {
			return "", false, false
		}
	case streamed && !readableAnswer(text, truncated):
		return "", false, false
	default:
		text = m.body(text, truncated)
	}
	out, cut = m.whole(text, limit, truncated)
	return out, cut, true
}

// whole runs the masks over the text as it is written, and cuts it.
func (m Masks) whole(text string, limit int, unfinished bool) (string, bool) {
	truncated := unfinished
	if len(text) > limit+Margin {
		text = text[:boundary(text, limit+Margin)]
		truncated = true
	}
	// safe is the end of what may be kept, as an offset in the text as the masks have changed it so far.
	safe := len(text)
	if truncated {
		safe = max(0, min(limit, len(text)-Margin))
	}
	for _, d := range m {
		spans := detect.Find(text, d)
		if len(spans) == 0 {
			continue
		}
		place := "[" + d.Name() + "]"
		var b strings.Builder
		last := 0
		for _, s := range spans {
			b.WriteString(text[last:s.Start])
			b.WriteString(place)
			last = s.End
		}
		b.WriteString(text[last:])
		text = b.String()
		safe = moved(safe, spans, len(place))
	}
	end := min(safe, limit, len(text))
	if end >= len(text) {
		return text, truncated
	}
	return text[:endAt(text, end)], true
}

// moved is where the end of what may be kept stands after each find was replaced by a placeholder of size bytes.
func moved(safe int, spans []detect.Span, size int) int {
	grown := 0
	for _, s := range spans {
		switch {
		case s.End <= safe:
			grown += size - (s.End - s.Start)
		case s.Start < safe:
			// A find over the edge was seen whole: its placeholder may stay.
			return s.Start + grown + size
		default:
			return safe + grown
		}
	}
	return safe + grown
}

// endAt is the last place at or before end that splits no character and no placeholder.
func endAt(text string, end int) int {
	end = boundary(text, end)
	for _, name := range placeholders {
		p := "[" + name + "]"
		for start := max(0, end-len(p)+1); start < end; start++ {
			if strings.HasPrefix(text[start:], p) {
				return start
			}
		}
	}
	return end
}

// boundary is the last start of a rune at or before i.
func boundary(text string, i int) int {
	for i > 0 && i < len(text) && !utf8.RuneStart(text[i]) {
		i--
	}
	return i
}
