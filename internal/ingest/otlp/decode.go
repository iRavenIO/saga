// Package otlp reads the traces of the OpenTelemetry protocol and makes them Saga's own spans. It touches no store and
// no HTTP, and it knows nothing of who sent them.
package otlp

import (
	"errors"
	"io"
)

// The bounds of one request. MostSpans is what the standard library sends in one batch. An attribute, an element of a
// value and an event each count as one of the values, whatever is in them.
const (
	MostSpans  = 512
	mostGroups = 512
	mostValues = 1 << 16
	mostDepth  = 16
)

var (
	// ErrForm says that a body is not a request of the protocol.
	ErrForm = errors.New("otlp: not a request of the protocol")
	// ErrTooLarge says that a body has more bytes than it may, or names a length that is more.
	ErrTooLarge = errors.New("otlp: the body is too large")
)

// Bound says that a request holds more of something than it may.
type Bound struct {
	Field string
	Max   int
}

func (b *Bound) Error() string { return "otlp: too many " + b.Field }

// Span is what Saga reads of a span of the protocol. Its links and its trace state are not kept, so they are skipped.
type Span struct {
	Trace, ID, Parent []byte
	Name              string
	Start, End        uint64
	Failed            bool
	Message           string
	Attributes        []Attribute
	// Events has the attributes of each event.
	Events [][]Attribute
	from   *group
}

// Attribute is a name with a value: nil, a string, a bool, an int64, a float64, a list ([]any) or pairs ([]Attribute).
type Attribute struct {
	Name  string
	Value any
}

// group is what the spans of one resource share.
type group struct {
	attributes []Attribute
	facts      map[string]string
}

// message is the fields of a message that are read. Every other field is skipped, as the protocol asks, so that a newer
// library can send what this version does not know.
type message map[uint64]part

type part struct {
	name string
	wire byte
}

// The numbers and names are those of opentelemetry-proto v1.12.0.
var (
	requestFields  = message{1: {"resourceSpans", wireBytes}}
	groupFields    = message{1: {"resource", wireBytes}, 2: {"scopeSpans", wireBytes}}
	resourceFields = message{1: {"attributes", wireBytes}}
	scopeFields    = message{2: {"spans", wireBytes}}
	spanFields     = message{1: {"traceId", wireBytes}, 2: {"spanId", wireBytes}, 4: {"parentSpanId", wireBytes}, 5: {"name", wireBytes},
		7: {"startTimeUnixNano", wireFixed64}, 8: {"endTimeUnixNano", wireFixed64}, 9: {"attributes", wireBytes},
		11: {"events", wireBytes}, 15: {"status", wireBytes}}
	eventFields  = message{3: {"attributes", wireBytes}}
	statusFields = message{2: {"message", wireBytes}, 3: {"code", wireVarint}}
	pairFields   = message{1: {"key", wireBytes}, 2: {"value", wireBytes}}
	valueFields  = message{1: {"stringValue", wireBytes}, 2: {"boolValue", wireVarint}, 3: {"intValue", wireVarint},
		4: {"doubleValue", wireFixed64}, 5: {"arrayValue", wireBytes}, 6: {"kvlistValue", wireBytes}, 7: {"bytesValue", wireBytes}}
	listFields = message{1: {"values", wireBytes}}
)

// source reads the values of one encoding from a stream, one after another. The errors are those of this package.
type source interface {
	// message calls each for every field of the message that comes next which the message names. each reads the field.
	message(m message, each func(name string) error) error
	// list calls each for every element of a repeated field.
	list(each func() error) error
	text() (string, error)
	id() ([]byte, error)
	time() (uint64, error)
	integer() (int64, error)
	// enum reads the only kind of field that has 32 bits here.
	enum() (int32, error)
	double() (float64, error)
	boolean() (bool, error)
	skip() error
	// end fails when something follows the request.
	end() error
}

// Decode reads a request, element by element, and stops at the first that is one too many. most is how many bytes the
// body may have.
func Decode(r io.Reader, asJSON bool, most int64) ([]*Span, error) {
	d := &decoder{}
	if asJSON {
		d.source = newText(r)
	} else {
		d.source = newWire(r, most)
	}
	err := d.message(requestFields, func(string) error { return d.list(d.group) })
	if err == nil {
		err = d.end()
	}
	if err != nil {
		return nil, err
	}
	return d.spans, nil
}

type decoder struct {
	source
	spans                  []*Span
	groups, scopes, values int
}

// one counts one more of something.
func one(n *int, most int, name string) error {
	if *n++; *n > most {
		return &Bound{name, most}
	}
	return nil
}

func (d *decoder) group() error {
	if err := one(&d.groups, mostGroups, "resourceSpans"); err != nil {
		return err
	}
	// The resource can come after its spans.
	g := &group{}
	return d.message(groupFields, func(name string) error {
		if name == "resource" {
			return d.message(resourceFields, func(string) error { return d.attributes(&g.attributes, 0) })
		}
		return d.list(func() error {
			if err := one(&d.scopes, mostGroups, "scopeSpans"); err != nil {
				return err
			}
			return d.message(scopeFields, func(string) error { return d.list(func() error { return d.span(g) }) })
		})
	})
}

func (d *decoder) span(from *group) error {
	if len(d.spans) == MostSpans {
		return &Bound{"spans", MostSpans}
	}
	s := &Span{from: from}
	d.spans = append(d.spans, s)
	return d.message(spanFields, func(name string) (err error) {
		switch name {
		case "traceId":
			s.Trace, err = d.id()
		case "spanId":
			s.ID, err = d.id()
		case "parentSpanId":
			s.Parent, err = d.id()
		case "name":
			s.Name, err = d.text()
		case "startTimeUnixNano":
			s.Start, err = d.time()
		case "endTimeUnixNano":
			s.End, err = d.time()
		case "attributes":
			err = d.attributes(&s.Attributes, 0)
		case "events":
			err = d.list(func() error {
				if err := one(&d.values, mostValues, "values"); err != nil {
					return err
				}
				var event []Attribute
				err := d.message(eventFields, func(string) error { return d.attributes(&event, 0) })
				s.Events = append(s.Events, event)
				return err
			})
		case "status":
			err = d.message(statusFields, func(name string) error {
				if name == "message" {
					s.Message, err = d.text()
					return err
				}
				code, err := d.enum()
				s.Failed = code == 2
				return err
			})
		}
		return err
	})
}

// attributes adds the pairs of a list to those that are there. depth is how many values they are in.
func (d *decoder) attributes(to *[]Attribute, depth int) error {
	return d.list(func() error {
		if err := one(&d.values, mostValues, "values"); err != nil {
			return err
		}
		var a Attribute
		err := d.message(pairFields, func(name string) (err error) {
			if name == "key" {
				a.Name, err = d.text()
				return err
			}
			return d.value(&a.Value, depth+1)
		})
		*to = append(*to, a)
		return err
	})
}

// value reads a value. Of a value that is given twice the last counts, and two lists are one, as protobuf has it.
func (d *decoder) value(to *any, depth int) error {
	if depth > mostDepth {
		return &Bound{"depth", mostDepth}
	}
	return d.message(valueFields, func(name string) (err error) {
		switch name {
		case "stringValue":
			*to, err = d.text()
		case "boolValue":
			*to, err = d.boolean()
		case "intValue":
			*to, err = d.integer()
		case "doubleValue":
			*to, err = d.double()
		case "bytesValue":
			// No mask can read bytes, so they are not kept.
			*to, err = nil, d.skip()
		case "arrayValue":
			list, _ := (*to).([]any)
			if list == nil {
				list = []any{}
			}
			err = d.message(listFields, func(string) error {
				return d.list(func() error {
					if err := one(&d.values, mostValues, "values"); err != nil {
						return err
					}
					var v any
					err := d.value(&v, depth+1)
					list = append(list, v)
					return err
				})
			})
			*to = list
		case "kvlistValue":
			list, _ := (*to).([]Attribute)
			if list == nil {
				list = []Attribute{}
			}
			err = d.message(listFields, func(string) error { return d.attributes(&list, depth) })
			*to = list
		}
		return err
	})
}
