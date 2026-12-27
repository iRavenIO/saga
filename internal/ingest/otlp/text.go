package otlp

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strconv"
)

// mostNested is how deep a field that is skipped may be.
const mostNested = 100

// text reads the JSON form of the protocol: names in lowerCamelCase, ids in hexadecimal digits, enums as numbers, and
// numbers of 64 bits as numbers or as text. A field that is null is not there.
type text struct{ d *json.Decoder }

func newText(r io.Reader) *text {
	d := json.NewDecoder(r)
	d.UseNumber()
	return &text{d}
}

func (t *text) token() (json.Token, error) {
	v, err := t.d.Token()
	if err != nil {
		return nil, ErrForm
	}
	return v, nil
}

// begin is false when null stands in the place of an object or a list.
func (t *text) begin(want json.Delim) (bool, error) {
	v, err := t.token()
	if err != nil || v == nil {
		return false, err
	}
	if v != want {
		return false, ErrForm
	}
	return true, nil
}

func (t *text) message(m message, each func(string) error) error {
	if there, err := t.begin('{'); err != nil || !there {
		return err
	}
	for t.d.More() {
		v, err := t.token()
		if err != nil {
			return err
		}
		name, _ := v.(string)
		known := false
		for _, f := range m {
			known = known || f.name == name
		}
		if known {
			err = each(name)
		} else {
			err = t.skip()
		}
		if err != nil {
			return err
		}
	}
	_, err := t.token()
	return err
}

func (t *text) list(each func() error) error {
	if there, err := t.begin('['); err != nil || !there {
		return err
	}
	for t.d.More() {
		if err := each(); err != nil {
			return err
		}
	}
	_, err := t.token()
	return err
}

func (t *text) text() (string, error) {
	v, err := t.token()
	s, ok := v.(string)
	if err != nil || !ok && v != nil {
		return "", ErrForm
	}
	return s, nil
}

func (t *text) id() ([]byte, error) {
	s, err := t.text()
	if err != nil {
		return nil, err
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return nil, ErrForm
	}
	return b, nil
}

// number is the digits of a number, in quotes or not, and "0" for null.
func (t *text) number() (string, error) {
	v, err := t.token()
	if err != nil {
		return "", err
	}
	switch v := v.(type) {
	case nil:
		return "0", nil
	case json.Number:
		return v.String(), nil
	case string:
		return v, nil
	}
	return "", ErrForm
}

func (t *text) time() (uint64, error) {
	s, err := t.number()
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, ErrForm
	}
	return n, nil
}

func (t *text) signed(bits int) (int64, error) {
	s, err := t.number()
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseInt(s, 10, bits)
	if err != nil {
		return 0, ErrForm
	}
	return n, nil
}

func (t *text) integer() (int64, error) { return t.signed(64) }

func (t *text) enum() (int32, error) {
	n, err := t.signed(32)
	return int32(n), err
}

func (t *text) double() (float64, error) {
	s, err := t.number()
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, ErrForm
	}
	return n, nil
}

func (t *text) boolean() (bool, error) {
	v, err := t.token()
	b, ok := v.(bool)
	if err != nil || !ok && v != nil {
		return false, ErrForm
	}
	return b, nil
}

// skip passes over a value token by token, so that nothing of it is kept.
func (t *text) skip() error {
	for depth := 0; ; {
		v, err := t.token()
		if err != nil {
			return err
		}
		switch v {
		case json.Delim('{'), json.Delim('['):
			if depth++; depth > mostNested {
				return ErrForm
			}
		case json.Delim('}'), json.Delim(']'):
			depth--
		}
		if depth == 0 {
			return nil
		}
	}
}

func (t *text) end() error {
	if _, err := t.d.Token(); !errors.Is(err, io.EOF) {
		return ErrForm
	}
	return nil
}
