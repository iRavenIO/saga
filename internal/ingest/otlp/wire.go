package otlp

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"unicode/utf8"
)

// The wire types of protobuf. The others are groups, which proto3 does not have, and numbers that mean nothing.
const (
	wireVarint  = 0
	wireFixed64 = 1
	wireBytes   = 2
	wireFixed32 = 5
)

// wire reads the binary form of protobuf. Every length is held against what is left of the message it stands in, before
// anything of it is read.
type wire struct {
	r *bufio.Reader
	// left is how many bytes the present message still has. That of the request is what the body may have.
	left int64
	// depth is 1 in the request, which has no length of its own, and more in the messages inside.
	depth int
	// kind is the wire type of the present field.
	kind byte
}

func newWire(r io.Reader, most int64) *wire { return &wire{r: bufio.NewReader(r), left: most} }

// beyond is why more bytes than are left cannot be had.
func (w *wire) beyond() error {
	if w.depth == 1 {
		return ErrTooLarge
	}
	return ErrForm
}

// ReadByte lets encoding/binary read a number.
func (w *wire) ReadByte() (byte, error) {
	if w.left < 1 {
		return 0, w.beyond()
	}
	b, err := w.r.ReadByte()
	if err == nil {
		w.left--
	}
	return b, err
}

func (w *wire) varint() (uint64, error) {
	v, err := binary.ReadUvarint(w)
	if errors.Is(err, ErrTooLarge) {
		return 0, err
	}
	if err != nil {
		return 0, ErrForm
	}
	return v, nil
}

func (w *wire) message(m message, each func(string) error) error {
	outer := int64(0)
	if w.depth > 0 {
		n, err := w.length()
		if err != nil {
			return err
		}
		outer, w.left = w.left-n, n
	}
	w.depth++
	for w.left > 0 {
		if w.depth == 1 {
			if _, err := w.r.Peek(1); errors.Is(err, io.EOF) {
				break
			}
		}
		tag, err := w.varint()
		if err != nil {
			return err
		}
		number := tag >> 3
		if number == 0 || number > 1<<29-1 {
			return ErrForm
		}
		w.kind = byte(tag & 7)
		f, known := m[number]
		switch {
		case !known:
			err = w.skip()
		case f.wire != w.kind:
			err = ErrForm
		default:
			err = each(f.name)
		}
		if err != nil {
			return err
		}
	}
	w.depth--
	if w.depth > 0 {
		w.left = outer
	}
	return nil
}

// list reads the one element that stands here: the elements of a repeated field are fields of their own.
func (w *wire) list(each func() error) error { return each() }

// length reads the length of a field. One that is more than what is left cannot be true.
func (w *wire) length() (int64, error) {
	n, err := w.varint()
	if err != nil {
		return 0, err
	}
	if n > uint64(w.left) {
		return 0, w.beyond()
	}
	return int64(n), nil
}

// bytes reads a field with a length. The room for it grows as it comes, whatever length it claims.
func (w *wire) bytes() ([]byte, error) {
	n, err := w.length()
	if err != nil {
		return nil, err
	}
	var b []byte
	if n <= 4096 {
		b = make([]byte, n)
		_, err = io.ReadFull(w.r, b)
	} else {
		b, err = io.ReadAll(io.LimitReader(w.r, n))
	}
	if err != nil || int64(len(b)) != n {
		return nil, ErrForm
	}
	w.left -= n
	return b, nil
}

func (w *wire) text() (string, error) {
	b, err := w.bytes()
	if err == nil && !utf8.Valid(b) {
		err = ErrForm
	}
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func (w *wire) id() ([]byte, error) { return w.bytes() }

func (w *wire) time() (uint64, error) {
	var b [8]byte
	if w.left < 8 {
		return 0, w.beyond()
	}
	if _, err := io.ReadFull(w.r, b[:]); err != nil {
		return 0, ErrForm
	}
	w.left -= 8
	return binary.LittleEndian.Uint64(b[:]), nil
}

func (w *wire) integer() (int64, error) {
	v, err := w.varint()
	return int64(v), err
}

// enum cuts a longer number to its 32 bits, as protobuf has it.
func (w *wire) enum() (int32, error) {
	v, err := w.varint()
	return int32(v), err
}

func (w *wire) double() (float64, error) {
	v, err := w.time()
	return math.Float64frombits(v), err
}

func (w *wire) boolean() (bool, error) {
	v, err := w.varint()
	return v != 0, err
}

// skip passes over the present field and keeps nothing of it.
func (w *wire) skip() error {
	n := int64(0)
	switch w.kind {
	case wireVarint:
		_, err := w.varint()
		return err
	case wireFixed64:
		n = 8
	case wireFixed32:
		n = 4
	case wireBytes:
		var err error
		if n, err = w.length(); err != nil {
			return err
		}
	default:
		return ErrForm
	}
	if n > w.left {
		return w.beyond()
	}
	if _, err := io.CopyN(io.Discard, w.r, n); err != nil {
		return ErrForm
	}
	w.left -= n
	return nil
}

func (w *wire) end() error {
	if _, err := w.r.ReadByte(); !errors.Is(err, io.EOF) {
		return ErrTooLarge
	}
	return nil
}
