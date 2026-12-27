package query

import (
	"math"
	"net/http"
	"strconv"
	"strings"
)

// oneRange reads the header Range for a file of size bytes. partial says that a part is to be sent, from first
// on, length bytes; unmet that no part of the file answers the range (416). With neither, the whole file is
// sent: that is what a header that cannot be read gets, and one that names several ranges, so that no answer is
// ever made of several parts.
func oneRange(h http.Header, size int64) (first, length int64, partial, unmet bool) {
	// The answers carry no validator, so a condition on one never holds.
	values := h.Values("Range")
	if len(values) != 1 || h.Get("If-Range") != "" {
		return 0, 0, false, false
	}
	unit, spec, ok := strings.Cut(values[0], "=")
	if !ok || !strings.EqualFold(strings.TrimSpace(unit), "bytes") {
		return 0, 0, false, false
	}
	from, to, ok := strings.Cut(strings.TrimSpace(spec), "-")
	if !ok {
		return 0, 0, false, false
	}
	a, aok := position(from)
	b, bok := position(to)
	switch {
	case from == "" && bok: // the last b bytes
		if b == 0 || size == 0 {
			return 0, 0, false, true
		}
		b = min(b, size)
		return size - b, b, true, false
	case aok && to == "":
		b = math.MaxInt64
	case !aok || !bok || b < a:
		return 0, 0, false, false
	}
	if a >= size {
		return 0, 0, false, true
	}
	return a, min(b, size-1) - a + 1, true, false
}

// position reads a number of digits only. One too large to hold is past the end of any file.
func position(s string) (int64, bool) {
	if s == "" || strings.Trim(s, "0123456789") != "" {
		return 0, false
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return math.MaxInt64, true
	}
	return n, true
}
