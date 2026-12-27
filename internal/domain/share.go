package domain

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"regexp"
	"slices"

	"github.com/iRavenIO/odin/pkg/ids"
)

// MostShareHours is the longest that a link to a trace works, whatever the setting says.
const MostShareHours = 168

// tokenBytes is the size of the secret of a link: 256 bits.
const tokenBytes = 32

var tokenForm = regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`)

// NewShareToken makes the secret of a link.
func NewShareToken() (string, error) {
	random := make([]byte, tokenBytes)
	if _, err := rand.Read(random); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(random), nil
}

// ShareHash is under what a token is kept. ok is false for a text that no token can be.
func ShareHash(token string) (hash string, ok bool) {
	if !tokenForm.MatchString(token) {
		return "", false
	}
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:]), true
}

// hidden are the prefixes of the ids that no link shows: those of Heimdall and the tenant's.
// The ids of calls stay, since the tree of a trace is made of them.
var hidden = []string{"usr", "idn", "idp", "pky", "ses", "grp", "inv", "cli", "key", "sgk", "txn", "tnt"}

// HideIDs puts [id] in the place of each id of a person, a group, a key, a client, a session or the installation,
// wherever it stands in a text. It takes JSON too, since no character of an id is ever escaped there.
func HideIDs(text []byte) []byte {
	const prefix, after = 3, 26 // on both sides of the underscore
	out := make([]byte, 0, len(text))
	from := 0
	for at := 0; ; {
		next := bytes.IndexByte(text[at:], '_')
		if next < 0 {
			return append(out, text[from:]...)
		}
		at += next
		begin, end := at-prefix, at+1+after
		at++
		if begin < from || end > len(text) {
			continue
		}
		if id := string(text[begin:end]); slices.Contains(hidden, id[:prefix]) && ids.Valid(id, id[:prefix]) {
			out = append(append(out, text[from:begin]...), "[id]"...)
			from, at = end, end
		}
	}
}
