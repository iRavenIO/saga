package domain

import (
	"regexp"
	"slices"
	"strings"
)

// MediaTypes are the types of file that are kept.
var MediaTypes = []string{"image/png", "image/jpeg", "image/gif", "image/webp", "audio/mpeg", "audio/wav", "audio/ogg",
	"audio/mp4", "video/mp4", "video/webm", "application/pdf"}

var (
	mediaRef = regexp.MustCompile(`^odin-media://([0-9a-f]{64})/(.+)$`)
	// cutNote is what may stand in the column cut: a side, why its content was not kept, or why a file was not.
	cutNote = regexp.MustCompile(`^(input|output|unreadable:(input|output)|media:[a-z0-9_]{1,32})$`)
)

// Reference reads odin-media://<sha256>/<type>.
func Reference(ref string) (sha, typ string, ok bool) {
	m := mediaRef.FindStringSubmatch(ref)
	if m == nil || !slices.Contains(MediaTypes, m[2]) {
		return "", "", false
	}
	return m[1], m[2], true
}

// CutNotes keeps of a record's cut only what that column is for, so that it cannot carry text past the masks.
func CutNotes(cut []string) Strings {
	out := Strings{}
	for _, c := range cut {
		if cutNote.MatchString(strings.TrimSpace(c)) && c == strings.TrimSpace(c) && !slices.Contains(out, c) {
			out = append(out, c)
		}
	}
	return out
}

// HeadBytes is how much of a file LooksLike needs.
const HeadBytes = 16

// LooksLike says whether a file that begins with head can be of the type: every type that is kept has a
// signature at its start. It does not prove that the file is whole, or that it is nothing else beside.
func LooksLike(typ string, head []byte) bool {
	at := func(i int, s string) bool { return len(head) >= i+len(s) && string(head[i:i+len(s)]) == s }
	switch typ {
	case "image/png":
		return at(0, "\x89PNG\r\n\x1a\n")
	case "image/jpeg":
		return at(0, "\xff\xd8\xff")
	case "image/gif":
		return at(0, "GIF87a") || at(0, "GIF89a")
	case "image/webp":
		return at(0, "RIFF") && at(8, "WEBP")
	case "audio/wav":
		return at(0, "RIFF") && at(8, "WAVE")
	case "audio/mpeg":
		// A tag, or the first frame: eleven bits that are set, then a version and a layer (II or III).
		return at(0, "ID3") || len(head) > 1 && head[0] == 0xff && head[1]&0xe0 == 0xe0 && (head[1]&6 == 2 || head[1]&6 == 4)
	case "audio/ogg":
		return at(0, "OggS")
	case "audio/mp4", "video/mp4":
		return at(4, "ftyp")
	case "video/webm":
		return at(0, "\x1a\x45\xdf\xa3")
	case "application/pdf":
		return at(0, "%PDF-")
	}
	return false
}
