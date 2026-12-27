package domain

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLooksLike_EachType(t *testing.T) {
	good := map[string][]string{
		"image/png": {"\x89PNG\r\n\x1a\n"}, "image/jpeg": {"\xff\xd8\xff\xe0"}, "image/gif": {"GIF87a", "GIF89a"},
		"image/webp": {"RIFF\x01\x02\x03\x04WEBPVP8 "}, "audio/wav": {"RIFF\x01\x02\x03\x04WAVEfmt "},
		"audio/mpeg": {"ID3\x04", "\xff\xfb\x90\x00", "\xff\xf3\x40\x00"}, "audio/ogg": {"OggS\x00"},
		"audio/mp4": {"\x00\x00\x00\x20ftypM4A "}, "video/mp4": {"\x00\x00\x00\x20ftypisom"},
		"video/webm": {"\x1a\x45\xdf\xa3"}, "application/pdf": {"%PDF-1.7"},
	}
	require.Len(t, good, len(MediaTypes))
	for typ, heads := range good {
		for _, h := range heads {
			require.True(t, LooksLike(typ, []byte(h)), typ)
		}
		for _, h := range []string{"", "<", "<html><script>", "<?xml version='1.0'?><svg", "\xff\xfe<\x00h\x00", "\xef\xbb\xbf<html>", "RIFF1234"} {
			require.False(t, LooksLike(typ, []byte(h)), "%s %q", typ, h)
		}
	}
	require.False(t, LooksLike("text/html", []byte("<html>")))
}
