package domain

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/stretchr/testify/require"
)

func TestShareToken_Is256BitsAndNeverTheSame(t *testing.T) {
	seen := map[string]bool{}
	for range 1000 {
		token, err := NewShareToken()
		require.NoError(t, err)
		raw, err := base64.RawURLEncoding.DecodeString(token)
		require.NoError(t, err)
		require.Len(t, raw, 32)
		require.False(t, seen[token], "a token came twice")
		seen[token] = true
	}
}

func TestShareHash_IsNotTheToken_AndTakesOnlyTheFormOfOne(t *testing.T) {
	token := strings.Repeat("aZ0-_", 8) + "abc"
	require.Len(t, token, 43)
	hash, ok := ShareHash(token)
	require.True(t, ok)
	sum := sha256.Sum256([]byte(token))
	require.Equal(t, hex.EncodeToString(sum[:]), hash)
	for _, wrong := range []string{"", token[1:], token + "a", token[1:] + "=", token[1:] + "/", token[1:] + "\n", strings.Repeat("a", 1<<20)} {
		_, ok := ShareHash(wrong)
		require.False(t, ok, "%.60q", wrong)
	}
}

func TestHideIDs(t *testing.T) {
	user, key, call := ids.New("usr"), ids.New("key"), ids.New("cal")
	for _, p := range []string{"usr", "idn", "idp", "pky", "ses", "grp", "inv", "cli", "key", "sgk", "txn", "tnt"} {
		require.Equal(t, `{"a":"[id]"}`, string(HideIDs([]byte(`{"a":"`+ids.New(p)+`"}`))), p)
	}
	for text, want := range map[string]string{
		"":                      "",
		"_":                     "_",
		"no id":                 "no id",
		user:                    "[id]",
		user + key:              "[id][id]",
		"n" + user:              "n[id]", // as after a line end that JSON writes as \n
		"_" + user:              "_[id]",
		user + "_" + user + ".": "[id]_[id].",
		call:                    call, // the tree of the trace needs the names of its calls
		user[:29]:               user[:29],
		"usr_a":                 "usr_a",
		"xyz" + user[3:]:        "xyz" + user[3:],
	} {
		require.Equal(t, want, string(HideIDs([]byte(text))), text)
	}
}
