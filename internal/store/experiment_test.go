package store

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// A copy of release 0.6 reads the four fields below. For an experiment that it does not know how to run it must find a
// prompt that is not there, so that it ends the run and makes no call without the system text.
func TestTarget_AnOlderCopyCannotRunASystemText(t *testing.T) {
	type before struct {
		Name     string        `json:"name,omitempty"`
		Model    string        `json:"model,omitempty"`
		Provider string        `json:"provider,omitempty"`
		Prompt   *TargetPrompt `json:"prompt,omitempty"`
	}
	for name, c := range map[string]struct {
		target Target
		older  before
	}{
		"a system text": {Target{Name: "fast", System: "be brief", SystemSHA256: "00", KeepTools: true, AllItems: true}, before{Prompt: &TargetPrompt{}}},
		"what it knows": {Target{Model: "m", Provider: "p", Prompt: &TargetPrompt{"greet", 2}}, before{Model: "m", Provider: "p", Prompt: &TargetPrompt{"greet", 2}}},
	} {
		text := targetToStore(c.target, false)
		var older before
		require.NoError(t, json.Unmarshal([]byte(text), &older), name)
		require.Equal(t, c.older, older, name)
		var now Target
		require.NoError(t, readTarget(text, &now), name)
		require.Equal(t, c.target, now, name)
	}
	var older before
	require.NoError(t, json.Unmarshal([]byte(targetToStore(Target{Name: "fast"}, true)), &older))
	require.Equal(t, before{Prompt: &TargetPrompt{}}, older, "parts are nothing it knows either")
}
