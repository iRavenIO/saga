package domain

import (
	"bytes"
	"encoding/json"
	"regexp"
	"slices"
	"strconv"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/cache"
)

// The kinds of a prompt.
const (
	PromptText = "text"
	PromptChat = "chat"
)

const (
	// MostPromptBody is the most bytes of the body of a version.
	MostPromptBody     = 256 << 10
	mostPromptMessages = 100
)

var (
	// A name stands in an address and in the header odin-prompt of a call to Huginn, whose form this fits.
	promptName  = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)
	promptLabel = regexp.MustCompile(`^[a-z0-9-]{1,32}$`)
	// A label that reads as a number of a version would have that version's place in the cache.
	numberLabel = regexp.MustCompile(`^v[0-9]+$`)
	variable    = regexp.MustCompile(`\{\{([a-z][a-z0-9_]{0,31})\}\}`)
)

// ValidPromptName tells whether a text can be the name of a prompt, and ValidLabel whether it can be a label.
func ValidPromptName(name string) bool { return promptName.MatchString(name) }

// ValidLabel tells whether a text can be a label of a prompt.
func ValidLabel(label string) bool {
	return promptLabel.MatchString(label) && !numberLabel.MatchString(label)
}

// Message is one message of a chat.
type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// ServedPrompt is a prompt as a program gets it, and as it stands in the cache.
type ServedPrompt struct {
	Name      string          `json:"name"`
	Kind      string          `json:"kind"`
	Version   int64           `json:"version"`
	Label     string          `json:"label"`
	Body      json.RawMessage `json:"body"`
	Variables []string        `json:"variables"`
	Config    json.RawMessage `json:"config"`
}

// PromptKey is where a prompt stands in the cache under a label, and VersionKey where one of its versions does.
func PromptKey(name, label string) string { return cache.Key("saga", "prompt", name, label) }

// VersionKey is where a version of a prompt stands in the cache.
func VersionKey(name string, version int64) string {
	return PromptKey(name, "v"+strconv.FormatInt(version, 10))
}

// strict reads JSON in which every field is known, and nothing follows.
func strict(raw []byte, into any) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	return d.Decode(into) == nil && !d.More()
}

// PromptBody checks the body of a version, and gives it as it is stored, with the variables that stand in it.
func PromptBody(kind string, raw json.RawMessage) (body string, variables []string, ok bool) {
	if len(raw) > MostPromptBody || !utf8.Valid(raw) {
		return "", nil, false
	}
	messages, ok := messagesOf(kind, raw)
	if !ok {
		return "", nil, false
	}
	variables = []string{}
	for _, m := range messages {
		for _, found := range variable.FindAllStringSubmatch(m.Content, -1) {
			if !slices.Contains(variables, found[1]) {
				variables = append(variables, found[1])
			}
		}
	}
	var out []byte
	if kind == PromptText {
		out, _ = json.Marshal(messages[0].Content)
	} else {
		out, _ = json.Marshal(messages)
	}
	return string(out), variables, true
}

// messagesOf reads a body as the messages of a chat. A text is one message of the user.
func messagesOf(kind string, raw []byte) ([]Message, bool) {
	if kind == PromptText {
		var text string
		if json.Unmarshal(raw, &text) != nil || text == "" {
			return nil, false
		}
		return []Message{{Role: "user", Content: text}}, true
	}
	var list []Message
	if !strict(raw, &list) || len(list) == 0 || len(list) > mostPromptMessages {
		return nil, false
	}
	return list, !slices.ContainsFunc(list, func(m Message) bool {
		return m.Role != "system" && m.Role != "user" && m.Role != "assistant" || m.Content == ""
	})
}

// FillPrompt puts values in the places of the variables of a body. ok is false when one has no value. What a value holds
// is never read as a variable itself.
func FillPrompt(kind, body string, values map[string]json.RawMessage) (list []Message, ok bool) {
	list, ok = messagesOf(kind, []byte(body))
	if !ok {
		return nil, false
	}
	for i := range list {
		list[i].Content = variable.ReplaceAllStringFunc(list[i].Content, func(place string) string {
			value, there := values[place[2:len(place)-2]]
			if !there || string(value) == "null" {
				ok = false
				return ""
			}
			var text string
			if json.Unmarshal(value, &text) == nil {
				return text
			}
			return string(value)
		})
	}
	return list, ok
}
