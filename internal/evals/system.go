package evals

import (
	"encoding/json"

	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
)

// toolFields are the parts of a body that offer tools or ask for a form of the answer. A provider refuses some of them
// when they stand there without tools, and an experiment can run no tool.
var toolFields = []string{"tools", "tool_choice", "parallel_tool_calls", "functions", "function_call", "response_format"}

// turn is what is read of a message to know its place in a chat.
type turn struct {
	Role         string          `json:"role"`
	Content      json.RawMessage `json:"content"`
	ToolCalls    json.RawMessage `json:"tool_calls"`
	FunctionCall json.RawMessage `json:"function_call"`
}

// turns gives the messages of a chat without those that carry a system text.
func turns(messages []json.RawMessage) []json.RawMessage {
	out := make([]json.RawMessage, 0, len(messages))
	for _, raw := range messages {
		var m turn
		if json.Unmarshal(raw, &m) == nil && (m.Role == "system" || m.Role == "developer") {
			continue
		}
		out = append(out, raw)
	}
	return out
}

func withSystem(text string, rest []json.RawMessage) []any {
	out := []any{domain.Message{Role: "system", Content: text}}
	for _, m := range rest {
		out = append(out, m)
	}
	return out
}

// skips tells whether an item is left out: with a system text that is tried, each chat that is not one question. A longer
// one holds answers that an earlier text produced, which favours that text.
func (x *running) skips(i chq.Item) bool {
	if x.e.Target.System == "" || x.e.Target.AllItems {
		return false
	}
	_, messages, ok := chatOf(i.Input)
	return ok && !oneQuestion(turns(messages))
}

// oneQuestion tells whether these are one message of a user that holds no call of a tool and no result of one.
func oneQuestion(rest []json.RawMessage) bool {
	if len(rest) != 1 {
		return false
	}
	var m turn
	if json.Unmarshal(rest[0], &m) != nil || m.Role != "user" || there(m.ToolCalls) || there(m.FunctionCall) {
		return false
	}
	// The result of a tool is a block of a user's message at one of the chat doors.
	var blocks []struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(m.Content, &blocks) == nil {
		for _, b := range blocks {
			if b.Type == "tool_result" || b.Type == "tool_use" {
				return false
			}
		}
	}
	return true
}

// there tells whether a field has something in it.
func there(raw json.RawMessage) bool {
	switch string(raw) {
	case "", "null", "[]", "{}":
		return false
	}
	return true
}

// callsTool tells whether the answer of a chat calls a tool, with or without a text beside it.
func callsTool(body []byte) bool {
	var c struct {
		Choices []struct {
			Message turn `json:"message"`
		} `json:"choices"`
	}
	return json.Unmarshal(body, &c) == nil && len(c.Choices) > 0 && (there(c.Choices[0].Message.ToolCalls) || there(c.Choices[0].Message.FunctionCall))
}
