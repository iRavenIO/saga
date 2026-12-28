package evals

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
)

// groupPage is how many items get their group in one go.
const groupPage = 500

// groupOf is the group of an item that somebody sent: the one they gave, or that of its first question.
func groupOf(dataset string, given *string, input string) string {
	if given != nil {
		return domain.Group(dataset, domain.GroupGiven, "", *given)
	}
	return domain.Group(dataset, domain.GroupText, "", domain.Fold(firstQuestion(input)))
}

// firstQuestion is the first text of a user in an input that is the body of a chat, and any other input whole.
func firstQuestion(input string) string {
	_, messages, _ := chatOf(input)
	for _, raw := range messages {
		var m turn
		if json.Unmarshal(raw, &m) != nil || m.Role != "user" {
			continue
		}
		var text string
		if json.Unmarshal(m.Content, &text) == nil && text != "" {
			return text
		}
		var blocks []struct {
			Text string `json:"text"`
		}
		var out strings.Builder
		if json.Unmarshal(m.Content, &blocks) == nil {
			for _, b := range blocks {
				out.WriteString(b.Text)
			}
		}
		if out.Len() > 0 {
			return out.String()
		}
		return string(m.Content)
	}
	return input
}

// FillGroups gives a group to each item that has none: those from before the groups, and those that an older copy wrote
// beside this one. It ends when there is none left.
func (h *Handlers) FillGroups(ctx context.Context) error {
	spans, err := h.Write(ctx)
	if err != nil {
		return err
	}
	for dataset, item := "", ""; ; {
		list, err := h.Traces.WithoutGroup(ctx, dataset, item, groupPage)
		if err != nil || len(list) == 0 {
			return err
		}
		var traces []string
		for _, v := range list {
			if v.Trace != "" {
				traces = append(traces, v.Trace)
			}
		}
		who := map[string]chq.Who{}
		if len(traces) > 0 {
			if who, err = h.Traces.WhoOf(ctx, traces); err != nil {
				return err
			}
		}
		done := make([]chq.Grouped, len(list))
		for i, v := range list {
			done[i] = chq.Grouped{Dataset: v.Dataset, Item: v.Item}
			switch w := who[v.Trace]; {
			case v.Trace == "":
				done[i].Group = groupOf(v.Dataset, nil, v.Input)
			case w.Session != "":
				done[i].Group = domain.Group(v.Dataset, domain.GroupSession, w.User, w.Session)
			default:
				done[i].Group = domain.Group(v.Dataset, domain.GroupTrace, w.User, v.Trace)
			}
		}
		if err := spans.SetGroups(ctx, h.Tenant, done); err != nil {
			return err
		}
		last := list[len(list)-1]
		dataset, item = last.Dataset, last.Item
	}
}
