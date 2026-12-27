package domain

import (
	"slices"
	"strings"
)

// The three levels of what is kept of a call, the least first.
const (
	LevelOff     = "off"
	LevelFacts   = "facts"
	LevelContent = "content"
)

var levels = []string{LevelOff, LevelFacts, LevelContent}

// Level says what may be kept of a span: "content", "facts" or "off". When in doubt there is no content: an
// empty or unknown value never gives more than facts. A header only lowers.
func Level(base string, perName map[string]string, name string, header string) string {
	known := slices.Contains(levels, base)
	level := LevelFacts
	if known {
		level = base
	}
	if v, ok := perName[name]; ok {
		if !slices.Contains(levels, v) {
			v = LevelFacts
		}
		// Without a base level that can be read, a name may lower but not raise.
		if !known {
			v = lower(v, level)
		}
		level = v
	}
	if header != "" {
		if !slices.Contains(levels, header) {
			header = LevelFacts
		}
		level = lower(level, header)
	}
	return level
}

func lower(a, b string) string { return levels[min(slices.Index(levels, a), slices.Index(levels, b))] }

// LevelNames reads the setting saga.capture.names, a list of "<name>=<level>". ok is false when an entry
// cannot be read; then nothing of the list can be trusted.
func LevelNames(list []string) (perName map[string]string, ok bool) {
	perName = map[string]string{}
	for _, entry := range list {
		i := strings.LastIndexByte(entry, '=')
		if i < 1 {
			return nil, false
		}
		name, level := entry[:i], entry[i+1:]
		if old, twice := perName[name]; twice && old != level {
			return nil, false
		}
		perName[name] = level
	}
	return perName, true
}
