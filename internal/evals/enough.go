package evals

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
)

// enoughFile is made by tools/enough.
//
//go:embed enough.json
var enoughFile []byte

type enoughRow struct {
	Cases    int64   `json:"cases"`
	Tries    int     `json:"tries"`
	From7To9 float64 `json:"from_7_to_9"`
	From6To8 float64 `json:"from_6_to_8"`
}

var enough = func() (rows []enoughRow) {
	if err := json.Unmarshal(enoughFile, &rows); err != nil {
		panic(err) // the file is part of the program
	}
	return rows
}()

// shows says how often a comparison on a part ends as better when the second version is much better.
type shows struct {
	// Rows are the rows of the table for the largest number of cases that the part has, for one try and for two.
	Rows      []enoughRow `json:"rows"`
	Sentences []string    `json:"sentences"`
}

func showsWith(groups int64) shows {
	out := shows{Rows: []enoughRow{}, Sentences: []string{}}
	for _, row := range enough {
		if row.Cases <= groups {
			if len(out.Rows) > 0 && out.Rows[0].Cases < row.Cases {
				out.Rows = out.Rows[:0]
			}
			out.Rows = append(out.Rows, row)
		}
	}
	if len(out.Rows) == 0 {
		out.Sentences = append(out.Sentences, "A comparison needs at least 6 cases that differ. This part cannot show any improvement.")
		return out
	}
	for _, row := range out.Rows {
		with := fmt.Sprintf("With %d cases", row.Cases)
		if row.Cases < groups {
			with = fmt.Sprintf("With %d cases, the next smaller number that was worked out for these %d", row.Cases, groups)
		}
		tries := "one try a case"
		if row.Tries > 1 {
			tries = fmt.Sprintf("%d tries a case", row.Tries)
		}
		out.Sentences = append(out.Sentences, fmt.Sprintf("%s, and %s, even a large improvement (from 7 to 9 good answers in 10) is shown %s.", with, tries, often(row.From7To9)))
	}
	return out
}

func often(share float64) string {
	switch {
	case share < 0.005:
		return "almost never"
	case share < 0.3:
		return fmt.Sprintf("about 1 time in %d", int(math.Round(1/share)))
	case share >= 0.95:
		return "nearly always"
	}
	return fmt.Sprintf("about %d times in 10", int(math.Round(10*share)))
}
