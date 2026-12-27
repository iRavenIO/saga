package content

import (
	"errors"

	"github.com/iRavenIO/odin/pkg/detect"
)

// Mask is the setting of one mask.
type Mask struct {
	Detector string
	Config   []byte
}

// Compile makes the detectors. The error holds nothing of a config.
func Compile(masks []Mask) (Masks, error) {
	out := make(Masks, 0, len(masks))
	for _, m := range masks {
		d, err := detect.New(m.Detector, m.Config)
		if err != nil {
			return nil, errors.New("content: a mask does not compile")
		}
		out = append(out, d)
	}
	return out, nil
}
