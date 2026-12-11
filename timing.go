package jobs

import "fmt"

// Timing says when an Every job's next run is due.
type Timing int

// The timings.
const (
	Anchored    Timing = iota + 1 // first + k·d, the first multiple after the run; no catch-up (default)
	AfterStart                    // d after this run started
	AfterFinish                   // d after this run finished
)

var timingNames = [...]string{"", "anchored", "after_start", "after_finish"}

// String returns "anchored", "after_start" or "after_finish"; "" for zero.
func (t Timing) String() string {
	if t < Anchored || t > AfterFinish {
		return ""
	}
	return timingNames[t]
}

// MarshalText writes the timing's name, for cfgx.
func (t Timing) MarshalText() ([]byte, error) {
	if t < Anchored || t > AfterFinish {
		return nil, fmt.Errorf("jobs: invalid timing %d", int(t))
	}
	return []byte(timingNames[t]), nil
}

// UnmarshalText reads a timing's name.
func (t *Timing) UnmarshalText(b []byte) error {
	for v := Anchored; v <= AfterFinish; v++ {
		if timingNames[v] == string(b) {
			*t = v
			return nil
		}
	}
	return fmt.Errorf("jobs: unknown timing %q (want anchored, after_start or after_finish)", b)
}

func (t Timing) valid() bool { return t >= Anchored && t <= AfterFinish }
