package jobs

import "github.com/epistemer/i18n"

// Phase is where a job is. Queued and Running are live; Done, Failed,
// Cancelled and Expired are finished.
type Phase int

// The phases.
const (
	Queued Phase = iota + 1
	Running
	Done      // every task of the run returned nil (an Every job is Queued again)
	Failed    // attempts exhausted, or Permanent
	Cancelled // withdrawn while queued, or cancelled while running
	Expired   // Job.NotAfter passed before the run started
)

var phaseNames = [...]string{"", "queued", "running", "done", "failed", "cancelled", "expired"}

// The phase labels (interface §9): i18n keys jobs.phase.<name>.
var phaseLabels = [...]i18n.TKer{
	nil,
	i18n.Key("jobs.phase.queued", "Queued"),
	i18n.Key("jobs.phase.running", "Running"),
	i18n.Key("jobs.phase.done", "Done"),
	i18n.Key("jobs.phase.failed", "Failed"),
	i18n.Key("jobs.phase.cancelled", "Cancelled"),
	i18n.Key("jobs.phase.expired", "Expired"),
}

// Finished reports whether p is Done, Failed, Cancelled or Expired.
func (p Phase) Finished() bool { return p >= Done && p <= Expired }

// String returns the phase's name: "queued", "running", "done", "failed",
// "cancelled" or "expired"; "" for an unknown phase.
func (p Phase) String() string {
	if p < Queued || p > Expired {
		return ""
	}
	return phaseNames[p]
}

// ParsePhase returns the phase named s, as String writes it (amendment A2).
func ParsePhase(s string) (Phase, bool) {
	for p := Queued; p <= Expired; p++ {
		if phaseNames[p] == s {
			return p, true
		}
	}
	return 0, false
}

// PhaseLabel returns the phase's label for people, key jobs.phase.<name>.
// An unknown phase is an empty static text.
func PhaseLabel(p Phase) i18n.Ter {
	if p < Queued || p > Expired {
		return i18n.Static("")
	}
	return phaseLabels[p]
}
