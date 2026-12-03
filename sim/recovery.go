package sim

import "time"

// RecoveryThreshold is the goodput ratio a system must sustain to count as
// recovered.
const RecoveryThreshold = 0.9

// Recovery measures how long after from the system took to recover: the
// end of the last one-second window, starting at or after from, whose
// goodput ratio was below RecoveryThreshold, minus from. It returns zero if
// no window fell below the threshold, and ok=false if the run ended before
// the system had sustained the threshold for at least settle.
func (res *Result) Recovery(from, settle time.Duration) (d time.Duration, ok bool) {
	end := time.Duration(len(res.Buckets)) * res.Width
	lastBad := time.Duration(-1)
	for t := from; t+time.Second <= end; t += res.Width {
		if res.Window(t, t+time.Second).GoodputRatio < RecoveryThreshold {
			lastBad = t + time.Second
		}
	}
	if lastBad < 0 {
		return 0, true
	}
	if end-lastBad < settle {
		return 0, false
	}
	return lastBad - from, true
}
