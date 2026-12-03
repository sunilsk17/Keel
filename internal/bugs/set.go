//go:build simbugs

package bugs

// Set enables or disables bug b. It is not safe to call while a simulation
// is running.
func Set(b Bug, enabled bool) { on[b] = enabled }

// Reset disables every bug.
func Reset() { clear(on[:]) }
