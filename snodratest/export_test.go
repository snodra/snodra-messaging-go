package snodratest

// SetMaxDeadlinesPerStep lowers the fixture's per-step deadline cap for a test; restore puts the
// default back.
func SetMaxDeadlinesPerStep(n int) (restore func()) {
	before := maxDeadlinesPerStep
	maxDeadlinesPerStep = n
	return func() { maxDeadlinesPerStep = before }
}
