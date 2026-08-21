package dlx

import "errors"

var errRetryMisrouted = errors.New("dlx: retry message landed in the wrong topic or partition")

// Policy decides how many times a message may be retried before it is
// dead-lettered.
type Policy struct {
	MaxRetry int
}

// DefaultPolicy allows two retries before the message goes to the dead
// letter topic.
func DefaultPolicy() Policy {
	return Policy{MaxRetry: 2}
}

// Exhausted reports whether the retry budget of a key is spent.
func (p Policy) Exhausted(attempts int) bool {
	return attempts > p.MaxRetry
}

// Budget returns the configured retry budget.
func (p Policy) Budget() int {
	return p.MaxRetry
}

// Outcome classifies a retry attempt: "retry" while the budget is open and
// "dead" once it is exhausted.
func (p Policy) Outcome(attempts int) string {
	if p.Exhausted(attempts) {
		return "dead"
	}
	return "retry"
}

// RetryTarget keeps the retry inside the original topic so consumers see the
// failed message again as part of the normal flow.
func (p Policy) RetryTarget(baseTopic string, attempts int) string {
	return baseTopic
}
