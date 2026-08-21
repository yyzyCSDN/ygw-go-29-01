package coordinator

// Epoch is the rebalance generation of one consumer group; every member must
// observe the same epoch before it is allowed to fetch assigned partitions.
type Epoch struct {
	generation int
}

// NewEpoch starts an epoch at the given generation.
func NewEpoch(generation int) *Epoch {
	return &Epoch{generation: generation}
}

// Current returns the epoch generation.
func (e *Epoch) Current() int {
	return e.generation
}

// Advance returns the next generation and records it as current.
func (e *Epoch) Advance() int {
	e.generation++
	return e.generation
}

// Valid reports whether a member's observed generation still matches the
// coordinator, guarding against stale assignments after a rebalance.
func (e *Epoch) Valid(observed int) bool {
	return observed == e.generation
}

// Fence returns a generation that is guaranteed older than the current one,
// used to reject writes from a member that missed a rebalance.
func (e *Epoch) Fence(observed int) bool {
	return observed < e.generation
}
