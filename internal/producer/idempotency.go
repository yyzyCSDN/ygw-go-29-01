package producer

// Tracker keeps the per-partition sequence ledger of one producer session.
// It is the state that makes a retried batch idempotent.
type Tracker struct {
	sequences map[int]uint64
}

// NewTracker starts an empty sequence ledger.
func NewTracker() *Tracker {
	return &Tracker{sequences: make(map[int]uint64)}
}

// Next returns the next sequence for a partition.
func (t *Tracker) Next(partition int) uint64 {
	return t.sequences[partition] + 1
}

// Accept records a sequence as accepted for a partition.
func (t *Tracker) Accept(partition int, sequence uint64) {
	if sequence > t.sequences[partition] {
		t.sequences[partition] = sequence
	}
}

// Rejected reports whether a sequence is not newer than the accepted one.
func (t *Tracker) Rejected(partition int, sequence uint64) bool {
	return sequence != 0 && sequence <= t.sequences[partition]
}

// Last returns the last accepted sequence of a partition.
func (t *Tracker) Last(partition int) uint64 {
	return t.sequences[partition]
}

// Snapshot returns a defensive copy of the ledger.
func (t *Tracker) Snapshot() map[int]uint64 {
	result := make(map[int]uint64, len(t.sequences))
	for partition, sequence := range t.sequences {
		result[partition] = sequence
	}
	return result
}
