package offset

// PositionSnapshot is an immutable durable view of every committed position.
type PositionSnapshot struct {
	Positions map[string]map[int]int64
}

// Snapshot returns a defensive copy of the current committed positions, which
// the durable journal writes before a consumer batch is acknowledged.
func (s *Store) Snapshot() PositionSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	positions := make(map[string]map[int]int64, len(s.committed))
	for group, entry := range s.committed {
		positions[group] = copyMap(entry)
	}
	return PositionSnapshot{Positions: positions}
}

// Apply restores committed positions from a durable snapshot.
func (s *Store) Apply(snapshot PositionSnapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.committed = make(map[string]map[int]int64, len(snapshot.Positions))
	for group, entry := range snapshot.Positions {
		s.committed[group] = copyMap(entry)
	}
	s.persisted = make(map[string]map[int]int64, len(snapshot.Positions))
	for group, entry := range snapshot.Positions {
		s.persisted[group] = copyMap(entry)
	}
}

// DurableFor returns the persisted position of one group partition, which is
// what a restarted consumer is allowed to resume from.
func (s *Store) DurableFor(group string, partition int) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.persisted[group][partition]
}

// LagBetween reports how far the in-memory committed position is ahead of the
// durable one for one partition; a positive value signals a rewind risk.
func (s *Store) LagBetween(group string, partition int) int64 {
	return s.Committed(group, partition) - s.DurableFor(group, partition)
}
