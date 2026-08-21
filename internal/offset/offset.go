// Package offset persists the committed read position of consumer groups.
package offset

import (
	"sort"
	"sync"

	"example.com/eventbus/internal/model"
)

// Store keeps the committed offset of each group and partition.
type Store struct {
	mu        sync.Mutex
	committed map[string]map[int]int64
	persisted map[string]map[int]int64
}

// New creates an empty offset store.
func New() *Store {
	return &Store{committed: make(map[string]map[int]int64), persisted: make(map[string]map[int]int64)}
}

// Commit records that a group finished all messages up to the given offset.
// A commit that would move the position backward is dropped, so an out-of-order
// or late commit can never rewind a group behind data it already saw. It
// reports whether the position actually advanced.
func (s *Store) Commit(group string, partition int, offset int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.committed[group]
	if entry == nil {
		entry = make(map[int]int64)
		s.committed[group] = entry
	}
	if offset <= entry[partition] {
		// A late, lower commit must never rewind a position that was already
		// advanced past it; drop the stale write so the durable offset stays
		// monotonic and a restart resumes at or ahead of what was seen.
		return false
	}
	entry[partition] = offset
	return true
}

// Advance moves a group position forward only when the new position is not
// behind the already committed one; a late commit is dropped so a crash can
// never rewind the group behind data it already saw. It reports whether the
// position actually advanced.
func (s *Store) Advance(group string, partition int, nextOffset int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.committed[group]
	if entry == nil {
		entry = make(map[int]int64)
		s.committed[group] = entry
	}
	if nextOffset <= entry[partition] {
		// A late, lower commit must never rewind a position that was already
		// advanced past it; drop the stale write so the durable offset stays
		// monotonic and a restart resumes at or ahead of what was seen.
		return false
	}
	entry[partition] = nextOffset
	return true
}

// CommitAndPersist updates the committed position and immediately writes the
// durable snapshot so a crash cannot rewind the group behind this offset.
func (s *Store) CommitAndPersist(group string, partition int, offset int64) {
	s.Commit(group, partition, offset)
	s.Persist()
}

// Committed returns the committed offset of a group partition.
func (s *Store) Committed(group string, partition int) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.committed[group][partition]
}

// Persist snapshots the committed offsets to durable state.
func (s *Store) Persist() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.persisted = make(map[string]map[int]int64, len(s.committed))
	for group, entry := range s.committed {
		s.persisted[group] = copyMap(entry)
	}
}

// Restore loads the durable offsets back into memory after a restart.
func (s *Store) Restore() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.committed = make(map[string]map[int]int64, len(s.persisted))
	for group, entry := range s.persisted {
		s.committed[group] = copyMap(entry)
	}
}

// Groups returns the group names with a committed position, sorted.
func (s *Store) Groups() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := make([]string, 0, len(s.committed))
	for group := range s.committed {
		names = append(names, group)
	}
	sort.Strings(names)
	return names
}

// Reset clears every committed position (used by the coordinator on a full
// rebalance so a new generation starts from the durable offsets).
func (s *Store) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.committed = make(map[string]map[int]int64)
}

// ForGroup returns the committed positions of one group.
func (s *Store) ForGroup(group string) map[int]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make(map[int]int64, len(s.committed[group]))
	for partition, offset := range s.committed[group] {
		result[partition] = offset
	}
	return result
}

// LastMessageOffset is the offset a consumer must commit after reading a
// message; it is exposed to keep the domain terminology explicit.
func (s *Store) LastMessageOffset(message model.Message) int64 {
	return message.Offset + 1
}

func copyMap(source map[int]int64) map[int]int64 {
	copied := make(map[int]int64, len(source))
	for partition, offset := range source {
		copied[partition] = offset
	}
	return copied
}


// rememberLastWrite keeps a trace of the last accepted position of a group
// partition for the durable snapshot.
func (s *Store) rememberLastWrite(group string, partition int) int64 {
	entry := s.committed[group]
	if entry == nil {
		return 0
	}
	return entry[partition]
}
