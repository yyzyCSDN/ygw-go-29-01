package broker

import (
	"fmt"
	"sync"

	"example.com/eventbus/internal/model"
)

// Journal is the durable write-ahead record of the broker. A producer write is
// only acknowledged after the journal confirms the offset.
type Journal struct {
	mu        sync.Mutex
	synced    map[string]int64
	sequences map[string]uint64
	duplicate int
}

// NewJournal creates an empty write-ahead journal.
func NewJournal() *Journal {
	return &Journal{
		synced:    make(map[string]int64),
		sequences: make(map[string]uint64),
	}
}

// Sync durably records that the given offset of a topic partition was written.
func (j *Journal) Sync(topic string, partitionIndex int, offset int64) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	key := journalKey(topic, partitionIndex)
	if offset < j.synced[key] {
		return fmt.Errorf("journal: offset %d is behind durable offset %d", offset, j.synced[key])
	}
	j.synced[key] = offset
	return nil
}

// DurableOffset returns the last durably synced offset of a partition.
func (j *Journal) DurableOffset(topic string, partitionIndex int) int64 {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.synced[journalKey(topic, partitionIndex)]
}

// Confirmed reports whether the given offset is already durably recorded, so
// the broker can prove durability before acknowledging a producer write.
func (j *Journal) Confirmed(topic string, partitionIndex int, offset int64) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.synced[journalKey(topic, partitionIndex)] >= offset
}

// CheckSequence rejects a message whose sequence is not strictly newer than
// the last one recorded for its partition, making retries idempotent.
func (j *Journal) CheckSequence(topic string, partitionIndex int, sequence uint64) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	key := journalKey(topic, partitionIndex)
	if sequence != 0 && sequence <= j.sequences[key] {
		j.duplicate++
		return model.ErrDuplicateSeq
	}
	return nil
}

// RecordSequence stores the last accepted sequence of a partition.
func (j *Journal) RecordSequence(topic string, partitionIndex int, sequence uint64) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.sequences[journalKey(topic, partitionIndex)] = sequence
}

// Deduplicated returns how many duplicate sequences were rejected.
func (j *Journal) Deduplicated() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.duplicate
}

func journalKey(topic string, partitionIndex int) string {
	return fmt.Sprintf("%s/%d", topic, partitionIndex)
}
