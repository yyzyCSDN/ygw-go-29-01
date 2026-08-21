// Package broker stores messages in append-only partition segments and serves
// reads and acknowledgements to producers and consumers.
package broker

import (
	"errors"
	"sort"
	"time"

	"example.com/eventbus/internal/model"
	"example.com/eventbus/internal/retention"
	"example.com/eventbus/internal/routing"
)

// DurableLog is the write-ahead boundary the broker confirms before it
// acknowledges a producer write.
type DurableLog interface {
	Sync(topic string, partition int, offset int64) error
	DurableOffset(topic string, partition int) int64
	Confirmed(topic string, partition int, offset int64) bool
	CheckSequence(topic string, partition int, sequence uint64) error
	RecordSequence(topic string, partition int, sequence uint64)
	Deduplicated() int
}

var errNotDurable = errors.New("broker: write was not confirmed durable")

// Broker owns the topic storage and the write path.
type Broker struct {
	router  *routing.Router
	journal DurableLog
	cleaner *retention.Cleaner
	now     func() time.Time
	acked   int
	durable int
}

// New creates a broker over a router.
func New(router *routing.Router, journal DurableLog, cleaner *retention.Cleaner, now func() time.Time) *Broker {
	if now == nil {
		now = time.Now
	}
	if journal == nil {
		journal = NewJournal()
	}
	if cleaner == nil {
		cleaner = retention.NewCleaner(retention.DefaultPolicy())
	}
	return &Broker{router: router, journal: journal, cleaner: cleaner, now: now}
}

// Append writes one message to the partition selected for its key and returns
// its offset.
func (b *Broker) Append(topic, key string, value []byte, sequence uint64) (int, int64, error) {
	partitionIndex, err := b.router.Select(key, topic)
	if err != nil {
		return -1, -1, err
	}
	return b.appendTo(topic, partitionIndex, key, value, sequence)
}

// AppendChecked appends one message after verifying its sequence is strictly
// newer than the last one accepted for the partition, which makes producer
// retries idempotent at the broker boundary too.
func (b *Broker) AppendChecked(topic, key string, value []byte, sequence uint64) (int, int64, error) {
	partitionIndex, err := b.router.Select(key, topic)
	if err != nil {
		return -1, -1, err
	}
	if err := b.journal.CheckSequence(topic, partitionIndex, sequence); err != nil {
		return -1, -1, err
	}
	partitionIndex, offset, err := b.appendTo(topic, partitionIndex, key, value, sequence)
	if err != nil {
		return -1, -1, err
	}
	b.journal.RecordSequence(topic, partitionIndex, sequence)
	return partitionIndex, offset, nil
}

// Route returns the partition selected for a key without appending anything.
func (b *Broker) Route(topic, key string) (int, error) {
	return b.router.Select(key, topic)
}

// CheckSequence delegates the idempotency check of one partition to the
// durable journal so the producer can validate a whole batch up front.
func (b *Broker) CheckSequence(topic string, partitionIndex int, sequence uint64) error {
	return b.journal.CheckSequence(topic, partitionIndex, sequence)
}

// RecordSequence stores the last accepted sequence of a partition.
func (b *Broker) RecordSequence(topic string, partitionIndex int, sequence uint64) {
	b.journal.RecordSequence(topic, partitionIndex, sequence)
}

// AppendToPartition writes one message to an explicit partition of a topic.
// It is used by the dead-letter queue when re-publishing a failed message.
func (b *Broker) AppendToPartition(topic string, partitionIndex int, key string, value []byte, sequence uint64) (int, int64, error) {
	partition, err := b.router.Partition(topic, partitionIndex)
	if err != nil {
		return -1, -1, err
	}
	if partition.State != model.PartitionActive {
		return -1, -1, model.ErrClosedPartition
	}
	return b.appendTo(topic, partitionIndex, key, value, sequence)
}

func (b *Broker) appendTo(topic string, partitionIndex int, key string, value []byte, sequence uint64) (int, int64, error) {
	partition, err := b.router.Partition(topic, partitionIndex)
	if err != nil {
		return -1, -1, err
	}
	offset, err := partition.Append(model.Message{
		Key: key, Value: value, Sequence: sequence, Timestamp: b.now(),
	})
	if err != nil {
		return -1, -1, err
	}
	if err := b.durableAck(topic, partitionIndex, offset); err != nil {
		return -1, -1, err
	}
	return partitionIndex, offset, nil
}

// durableAck confirms the write-ahead journal before acknowledging the write,
// so a producer success can never be returned for a message that is not yet
// durably recorded.
func (b *Broker) durableAck(topic string, partitionIndex int, offset int64) error {
	if err := b.journal.Sync(topic, partitionIndex, offset); err != nil {
		return err
	}
	if !b.journal.Confirmed(topic, partitionIndex, offset) {
		return errNotDurable
	}
	b.acked++
	b.durable++
	return nil
}

// Read returns messages of a partition from an offset onward.
func (b *Broker) Read(topic string, partitionIndex int, from int64, limit int) ([]model.Message, error) {
	partition, err := b.router.Partition(topic, partitionIndex)
	if err != nil {
		return nil, err
	}
	return partition.Read(from, limit)
}

// ReadRange returns every message of a partition, used by the report package
// and the demo entrypoint for end-to-end verification.
func (b *Broker) ReadRange(topic string, partitionIndex int) ([]model.Message, error) {
	partition, err := b.router.Partition(topic, partitionIndex)
	if err != nil {
		return nil, err
	}
	return partition.Read(0, 0)
}

// Clean applies the retention policy to one partition: it rolls the active
// segment first, then lets the cleaner reclaim only closed segments.
func (b *Broker) Clean(topic string, partitionIndex int, now time.Time) (int, error) {
	partition, err := b.router.Partition(topic, partitionIndex)
	if err != nil {
		return 0, err
	}
	removed := b.cleanSegments(partition, now)
	if !partition.HasMessages() {
		partition.Segments = nil
	}
	return removed, nil
}

// cleanSegments rolls the active segment before asking the cleaner to
// reclaim, so a segment that just crossed the size cap is never treated as
// eligible for deletion while still receiving appends.
func (b *Broker) cleanSegments(partition *model.Partition, now time.Time) int {
	b.cleaner.RollIfNeeded(partition, now)
	return b.cleaner.Clean(partition, now)
}

// RollIfNeeded asks the retention policy whether the active segment crossed
// the size cap and rolls it when needed.
func (b *Broker) RollIfNeeded(topic string, partitionIndex int, now time.Time) (bool, error) {
	partition, err := b.router.Partition(topic, partitionIndex)
	if err != nil {
		return false, err
	}
	return b.cleaner.RollIfNeeded(partition, now), nil
}

// Partitions returns the writable partition ids of a topic through the route
// table, which is the same view the coordinator consumes.
func (b *Broker) Partitions(topic string) ([]int, error) {
	ids, err := b.router.WritablePartitions(topic)
	if err != nil {
		return nil, err
	}
	sort.Ints(ids)
	return ids, nil
}

// Acknowledge records that a producer write was accepted.
func (b *Broker) Acknowledge() {
	b.acked++
}

// Acked returns the total number of acknowledged writes.
func (b *Broker) Acked() int {
	return b.acked
}

// Durable returns how many writes were confirmed after the journal sync.
func (b *Broker) Durable() int {
	return b.durable
}

// DurableOffset reports the highest synced offset of a topic partition.
func (b *Broker) DurableOffset(topic string, partitionIndex int) int64 {
	return b.journal.DurableOffset(topic, partitionIndex)
}

// Deduplicated reports the count of duplicate writes rejected so far.
func (b *Broker) Deduplicated() int {
	return b.journal.Deduplicated()
}
