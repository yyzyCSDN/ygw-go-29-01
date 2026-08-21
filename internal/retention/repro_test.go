package retention

import (
	"testing"
	"time"

	"example.com/eventbus/internal/model"
)

// Regression for the production incident: the cleaner must never reclaim the
// active segment (the one a producer is still appending to), even when its
// events are older than the TTL and the size cap has not rolled it. Deleting
// it drops in-flight messages and lets the next append reuse an offset, which
// readers observe as gaps.
func TestCleanerPreservesActiveSegmentBeyondTTL(t *testing.T) {
	policy := Policy{TTL: time.Hour, MaxSegment: 1 << 20} // 1h TTL, 1MiB cap
	cl := NewCleaner(policy)

	partition := &model.Partition{ID: 0, Topic: "orders", State: model.PartitionActive}
	old := time.Date(2026, 8, 21, 0, 0, 0, 0, time.UTC) // 2.5h before now
	for i := int64(0); i < 5; i++ {
		partition.Append(model.Message{
			Key: "k", Value: []byte("v"), Sequence: uint64(i), Timestamp: old.Add(time.Duration(i) * time.Minute),
		})
	}
	// Active segment holds offsets 0..4; events are TTL-expired but the segment
	// is far under the 1MiB cap, so RollIfNeeded leaves it as the append target.
	now := time.Date(2026, 8, 21, 2, 30, 0, 0, time.UTC)
	if rolled := cl.RollIfNeeded(partition, now); rolled {
		t.Fatalf("RollIfNeeded must not roll an under-cap segment")
	}

	// Before the fix, Clean returned 1 here — it reclaimed the live tail.
	if removed := cl.Clean(partition, now); removed != 0 {
		t.Fatalf("Clean must not reclaim the active segment, removed=%d", removed)
	}
	if len(partition.Segments) != 1 {
		t.Fatalf("active segment must survive, segments=%d", len(partition.Segments))
	}

	// Producer keeps appending to the same active segment — offsets continue
	// monotonically, no reuse, no gap for readers.
	off, _ := partition.Append(model.Message{Key: "k", Value: []byte("in-flight"), Timestamp: now})
	if off != 5 {
		t.Fatalf("offset must continue past the live tail (got %d, want 5) — a gap means the active segment was deleted", off)
	}
}

// Closed (rolled) expired segments are still reclaimed — the active-segment
// guard must not over-protect and leak expired data that retention is meant to
// collect.
func TestCleanerReclaimsClosedExpiredSegment(t *testing.T) {
	policy := Policy{TTL: time.Hour, MaxSegment: 1 << 20}
	cl := NewCleaner(policy)

	partition := &model.Partition{ID: 0, Topic: "orders", State: model.PartitionActive}
	old := time.Date(2026, 8, 21, 0, 0, 0, 0, time.UTC)
	now := time.Date(2026, 8, 21, 2, 30, 0, 0, time.UTC)

	// One rolled, expired segment, then a fresh empty active segment after it.
	aged := &model.Segment{BaseOffset: 0, RolledAt: old}
	aged.Messages = append(aged.Messages, model.Message{
		Key: "old", Value: []byte("x"), Offset: 0, Timestamp: old,
	})
	aged.Size = 64
	partition.Segments = append(partition.Segments, aged, &model.Segment{BaseOffset: 1, RolledAt: now})

	removed := cl.Clean(partition, now)
	if removed != 1 {
		t.Fatalf("closed expired segment must be reclaimed, removed=%d", removed)
	}
	if len(partition.Segments) != 1 {
		t.Fatalf("only the closed expired segment should be removed, segments=%d", len(partition.Segments))
	}
	if partition.Segments[0].BaseOffset != 1 {
		t.Fatalf("the active segment must remain, base=%d", partition.Segments[0].BaseOffset)
	}
}
