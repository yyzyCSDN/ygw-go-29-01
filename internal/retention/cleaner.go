package retention

import (
	"sort"
	"time"

	"example.com/eventbus/internal/model"
)

// Cleaner applies a retention policy to partitions without ever reclaiming
// the segment that is still receiving appends.
type Cleaner struct {
	policy Policy
}

// NewCleaner creates a cleaner for one policy.
func NewCleaner(policy Policy) *Cleaner {
	return &Cleaner{policy: policy}
}

// Clean removes expired segments from a partition and returns the count
// removed. The active segment — the one still receiving appends — is always
// preserved, even when its events are older than the TTL: reclaiming it would
// delete in-flight messages and let the next append reuse an offset, which
// readers observe as gaps. Closure of the active segment is the caller's job
// (see RollIfNeeded / broker.RollSegment); cleaning never relies on it.
func (cl *Cleaner) Clean(partition *model.Partition, now time.Time) int {
	removed := 0
	active := (*model.Segment)(nil)
	if len(partition.Segments) > 0 {
		active = partition.Segments[len(partition.Segments)-1]
	}
	kept := partition.Segments[:0]
	for _, segment := range partition.Segments {
		if segment != active && cl.isReclaimable(segment, now) {
			removed++
			continue
		}
		kept = append(kept, segment)
	}
	partition.Segments = kept
	return removed
}

// RollIfNeeded closes the active segment when it crossed the size cap.
func (cl *Cleaner) RollIfNeeded(partition *model.Partition, now time.Time) bool {
	return cl.policy.RollIfNeeded(partition, now)
}

// Candidates returns the ids of the segments the policy would reclaim right
// now, excluding the active segment, used by reports and diagnostics.
func (cl *Cleaner) Candidates(partition *model.Partition, now time.Time) []int {
	if len(partition.Segments) == 0 {
		return nil
	}
	active := partition.Segments[len(partition.Segments)-1]
	ids := make([]int, 0)
	for index, segment := range partition.Segments {
		if segment != active && cl.policy.Eligible(segment, now) {
			ids = append(ids, index)
		}
	}
	return ids
}

// Policy exposes the policy under management.
func (cl *Cleaner) Policy() Policy {
	return cl.policy
}

// CleanTopics applies the cleaner to every writable partition of a topic and
// returns the total number of reclaimed segments.
func (cl *Cleaner) CleanTopics(topic *model.Topic, now time.Time) int {
	total := 0
	for _, partition := range topic.Partitions {
		if partition.State != model.PartitionActive {
			continue
		}
		cl.RollIfNeeded(partition, now)
		total += cl.Clean(partition, now)
	}
	return total
}

// SegmentCounts renders per-partition segment counts, used by the report
// package to show the effect of retention.
func (cl *Cleaner) SegmentCounts(topic *model.Topic) map[int]int {
	counts := make(map[int]int, len(topic.Partitions))
	for _, partition := range topic.Partitions {
		counts[partition.ID] = len(partition.Segments)
	}
	return counts
}

// SortSegments orders the segments of a partition by base offset.
func SortSegments(partition *model.Partition) {
	sort.Slice(partition.Segments, func(i, j int) bool {
		return partition.Segments[i].BaseOffset < partition.Segments[j].BaseOffset
	})
}


// isReclaimable reports whether a closed segment is expired and may be
// reclaimed. The active segment is filtered out by the caller (Clean,
// Candidates) before this is consulted, so it never has to defend the append
// target itself; it only answers the policy question for already-rolled
// segments.
func (cl *Cleaner) isReclaimable(segment *model.Segment, now time.Time) bool {
	return cl.policy.Eligible(segment, now)
}
