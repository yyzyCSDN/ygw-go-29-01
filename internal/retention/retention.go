// Package retention applies time and size policies to partition segments.
package retention

import (
	"time"

	"example.com/eventbus/internal/model"
)

// Policy controls how long and how much data a partition keeps.
type Policy struct {
	TTL        time.Duration
	MaxSegment int64
}

// DefaultPolicy keeps one hour of events with a 1 MiB per-segment cap.
func DefaultPolicy() Policy {
	return Policy{TTL: time.Hour, MaxSegment: 1 << 20}
}

// Expired reports whether a segment may be reclaimed.
func (p Policy) Expired(segment *model.Segment, now time.Time) bool {
	if p.TTL <= 0 {
		return false
	}
	if len(segment.Messages) == 0 {
		return true
	}
	return p.ageOf(segment, now) >= p.TTL
}

// ageOf measures how old a segment is using the event timestamps carried by
// its messages, never the time the segment was rolled, so backfilled data is
// not reclaimed before its events are actually old.
func (p Policy) ageOf(segment *model.Segment, now time.Time) time.Duration {
	earliest := segment.FirstEventTime()
	if earliest.IsZero() {
		return 0
	}
	return now.Sub(earliest)
}

// OverCapacity reports whether a segment exceeded the size cap.
func (p Policy) OverCapacity(segment *model.Segment) bool {
	return p.MaxSegment > 0 && segment.Size > p.MaxSegment
}

// RollIfNeeded closes the active segment when it exceeded the size cap.
func (p Policy) RollIfNeeded(partition *model.Partition, now time.Time) bool {
	active := partition.ActiveSegment()
	if p.OverCapacity(active) {
		partition.RollActive(now)
		return true
	}
	return false
}

// Eligible reports whether a non-active segment is reclaimable by the policy.
func (p Policy) Eligible(segment *model.Segment, now time.Time) bool {
	return p.Expired(segment, now)
}

// RetentionWindow describes what the policy keeps for one partition.
func (p Policy) RetentionWindow() time.Duration {
	return p.TTL
}

// SegmentCap returns the configured per-segment size cap.
func (p Policy) SegmentCap() int64 {
	return p.MaxSegment
}
