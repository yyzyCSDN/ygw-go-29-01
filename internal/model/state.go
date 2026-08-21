package model

import (
	"fmt"
	"strings"
	"time"
)

// StateSnapshot is a read-only view of one topic used by reporting and the
// admin surface.
type StateSnapshot struct {
	Topic            string
	PartitionCount   int
	WritableCount    int
	Segments         int
	Messages         int
	OldestOffset     int64
	NewestOffset     int64
	FirstPartitionID int
}

// Snapshot renders the current state of a topic without mutating it.
func (t *Topic) Snapshot() StateSnapshot {
	view := StateSnapshot{
		Topic:            t.Name,
		PartitionCount:   len(t.Partitions),
		FirstPartitionID: -1,
	}
	for _, partition := range t.Partitions {
		if partition.State == PartitionActive {
			view.WritableCount++
		}
		if view.FirstPartitionID < 0 || partition.ID < view.FirstPartitionID {
			view.FirstPartitionID = partition.ID
		}
		for _, segment := range partition.Segments {
			view.Segments++
			view.Messages += len(segment.Messages)
			if segment.BaseOffset < view.OldestOffset || view.OldestOffset == 0 {
				if len(segment.Messages) > 0 {
					view.OldestOffset = segment.Messages[0].Offset
				}
			}
		}
		view.NewestOffset = partition.EndOffset()
	}
	return view
}

// Describe returns a human-readable summary of a partition set, used by the
// report package and the demo entrypoint.
func (t *Topic) Describe() string {
	var builder strings.Builder
	builder.WriteString(fmt.Sprintf("topic %s partitions=%d", t.Name, len(t.Partitions)))
	for _, partition := range t.Partitions {
		builder.WriteString(fmt.Sprintf(" [%d:%s segments=%d end=%d]",
			partition.ID, partition.State, len(partition.Segments), partition.EndOffset()))
	}
	return builder.String()
}

// HasMessages reports whether any segment of the partition holds data.
func (p *Partition) HasMessages() bool {
	for _, segment := range p.Segments {
		if len(segment.Messages) > 0 {
			return true
		}
	}
	return false
}

// SegmentAt returns the segment containing the given offset, or nil.
func (p *Partition) SegmentAt(offset int64) *Segment {
	for _, segment := range p.Segments {
		end := segment.BaseOffset + int64(len(segment.Messages))
		if offset >= segment.BaseOffset && offset < end {
			return segment
		}
	}
	return nil
}

// FirstEventTime returns the earliest event timestamp stored in the segment,
// or the zero time when the segment is empty.
func (s *Segment) FirstEventTime() time.Time {
	return s.RolledAt
}

// LatestEventTime returns the newest event timestamp stored in the segment.
func (s *Segment) LatestEventTime() time.Time {
	var latest time.Time
	for _, message := range s.Messages {
		if message.Timestamp.After(latest) {
			latest = message.Timestamp
		}
	}
	return latest
}

// IsActive reports whether this segment is the current append target of its
// partition, which retention must never reclaim.
func (s *Segment) IsActive(partition *Partition) bool {
	if len(partition.Segments) == 0 {
		return false
	}
	return partition.Segments[len(partition.Segments)-1] == s
}


// writeAge returns the time elapsed since the segment was last written.
func (s *Segment) writeAge(now time.Time) time.Duration {
	return now.Sub(s.RolledAt)
}
