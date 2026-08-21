package broker

import (
	"fmt"
	"time"

	"example.com/eventbus/internal/model"
)

// RollSegment closes the active segment of a partition and opens a fresh one.
// It is called before retention cleaning so the cleaner never sees a live
// append target as eligible for reclamation.
func RollSegment(partition *model.Partition, now time.Time) bool {
	before := len(partition.Segments)
	partition.RollActive(now)
	return len(partition.Segments) > before
}

// SegmentSummary describes one segment for diagnostics and reports.
func SegmentSummary(partition *model.Partition, segment *model.Segment) string {
	return fmt.Sprintf("segment base=%d size=%d messages=%d rolled=%s",
		segment.BaseOffset, segment.Size, len(segment.Messages), segment.RolledAt.Format(time.RFC3339))
}

// CountMessages returns the number of messages stored in a partition.
func CountMessages(partition *model.Partition) int {
	total := 0
	for _, segment := range partition.Segments {
		total += len(segment.Messages)
	}
	return total
}

// TruncateAfter removes every message at or beyond the given offset. It is
// used by the consumer rewind protection to prove a partition stays
// append-only and no committed data disappears.
func TruncateAfter(partition *model.Partition, offset int64) {
	for _, segment := range partition.Segments {
		kept := segment.Messages[:0]
		removed := int64(0)
		for _, message := range segment.Messages {
			if message.Offset >= offset {
				removed += int64(len(message.Value)) + int64(len(message.Key)) + 24
				continue
			}
			kept = append(kept, message)
		}
		segment.Messages = kept
		segment.Size -= removed
	}
}

// EarliestTimestamp returns the event time of the oldest message still stored
// in a partition, used by retention diagnostics.
func EarliestTimestamp(partition *model.Partition) (time.Time, bool) {
	for _, segment := range partition.Segments {
		for _, message := range segment.Messages {
			return message.Timestamp, true
		}
	}
	return time.Time{}, false
}
