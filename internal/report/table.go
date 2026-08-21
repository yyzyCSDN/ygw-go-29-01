package report

import (
	"fmt"
	"strings"

	"example.com/eventbus/internal/model"
)

// Table renders a fixed-width summary of every topic in the registry.
func Table(topics map[string]*model.Topic) string {
	var builder strings.Builder
	builder.WriteString(fmt.Sprintf("%-16s %-12s %-10s %-10s\n", "TOPIC", "PARTITIONS", "MESSAGES", "END"))
	names := make([]string, 0, len(topics))
	for name := range topics {
		names = append(names, name)
	}
	sortStrings(names)
	for _, name := range names {
		topic := topics[name]
		total := 0
		end := int64(0)
		for _, partition := range topic.Partitions {
			total += messageCount(partition)
			if partition.EndOffset() > end {
				end = partition.EndOffset()
			}
		}
		builder.WriteString(fmt.Sprintf("%-16s %-12d %-10d %-10d\n", name, len(topic.Partitions), total, end))
	}
	return builder.String()
}

// SegmentTable renders the segments of one partition.
func SegmentTable(partition *model.Partition) string {
	var builder strings.Builder
	builder.WriteString(fmt.Sprintf("partition=%d segments=%d\n", partition.ID, len(partition.Segments)))
	for index, segment := range partition.Segments {
		builder.WriteString(fmt.Sprintf("  [%d] base=%d messages=%d size=%d\n",
			index, segment.BaseOffset, len(segment.Messages), segment.Size))
	}
	return builder.String()
}

func sortStrings(values []string) {
	for i := 1; i < len(values); i++ {
		for j := i; j > 0 && values[j] < values[j-1]; j-- {
			values[j], values[j-1] = values[j-1], values[j]
		}
	}
}
