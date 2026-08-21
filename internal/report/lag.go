package report

import (
	"fmt"
	"sort"
	"strings"

	"example.com/eventbus/internal/broker"
	"example.com/eventbus/internal/offset"
)

// LagEntry is the end-offset versus committed-offset gap of one partition.
type LagEntry struct {
	Partition int
	End       int64
	Committed int64
	Lag       int64
}

// LagTable computes the consumer lag of one group over a set of partitions.
func LagTable(b *broker.Broker, topic string, partitions []int, group string, store *offset.Store) []LagEntry {
	entries := make([]LagEntry, 0, len(partitions))
	for _, partition := range partitions {
		messages, err := b.ReadRange(topic, partition)
		if err != nil {
			continue
		}
		end := int64(0)
		for _, message := range messages {
			if message.Offset+1 > end {
				end = message.Offset + 1
			}
		}
		committed := store.Committed(group, partition)
		entries = append(entries, LagEntry{
			Partition: partition,
			End:       end,
			Committed: committed,
			Lag:       end - committed,
		})
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Partition < entries[j].Partition
	})
	return entries
}

// TotalLag sums the per-partition lag of one group.
func TotalLag(entries []LagEntry) int64 {
	total := int64(0)
	for _, entry := range entries {
		total += entry.Lag
	}
	return total
}

// RenderLag formats the lag table for the demo and operator logs.
func RenderLag(entries []LagEntry) string {
	var builder strings.Builder
	builder.WriteString(fmt.Sprintf("%-10s %-10s %-10s %-10s\n", "PARTITION", "END", "COMMITTED", "LAG"))
	for _, entry := range entries {
		builder.WriteString(fmt.Sprintf("%-10d %-10d %-10d %-10d\n",
			entry.Partition, entry.End, entry.Committed, entry.Lag))
	}
	return builder.String()
}
