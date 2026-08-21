// Package report renders human-readable views of topics, partitions and
// consumer groups for operators and the demo entrypoint.
package report

import (
	"fmt"
	"sort"
	"strings"

	"example.com/eventbus/internal/model"
	"example.com/eventbus/internal/offset"
)

// PartitionReport describes one partition and its segments.
func PartitionReport(topic *model.Topic, partition *model.Partition) string {
	return fmt.Sprintf("topic=%s partition=%d state=%s segments=%d end=%d messages=%d",
		topic.Name, partition.ID, partition.State, len(partition.Segments),
		partition.EndOffset(), messageCount(partition))
}

// TopicReport describes every partition of a topic.
func TopicReport(topic *model.Topic) string {
	var builder strings.Builder
	builder.WriteString(fmt.Sprintf("topic=%s partitions=%d", topic.Name, len(topic.Partitions)))
	for _, partition := range topic.Partitions {
		builder.WriteString(" | " + PartitionReport(topic, partition))
	}
	return builder.String()
}

// GroupReport renders the committed positions of one consumer group.
func GroupReport(group *model.ConsumerGroup, store *offset.Store) string {
	var builder strings.Builder
	builder.WriteString(fmt.Sprintf("group=%s topic=%s generation=%d", group.Name, group.Topic, group.Generation))
	partitions := make([]int, 0, len(group.Assignments))
	for partition := range group.Assignments {
		partitions = append(partitions, partition)
	}
	sort.Ints(partitions)
	for _, partition := range partitions {
		builder.WriteString(fmt.Sprintf(" | p%d=%s committed=%d",
			partition, group.Assignments[partition], store.Committed(group.Name, partition)))
	}
	return builder.String()
}

// ConsumerPositions renders the in-memory cursors of one consumer.
type ConsumerPositions interface {
	Group() string
	Positions() string
}

// ConsumerReport renders the cursors of one consumer.
func ConsumerReport(consumer ConsumerPositions) string {
	return fmt.Sprintf("consumer group=%s positions=%s", consumer.Group(), consumer.Positions())
}

func messageCount(partition *model.Partition) int {
	total := 0
	for _, segment := range partition.Segments {
		total += len(segment.Messages)
	}
	return total
}
