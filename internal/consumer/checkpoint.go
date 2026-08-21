package consumer

import (
	"fmt"
	"sort"

	"example.com/eventbus/internal/model"
)

// Checkpoint returns a defensive copy of the current cursors, which the
// coordinator uses to migrate positions to a new owner on rebalance.
func (c *Consumer) Checkpoint() map[int]int64 {
	result := make(map[int]int64, len(c.cursor))
	for partition, position := range c.cursor {
		result[partition] = position
	}
	return result
}

// Migrate applies a checkpoint produced by the previous owner of a partition.
func (c *Consumer) Migrate(checkpoint map[int]int64) {
	for partition, position := range checkpoint {
		if !c.owned(partition) {
			continue
		}
		c.AssignFrom(partition, position)
	}
}

// owned reports whether this consumer currently owns the partition.
func (c *Consumer) owned(partition int) bool {
	_, exists := c.cursor[partition]
	return exists
}

// Process polls one partition and applies handle to every message, committing
// after each one so a crash resumes exactly at the last handled offset.
func (c *Consumer) Process(topic string, partition int, batch int, handle func(model.Message)) (int, error) {
	messages, err := c.Poll(topic, partition, batch)
	if err != nil {
		return 0, err
	}
	for _, message := range messages {
		handle(message)
		c.Record(message.Key)
		c.Commit(partition, c.offsets.LastMessageOffset(message))
	}
	return len(messages), nil
}

// AssignedSorted returns the assigned partitions in ascending order.
func (c *Consumer) AssignedSorted() []int {
	return c.Partitions()
}

// Positions renders the cursor map as a compact string for reports.
func (c *Consumer) Positions() string {
	positions := c.Checkpoint()
	keys := make([]int, 0, len(positions))
	for partition := range positions {
		keys = append(keys, partition)
	}
	sort.Ints(keys)
	result := ""
	for i, partition := range keys {
		if i > 0 {
			result += " "
		}
		result += formatPosition(partition, positions[partition])
	}
	return result
}

func formatPosition(partition int, position int64) string {
	return fmt.Sprintf("%d=%d", partition, position)
}
