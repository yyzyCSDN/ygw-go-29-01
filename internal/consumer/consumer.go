// Package consumer implements the polling and cursor-advance loop of a group.
package consumer

import (
	"sort"

	"example.com/eventbus/internal/broker"
	"example.com/eventbus/internal/model"
	"example.com/eventbus/internal/offset"
)

// Consumer pulls messages from assigned partitions and advances its cursor.
type Consumer struct {
	group   string
	broker  *broker.Broker
	offsets *offset.Store
	cursor  map[int]int64
	results []string
}

// New creates a consumer for one group.
func New(group string, b *broker.Broker, offsets *offset.Store) *Consumer {
	return &Consumer{group: group, broker: b, offsets: offsets, cursor: make(map[int]int64)}
}

// Assign sets the partitions this consumer owns.
func (c *Consumer) Assign(partitions []int) {
	for _, partition := range partitions {
		committed := c.offsets.Committed(c.group, partition)
		c.cursor[partition] = committed
	}
}

// Poll fetches the next batch from one assigned partition.
func (c *Consumer) Poll(topic string, partition int, batch int) ([]model.Message, error) {
	from := c.cursor[partition]
	messages, err := c.broker.Read(topic, partition, from, batch)
	if err != nil {
		return nil, err
	}
	return messages, nil
}

// Commit advances the cursor and persists the committed offset. A commit that
// would move the cursor backward is dropped, so an out-of-order or late commit
// can never rewind the consumer behind messages it already processed.
func (c *Consumer) Commit(partition int, offsetValue int64) {
	if offsetValue <= c.cursor[partition] {
		// A late, lower commit must never rewind a cursor that was already
		// advanced past it; skip both the cursor move and the store write so
		// the durable offset stays monotonic.
		return
	}
	c.cursor[partition] = offsetValue
	c.offsets.Commit(c.group, partition, offsetValue)
	c.offsets.Persist()
}

// Cursor returns the current cursor position of one partition.
func (c *Consumer) Cursor(partition int) int64 {
	return c.cursor[partition]
}

// Partitions returns the assigned partitions, sorted.
func (c *Consumer) Partitions() []int {
	keys := make([]int, 0, len(c.cursor))
	for partition := range c.cursor {
		keys = append(keys, partition)
	}
	sort.Ints(keys)
	return keys
}

// Record appends a processed message key to the result log.
func (c *Consumer) Record(key string) {
	c.results = append(c.results, key)
}

// Results returns the processed keys in order.
func (c *Consumer) Results() []string {
	return append([]string(nil), c.results...)
}

// Group returns the consumer group name.
func (c *Consumer) Group() string {
	return c.group
}

// AssignFrom restores the cursor of one partition from a migrated position
// after a rebalance hands the partition to this consumer.
func (c *Consumer) AssignFrom(partition int, position int64) {
	if position > c.cursor[partition] {
		c.cursor[partition] = position
	}
}
