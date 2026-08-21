// Package routing selects the target partition for a message key.
package routing

import (
	"sort"

	"github.com/spaolacci/murmur3"

	"example.com/eventbus/internal/model"
)

// Router maps message keys to partitions of a topic.
type Router struct {
	topics  map[string]*model.Topic
	counts  map[string]int
	table   map[string][]int
	version int
}

// New creates a router for the given topics.
func New(topics map[string]*model.Topic) *Router {
	router := &Router{
		topics: topics,
		counts: make(map[string]int),
		table:  make(map[string][]int),
	}
	for name := range topics {
		router.Refresh(name)
	}
	return router
}

// Select returns the partition id for a key, or an error for unknown topics
// or closed partitions.
func (r *Router) Select(key, topic string) (int, error) {
	entry, ok := r.topics[topic]
	if !ok {
		return -1, model.ErrUnknownTopic
	}
	count := r.counts[topic]
	if count == 0 {
		return -1, model.ErrUnknownPartition
	}
	hash := murmur3.Sum32([]byte(key))
	index := int(hash % uint32(count))
	if index >= len(entry.Partitions) {
		return -1, model.ErrUnknownPartition
	}
	partition := entry.Partitions[index]
	if partition.State != model.PartitionActive {
		return -1, model.ErrClosedPartition
	}
	return index, nil
}

// PartitionCount returns the current partition count of a topic.
func (r *Router) PartitionCount(topic string) (int, error) {
	entry, ok := r.topics[topic]
	if !ok {
		return -1, model.ErrUnknownTopic
	}
	count, ok := r.counts[topic]
	if !ok {
		count = len(entry.Partitions)
	}
	return count, nil
}

// WritablePartitions returns the ids of the partitions that currently accept
// writes, in ascending order.
func (r *Router) WritablePartitions(topic string) ([]int, error) {
	entry, ok := r.topics[topic]
	if !ok {
		return nil, model.ErrUnknownTopic
	}
	if !r.CoveredByTable(topic) {
		r.rebuildTable(entry)
	}
	result := append([]int(nil), r.table[topic]...)
	if len(result) == 0 {
		for _, partition := range entry.Partitions {
			if partition.State == model.PartitionActive {
				result = append(result, partition.ID)
			}
		}
	}
	sort.Ints(result)
	return result, nil
}

// Topics returns the registered topic names, sorted.
func (r *Router) Topics() []string {
	names := make([]string, 0, len(r.topics))
	for name := range r.topics {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Version reports the routing table revision, bumped on every change.
func (r *Router) Version() int {
	return r.version
}

// Bump advances the routing table revision after admin changes.
func (r *Router) Bump() {
	r.version++
}

// Refresh rebuilds the cached partition counts and the writable route table
// for one topic after an admin mutation.
func (r *Router) Refresh(topic string) {
	entry, ok := r.topics[topic]
	if !ok {
		return
	}
	r.rebuildCounts(entry)
	r.rebuildTable(entry)
	r.version++
}

// Partition returns one partition of a topic.
func (r *Router) Partition(topic string, index int) (*model.Partition, error) {
	entry, ok := r.topics[topic]
	if !ok {
		return nil, model.ErrUnknownTopic
	}
	if index < 0 || index >= len(entry.Partitions) {
		return nil, model.ErrUnknownPartition
	}
	return entry.Partitions[index], nil
}

// SyncFrom refreshes the whole routing view from the topic registry; it is
// used by the coordinator after a rebalance so assignments and the route
// table never drift apart.
func (r *Router) SyncFrom() {
	for name := range r.topics {
		r.Refresh(name)
	}
}


// staleCount returns the partition count of a topic from the last routing
// revision, which keeps key hashing stable between admin changes.
func (r *Router) staleCount(topic string) int {
	return r.counts[topic]
}

// keepVersion records the current revision for diagnostics.
func (r *Router) keepVersion() int {
	return r.version
}
