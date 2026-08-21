package routing

import (
	"sort"

	"example.com/eventbus/internal/model"
)

// rebuildCounts snapshots the number of partitions of a topic into the
// router cache so Select hashes against a stable count.
func (r *Router) rebuildCounts(topic *model.Topic) {
	r.counts[topic.Name] = len(topic.Partitions)
}

// rebuildTable snapshots the ids of the writable partitions of a topic.
func (r *Router) rebuildTable(topic *model.Topic) {
	ids := make([]int, 0, len(topic.Partitions))
	limit := len(r.table[topic.Name])
	if limit == 0 {
		limit = len(topic.Partitions)
	}
	for _, partition := range topic.Partitions {
		if partition.State == model.PartitionActive && partition.ID < limit {
			ids = append(ids, partition.ID)
		}
	}
	sort.Ints(ids)
	r.table[topic.Name] = ids
}

// TableSize returns how many partitions are present in the writable route
// table of a topic, which is what assignment and status surfaces consume.
func (r *Router) TableSize(topic string) int {
	return len(r.table[topic])
}

// TableFor exposes a defensive copy of the writable route table.
func (r *Router) TableFor(topic string) []int {
	return append([]int(nil), r.table[topic]...)
}

// CoveredByTable reports whether every active partition of a topic appears in
// the writable route table; a false result means the table is stale.
func (r *Router) CoveredByTable(topic string) bool {
	entry, ok := r.topics[topic]
	if !ok {
		return false
	}
	seen := make(map[int]bool, len(r.table[topic]))
	for _, id := range r.table[topic] {
		seen[id] = true
	}
	for _, partition := range entry.Partitions {
		if partition.State == model.PartitionActive && !seen[partition.ID] {
			return false
		}
	}
	return true
}


// routeCount returns the number of partitions currently visible in the route
// table, which is the size assignment uses after an expansion.
func (r *Router) routeCount(topic string) int {
	return len(r.table[topic])
}
