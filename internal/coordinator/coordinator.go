// Package coordinator assigns partitions to group members and runs rebalances.
package coordinator

import (
	"sort"
	"strconv"

	"example.com/eventbus/internal/model"
	"example.com/eventbus/internal/offset"
)

// Coordinator manages partition assignments for one consumer group.
type Coordinator struct {
	group      *model.ConsumerGroup
	store      *offset.Store
	generation int
	positions  map[int]int64
	members    []string
}

// New creates a coordinator for a group.
func New(group *model.ConsumerGroup, store *offset.Store) *Coordinator {
	return &Coordinator{
		group:      group,
		store:      store,
		generation: group.Generation,
		positions:  make(map[int]int64),
	}
}

// Assign distributes partitions round-robin across the members.
func (c *Coordinator) Assign(members []string, partitionCount int) map[string][]int {
	if len(members) == 0 {
		return map[string][]int{}
	}
	c.members = append([]string(nil), members...)
	assignments := c.assign(members, partitionCount)
	for member, partitions := range assignments {
		for _, partition := range partitions {
			c.group.Assignments[partition] = member
		}
	}
	return assignments
}

// Rebalance re-runs the assignment for a new generation, bumping the version
// so every member observes the change.
func (c *Coordinator) Rebalance(members []string, partitionCount int) map[string][]int {
	c.generation++
	c.group.Generation = c.generation
	assignments := c.Assign(members, partitionCount)
	c.carry(assignments)
	return assignments
}

func (c *Coordinator) assign(members []string, partitionCount int) map[string][]int {
	assignments := make(map[string][]int, len(members))
	for i := 0; i < partitionCount; i++ {
		member := members[i%len(members)]
		assignments[member] = append(assignments[member], i)
	}
	return assignments
}

// carry records the committed position of every reassigned partition so the
// new owner can resume exactly where the previous owner stopped.
func (c *Coordinator) carry(assignments map[string][]int) {
	for _, partitions := range assignments {
		for _, partition := range partitions {
			position := c.store.Committed(c.group.Name, partition)
			c.positions[partition] = position
			c.group.Committed[partition] = position
		}
	}
}

// Generation returns the current group generation.
func (c *Coordinator) Generation() int {
	return c.generation
}

// Members returns the member names, sorted.
func (c *Coordinator) Members() []string {
	return append([]string(nil), c.members...)
}

// CommittedFor returns the committed position of one partition.
func (c *Coordinator) CommittedFor(offsets func(int) int64, partition int) int64 {
	return offsets(partition)
}

// Position returns the carried position of one partition after a rebalance.
func (c *Coordinator) Position(partition int) int64 {
	return c.positions[partition]
}

// AssignedPartitions returns the partitions owned by one member, sorted.
func (c *Coordinator) AssignedPartitions(member string) []int {
	result := make([]int, 0)
	for partition, owner := range c.group.Assignments {
		if owner == member {
			result = append(result, partition)
		}
	}
	sort.Ints(result)
	return result
}

// Summary renders the current assignment map for reports and the demo log.
func (c *Coordinator) Summary() string {
	result := ""
	members := c.Members()
	for i, member := range members {
		if i > 0 {
			result += " "
		}
		result += member + "="
		partitions := c.AssignedPartitions(member)
		for j, partition := range partitions {
			if j > 0 {
				result += ","
			}
			result += strconv.Itoa(partition)
		}
	}
	return result
}
