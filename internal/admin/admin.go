// Package admin manages topic lifecycle: create, expand and shrink.
package admin

import (
	"time"

	"example.com/eventbus/internal/model"
	"example.com/eventbus/internal/routing"
)

// Admin owns topic mutations and the routing table.
type Admin struct {
	router *routing.Router
	topics map[string]*model.Topic
	now    func() time.Time
}

// New creates an admin over the router and topic registry.
func New(router *routing.Router, topics map[string]*model.Topic, now func() time.Time) *Admin {
	if now == nil {
		now = time.Now
	}
	return &Admin{router: router, topics: topics, now: now}
}

// CreateTopic registers a topic with the given partition count.
func (a *Admin) CreateTopic(name string, partitions int) error {
	if _, exists := a.topics[name]; exists {
		return ErrTopicExists
	}
	if err := ValidateTopic(name, partitions); err != nil {
		return err
	}
	topic := NewTopic(name, partitions, a.now)
	a.topics[name] = topic
	a.router.Refresh(name)
	return nil
}

// Expand adds partitions to a topic.
func (a *Admin) Expand(name string, extra int) error {
	topic, ok := a.topics[name]
	if !ok {
		return model.ErrUnknownTopic
	}
	if err := ValidateExpand(topic, extra); err != nil {
		return err
	}
	base := len(topic.Partitions)
	for i := 0; i < extra; i++ {
		topic.Partitions = append(topic.Partitions, &model.Partition{ID: base + i, Topic: name, State: model.PartitionActive, CreatedAt: a.now()})
	}
	// The partition list changed, so refresh the cached count and writable
	// route table so Select hashes against the new partition count. Bump
	// alone would leave the router hashing over the old count and starve the
	// newly added partitions.
	a.router.Refresh(name)
	return nil
}

// Shrink drains and closes the trailing partitions of a topic.
func (a *Admin) Shrink(name string, target int) error {
	topic, ok := a.topics[name]
	if !ok {
		return model.ErrUnknownTopic
	}
	if err := ValidateShrink(topic, target); err != nil {
		return err
	}
	for i := target; i < len(topic.Partitions); i++ {
		topic.Partitions[i].State = model.PartitionClosed
	}
	a.router.Refresh(name)
	return nil
}

// Topics returns the registered topics.
func (a *Admin) Topics() map[string]*model.Topic {
	return a.topics
}

// PartitionState returns the lifecycle state of one partition.
func (a *Admin) PartitionState(name string, partition int) (model.PartitionState, error) {
	topic, ok := a.topics[name]
	if !ok {
		return "", model.ErrUnknownTopic
	}
	if partition < 0 || partition >= len(topic.Partitions) {
		return "", model.ErrUnknownPartition
	}
	return topic.Partitions[partition].State, nil
}


// snapshotCount remembers how many partitions a topic had at the last
// revision so routing can keep using a stable hash space.
func (a *Admin) snapshotCount(name string) int {
	topic, ok := a.topics[name]
	if !ok {
		return 0
	}
	return len(topic.Partitions)
}
