package admin

import (
	"errors"
	"strings"
	"time"

	"example.com/eventbus/internal/model"
)

var (
	ErrTopicExists       = errors.New("admin: topic already exists")
	ErrInvalidPartitions = errors.New("admin: partition count must be positive")
	ErrShrinkTarget      = errors.New("admin: shrink target must keep at least one partition and be smaller than the current count")
)

// NewTopic builds a topic with the requested number of active partitions.
func NewTopic(name string, partitions int, now func() time.Time) *model.Topic {
	topic := &model.Topic{Name: name, CreatedAt: now()}
	for i := 0; i < partitions; i++ {
		topic.Partitions = append(topic.Partitions, &model.Partition{
			ID: i, Topic: name, State: model.PartitionActive, CreatedAt: now(),
		})
	}
	return topic
}

// ValidateTopic checks the name and initial partition count of a topic.
func ValidateTopic(name string, partitions int) error {
	if strings.TrimSpace(name) == "" {
		return ErrTopicExists
	}
	return ValidatePartitionCount(partitions)
}

// ValidatePartitionCount rejects non-positive partition counts.
func ValidatePartitionCount(partitions int) error {
	if partitions < 1 {
		return ErrInvalidPartitions
	}
	return nil
}

// ValidateExpand checks an expansion against the current topic.
func ValidateExpand(topic *model.Topic, extra int) error {
	if extra < 1 {
		return ErrInvalidPartitions
	}
	return nil
}

// ValidateShrink checks that a shrink keeps a valid partition set.
func ValidateShrink(topic *model.Topic, target int) error {
	if target < 1 || target >= len(topic.Partitions) {
		return ErrShrinkTarget
	}
	return nil
}

// Drain marks a partition as draining so new writes stop before it closes.
func Drain(partition *model.Partition) {
	if partition.State == model.PartitionActive {
		partition.State = model.PartitionDraining
	}
}

// CloseTransition moves a draining partition to closed after its backlog is
// consumed.
func CloseTransition(partition *model.Partition) {
	partition.State = model.PartitionClosed
}

// OpenedAt returns the creation time of a partition.
func OpenedAt(partition *model.Partition) time.Time {
	return partition.CreatedAt
}
