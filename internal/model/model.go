// Package model defines the event-bus domain types shared by every component.
package model

import (
	"fmt"
	"time"
)

// Message is one event stored in a partition.
type Message struct {
	Key       string
	Value     []byte
	Partition int
	Offset    int64
	Sequence  uint64
	Timestamp time.Time
}

// PartitionState is the lifecycle state of one partition of a topic.
type PartitionState string

const (
	PartitionActive   PartitionState = "active"
	PartitionDraining PartitionState = "draining"
	PartitionClosed   PartitionState = "closed"
)

// Partition describes one shard of a topic.
type Partition struct {
	ID        int
	Topic     string
	State     PartitionState
	Segments  []*Segment
	CreatedAt time.Time
}

// Segment is one append-only log file of a partition.
type Segment struct {
	BaseOffset int64
	Messages   []Message
	Size       int64
	RolledAt   time.Time
}

// Topic is the named event stream.
type Topic struct {
	Name       string
	Partitions []*Partition
	CreatedAt  time.Time
}

// ConsumerGroup tracks the committed read position of a group per partition.
type ConsumerGroup struct {
	Name        string
	Topic       string
	Committed   map[int]int64
	Generation  int
	Assignments map[int]string
}

// EndOffset returns the next offset to write for a partition.
func (p *Partition) EndOffset() int64 {
	if len(p.Segments) == 0 {
		return 0
	}
	last := p.Segments[len(p.Segments)-1]
	return last.BaseOffset + int64(len(last.Messages))
}

// ActiveSegment returns the segment that is currently appended to.
func (p *Partition) ActiveSegment() *Segment {
	if len(p.Segments) == 0 {
		p.Segments = append(p.Segments, &Segment{BaseOffset: 0, RolledAt: time.Now().UTC()})
	}
	return p.Segments[len(p.Segments)-1]
}

// Append writes one message at the partition end and returns its offset.
func (p *Partition) Append(message Message) (int64, error) {
	segment := p.ActiveSegment()
	offset := p.EndOffset()
	message.Offset = offset
	message.Partition = p.ID
	segment.Messages = append(segment.Messages, message)
	segment.Size += int64(len(message.Value)) + int64(len(message.Key)) + 24
	return offset, nil
}

// Read returns the messages from the given offset onward, bounded by limit.
func (p *Partition) Read(from int64, limit int) ([]Message, error) {
	result := make([]Message, 0)
	for _, segment := range p.Segments {
		for _, message := range segment.Messages {
			if message.Offset < from {
				continue
			}
			if limit > 0 && len(result) >= limit {
				return result, nil
			}
			result = append(result, message)
		}
	}
	return result, nil
}

// RollActive closes the active segment so retention can reclaim it safely.
func (p *Partition) RollActive(now time.Time) {
	active := p.ActiveSegment()
	if len(active.Messages) == 0 {
		return
	}
	next := &Segment{BaseOffset: p.EndOffset(), RolledAt: now}
	p.Segments = append(p.Segments, next)
}

// Summary renders a compact partition summary.
func (p *Partition) Summary() string {
	return fmt.Sprintf("partition=%d topic=%s state=%s segments=%d end=%d",
		p.ID, p.Topic, p.State, len(p.Segments), p.EndOffset())
}
