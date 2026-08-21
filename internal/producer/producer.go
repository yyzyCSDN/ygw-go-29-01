// Package producer writes messages in batches with idempotent sequences.
package producer

import (
	"fmt"

	"example.com/eventbus/internal/broker"
	"example.com/eventbus/internal/model"
)

// Producer appends messages to the broker and tracks per-partition sequences.
type Producer struct {
	broker    *broker.Broker
	sequences map[int]uint64
}

// New creates a producer.
func New(b *broker.Broker) *Producer {
	return &Producer{broker: b, sequences: make(map[int]uint64)}
}

// Send writes one message and returns its partition and offset.
func (p *Producer) Send(topic, key string, value []byte) (int, int64, error) {
	partition, err := p.broker.Route(topic, key)
	if err != nil {
		return -1, -1, err
	}
	sequence := p.nextSequence(partition)
	partition, offset, err := p.broker.AppendChecked(topic, key, value, sequence)
	if err != nil {
		return -1, -1, err
	}
	p.sequences[partition] = sequence
	return partition, offset, nil
}

// SendBatch writes several messages and returns their offsets.
func (p *Producer) SendBatch(topic string, batch []model.Message) ([]int64, error) {
	offsets := make([]int64, 0, len(batch))
	for _, message := range batch {
		partition, err := p.broker.Route(topic, message.Key)
		if err != nil {
			return offsets, err
		}
		sequence := message.Sequence
		if sequence == 0 {
			sequence = p.nextSequence(partition)
		}
		if sequence <= p.sequences[partition] {
			return offsets, model.ErrDuplicateSeq
		}
		if err := p.broker.CheckSequence(topic, partition, sequence); err != nil {
			return offsets, err
		}
		partition, offset, err := p.broker.AppendChecked(topic, message.Key, message.Value, sequence)
		if err != nil {
			return offsets, err
		}
		p.sequences[partition] = sequence
		offsets = append(offsets, offset)
	}
	return offsets, nil
}

func (p *Producer) nextSequence(partition int) uint64 {
	return p.sequences[partition] + 1
}

// Sequences returns the tracked per-partition sequences.
func (p *Producer) Sequences() map[int]uint64 {
	result := make(map[int]uint64, len(p.sequences))
	for partition, sequence := range p.sequences {
		result[partition] = sequence
	}
	return result
}

// LastSequence returns the last accepted sequence of one partition.
func (p *Producer) LastSequence(partition int) uint64 {
	return p.sequences[partition]
}

// Reset clears the tracked sequences, used by the demo to emulate a producer
// restart and prove deduplication on retry.
func (p *Producer) Reset() {
	p.sequences = make(map[int]uint64)
}

// String renders a producer summary.
func (p *Producer) String() string {
	return fmt.Sprintf("producer sequences=%v", p.sequences)
}
