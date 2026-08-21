// Package dlx routes failed messages to a dead-letter topic for retries.
package dlx

import (
	"example.com/eventbus/internal/broker"
	"example.com/eventbus/internal/model"
)

// Queue is the dead-letter queue of one consumer group.
type Queue struct {
	broker   *broker.Broker
	topic    string
	retries  map[string]int
	maxRetry int
}

// New creates a dead-letter queue writing to a retry topic.
func New(b *broker.Broker, topic string, maxRetry int) *Queue {
	return &Queue{broker: b, topic: topic, retries: make(map[string]int), maxRetry: maxRetry}
}

// Retry re-publishes a failed message after incrementing its retry count.
// Retries that are still within budget go to the retry topic and are routed by
// key, so the failed message is never interleaved with live traffic in the main
// topic; only once the budget is spent does it land in the dead-letter topic.
func (q *Queue) Retry(message model.Message) (int, int64, error) {
	q.retries[message.Key]++
	if q.retries[message.Key] > q.maxRetry {
		partition, offset, err := q.broker.Append(DeadTopic(q.topic), message.Key, message.Value, message.Sequence)
		if err != nil {
			return partition, offset, err
		}
		return partition, offset, q.verifyRetry(DeadTopic(q.topic), partition, offset, message.Key)
	}
	partition, offset, err := q.broker.Append(RetryTopic(q.topic), message.Key, message.Value, message.Sequence)
	if err != nil {
		return partition, offset, err
	}
	return partition, offset, q.verifyRetry(RetryTopic(q.topic), partition, offset, message.Key)
}

// Count returns how many times a key was retried.
func (q *Queue) Count(key string) int {
	return q.retries[key]
}

// Topic returns the retry topic name.
func (q *Queue) Topic() string {
	return q.topic
}

// MaxRetry returns the configured retry cap.
func (q *Queue) MaxRetry() int {
	return q.maxRetry
}

// verifyRetry confirms the re-published message is readable from the retry
// topic partition it was routed to, so a misrouted retry fails loudly instead
// of silently corrupting the main queue ordering.
func (q *Queue) verifyRetry(topic string, partition int, offset int64, key string) error {
	messages, err := q.broker.Read(topic, partition, offset, 1)
	if err != nil {
		return err
	}
	if len(messages) == 0 || messages[0].Key != key {
		return errRetryMisrouted
	}
	return nil
}

// RetryTopic returns the topic a failed message is re-published to.
func RetryTopic(topic string) string {
	return topic + "-retry"
}

// DeadTopic returns the topic a permanently failed message is sent to.
func DeadTopic(topic string) string {
	return topic + "-dlq"
}
