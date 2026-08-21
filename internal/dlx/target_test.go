package dlx

import (
	"testing"
	"time"

	"example.com/eventbus/internal/broker"
	"example.com/eventbus/internal/model"
	"example.com/eventbus/internal/retention"
	"example.com/eventbus/internal/routing"
)

func TestRetryLandsInRetryTopic(t *testing.T) {
	now := time.Unix(100, 0)
	topics := map[string]*model.Topic{}
	for _, name := range []string{"orders", "orders-retry", "orders-dlq"} {
		topic := &model.Topic{Name: name}
		for i := 0; i < 3; i++ {
			topic.Partitions = append(topic.Partitions, &model.Partition{ID: i, Topic: name, State: model.PartitionActive})
		}
		topics[name] = topic
	}
	router := routing.New(topics)
	b := broker.New(router, broker.NewJournal(), retention.NewCleaner(retention.DefaultPolicy()), func() time.Time { return now })
	q := New(b, "orders", 2)
	message := model.Message{Key: "k", Value: []byte("v"), Partition: 1, Offset: 0, Sequence: 1}
	partition, offset, err := q.Retry(message)
	if err != nil {
		t.Fatal(err)
	}
	messages, err := b.ReadRange("orders-retry", partition)
	if err != nil {
		t.Fatal(err)
	}
	if len(messages) == 0 || messages[0].Key != "k" {
		t.Fatalf("retry must land in the retry topic, got %v", messages)
	}
	if offset < 0 {
		t.Fatal("invalid offset")
	}
}
