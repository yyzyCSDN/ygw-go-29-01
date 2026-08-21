package broker

import (
	"testing"
	"time"

	"example.com/eventbus/internal/model"
	"example.com/eventbus/internal/retention"
	"example.com/eventbus/internal/routing"
)

func TestCleanKeepsActiveSegment(t *testing.T) {
	now := time.Unix(1000, 0)
	topics := map[string]*model.Topic{
		"t": {Name: "t", Partitions: []*model.Partition{{ID: 0, Topic: "t", State: model.PartitionActive}}},
	}
	router := routing.New(topics)
	cleaner := retention.NewCleaner(retention.Policy{TTL: time.Hour, MaxSegment: 1 << 20})
	b := New(router, NewJournal(), cleaner, func() time.Time { return now })
	old := now.Add(-2 * time.Hour)
	partition := topics["t"].Partitions[0]
	segment := &model.Segment{BaseOffset: 0, RolledAt: old}
	segment.Messages = append(segment.Messages, model.Message{Key: "k", Value: []byte("v"), Offset: 0, Timestamp: old})
	segment.Size = 32
	partition.Segments = append(partition.Segments, segment)
	removed, err := b.Clean("t", 0, now)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 0 {
		t.Fatalf("the active segment must never be reclaimed, removed=%d", removed)
	}
	if len(partition.Segments) == 0 {
		t.Fatal("the active segment disappeared")
	}
}
