package broker

import (
	"errors"
	"testing"
	"time"

	"example.com/eventbus/internal/model"
	"example.com/eventbus/internal/routing"
)

type failingJournal struct{}

func (failingJournal) Sync(string, int, int64) error            { return errors.New("disk full") }
func (failingJournal) DurableOffset(string, int) int64          { return 0 }
func (failingJournal) Confirmed(string, int, int64) bool        { return false }
func (failingJournal) CheckSequence(string, int, uint64) error  { return nil }
func (failingJournal) RecordSequence(string, int, uint64)       {}
func (failingJournal) Deduplicated() int                        { return 0 }

func TestAckAfterDurableSync(t *testing.T) {
	now := time.Unix(100, 0)
	topics := map[string]*model.Topic{
		"t": {Name: "t", Partitions: []*model.Partition{{ID: 0, Topic: "t", State: model.PartitionActive}}},
	}
	router := routing.New(topics)
	b := New(router, failingJournal{}, nil, func() time.Time { return now })
	if _, _, err := b.Append("t", "k", []byte("v"), 1); err == nil {
		t.Fatal("append must fail when the journal cannot sync")
	}
	if b.Acked() != 0 {
		t.Fatalf("a write must not be acknowledged before it is durable, acked=%d", b.Acked())
	}
}
