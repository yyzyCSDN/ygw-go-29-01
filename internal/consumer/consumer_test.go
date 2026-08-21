package consumer

import (
	"testing"

	"example.com/eventbus/internal/broker"
	"example.com/eventbus/internal/model"
	"example.com/eventbus/internal/offset"
	"example.com/eventbus/internal/routing"
)

// newFixture wires a broker + offset store for one topic/partition and seeds it
// with a handful of messages so Commit can be exercised end-to-end.
func newFixture(t *testing.T) (*Consumer, *offset.Store) {
	t.Helper()
	topics := map[string]*model.Topic{
		"orders": {
			Name: "orders",
			Partitions: []*model.Partition{
				{ID: 0, Topic: "orders", State: model.PartitionActive},
			},
		},
	}
	router := routing.New(topics)
	journal := broker.NewJournal()
	bus := broker.New(router, journal, nil, nil)
	store := offset.New()

	// Seed messages so offsets are non-zero.
	for i := 0; i < 10; i++ {
		bus.Append("orders", "k", []byte("v"), uint64(i))
	}

	c := New("payments", bus, store)
	c.Assign([]int{0})
	return c, store
}

// TestCommitNoRewind verifies that a late, lower commit cannot rewind the
// consumer cursor or the committed offset behind a higher one already
// recorded. This is the regression guard for the out-of-order commit rewind
// bug where processing reached 500 and a late 480 commit dragged it back.
func TestCommitNoRewind(t *testing.T) {
	c, store := newFixture(t)

	// Advance the cursor/store to 500 as if the consumer processed that far.
	c.Commit(0, 500)
	if got := c.Cursor(0); got != 500 {
		t.Fatalf("cursor = %d, want 500", got)
	}
	if got := store.Committed("payments", 0); got != 500 {
		t.Fatalf("committed = %d, want 500", got)
	}

	// A late, lower commit (480) arriving after the 500 must be dropped so a
	// restart does not replay 480..500.
	c.Commit(0, 480)
	if got := c.Cursor(0); got != 500 {
		t.Fatalf("cursor rewound to %d, want 500 (late commit must not rewind)", got)
	}
	if got := store.Committed("payments", 0); got != 500 {
		t.Fatalf("committed rewound to %d, want 500 (late commit must not rewind)", got)
	}

	// The durable snapshot must also stay at 500.
	store.Persist()
	store.Restore() // simulate restart
	if got := store.DurableFor("payments", 0); got != 500 {
		t.Fatalf("durable = %d, want 500 (late commit must not rewind durable offset)", got)
	}
}
