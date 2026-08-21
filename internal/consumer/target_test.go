package consumer

import (
	"testing"

	"example.com/eventbus/internal/offset"
)

func TestRestartKeepsCommittedCursor(t *testing.T) {
	offsets := offset.New()
	c := New("pay", nil, offsets)
	c.Assign([]int{0})
	c.Commit(0, 5)
	c.Commit(0, 6)
	offsets.Restore()
	if got := offsets.Committed("pay", 0); got != 6 {
		t.Fatalf("restart must resume at the last durable cursor, got %d want 6", got)
	}
}
