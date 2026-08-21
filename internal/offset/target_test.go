package offset

import "testing"

func TestCommitIgnoresOutOfOrder(t *testing.T) {
	s := New()
	if !s.Advance("g", 0, 5) {
		t.Fatal("first advance must succeed")
	}
	if s.Advance("g", 0, 3) {
		t.Fatal("a late commit for a lower offset must be ignored")
	}
	if got := s.Committed("g", 0); got != 5 {
		t.Fatalf("committed offset = %d, want 5", got)
	}
}
