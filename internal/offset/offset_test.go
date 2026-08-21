package offset

import "testing"

// TestCommitMonotonic verifies that a late, lower commit cannot rewind the
// committed offset behind a higher one already recorded. This is the
// regression guard for the out-of-order commit rewind bug.
func TestCommitMonotonic(t *testing.T) {
	s := New()

	// Drive the position forward to 500.
	if !s.Commit("payments", 0, 500) {
		t.Fatal("first commit at 500 should advance")
	}
	if got := s.Committed("payments", 0); got != 500 {
		t.Fatalf("committed = %d, want 500", got)
	}

	// A late, lower commit (480) arriving after the 500 must be dropped.
	if s.Commit("payments", 0, 480) {
		t.Fatal("late commit at 480 should be dropped, not applied")
	}
	if got := s.Committed("payments", 0); got != 500 {
		t.Fatalf("committed rewound to %d, want 500 (late commit must not rewind)", got)
	}

	// An equal commit is a no-op, not a rewind.
	if s.Commit("payments", 0, 500) {
		t.Fatal("equal commit at 500 should be dropped, not reported as advance")
	}
	if got := s.Committed("payments", 0); got != 500 {
		t.Fatalf("committed = %d, want 500", got)
	}

	// A strictly higher commit still advances.
	if !s.Commit("payments", 0, 501) {
		t.Fatal("commit at 501 should advance")
	}
	if got := s.Committed("payments", 0); got != 501 {
		t.Fatalf("committed = %d, want 501", got)
	}
}

// TestCommitAndPersistMonotonic verifies the persist path inherits the
// monotonic guard so a late commit cannot poison the durable snapshot that a
// restart resumes from.
func TestCommitAndPersistMonotonic(t *testing.T) {
	s := New()

	s.CommitAndPersist("payments", 0, 500)
	s.CommitAndPersist("payments", 0, 480) // late, lower commit
	s.Restore()                            // simulate restart

	if got := s.DurableFor("payments", 0); got != 500 {
		t.Fatalf("durable = %d, want 500 (late commit must not rewind durable offset)", got)
	}
	if got := s.Committed("payments", 0); got != 500 {
		t.Fatalf("committed = %d, want 500 after restart", got)
	}
}

// TestAdvanceMonotonic verifies the Advance path also refuses to rewind, since
// its docstring promised this behavior even before the fix.
func TestAdvanceMonotonic(t *testing.T) {
	s := New()

	if !s.Advance("payments", 0, 500) {
		t.Fatal("advance to 500 should succeed")
	}
	if s.Advance("payments", 0, 480) {
		t.Fatal("advance to 480 after 500 should be dropped")
	}
	if got := s.Committed("payments", 0); got != 500 {
		t.Fatalf("committed = %d, want 500 (advance must not rewind)", got)
	}
}
