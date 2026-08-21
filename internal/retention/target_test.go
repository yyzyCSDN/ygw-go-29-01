package retention

import (
	"testing"
	"time"

	"example.com/eventbus/internal/model"
)

func TestExpiryUsesEventTime(t *testing.T) {
	now := time.Unix(10000, 0)
	segment := &model.Segment{BaseOffset: 0, RolledAt: now.Add(-3 * time.Hour)}
	segment.Messages = append(segment.Messages, model.Message{Timestamp: now.Add(-30 * time.Minute), Offset: 0})
	policy := Policy{TTL: time.Hour, MaxSegment: 1 << 20}
	if policy.Expired(segment, now) {
		t.Fatal("backfilled events must expire by event time, not by the segment roll time")
	}
}
