package admin

import (
	"testing"
	"time"

	"example.com/eventbus/internal/model"
	"example.com/eventbus/internal/routing"
)

func TestExpandRefreshesRouteTable(t *testing.T) {
	topics := make(map[string]*model.Topic)
	router := routing.New(topics)
	adm := New(router, topics, func() time.Time { return time.Unix(100, 0) })
	if err := adm.CreateTopic("orders", 3); err != nil {
		t.Fatal(err)
	}
	if err := adm.Expand("orders", 2); err != nil {
		t.Fatal(err)
	}
	writable, err := router.WritablePartitions("orders")
	if err != nil {
		t.Fatal(err)
	}
	if len(writable) != 5 {
		t.Fatalf("the route table must expose every new partition after an expansion, got %v", writable)
	}
	for _, partition := range writable {
		if partition > 4 || partition < 0 {
			t.Fatalf("unexpected partition id %d", partition)
		}
	}
}
