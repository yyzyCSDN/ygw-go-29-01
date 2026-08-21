package admin

import (
	"testing"
	"time"

	"example.com/eventbus/internal/model"
	"example.com/eventbus/internal/routing"
)

func TestExpandRefreshesPartitionCount(t *testing.T) {
	topics := make(map[string]*model.Topic)
	router := routing.New(topics)
	adm := New(router, topics, func() time.Time { return time.Unix(100, 0) })
	if err := adm.CreateTopic("orders", 3); err != nil {
		t.Fatal(err)
	}
	if err := adm.Expand("orders", 2); err != nil {
		t.Fatal(err)
	}
	keys := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p", "q", "r", "s", "t"}
	reached := false
	for _, key := range keys {
		partition, err := router.Select(key, "orders")
		if err != nil {
			t.Fatal(err)
		}
		if partition >= 3 {
			reached = true
		}
	}
	if !reached {
		t.Fatal("expansion must refresh the partition count so new partitions receive keys")
	}
}
