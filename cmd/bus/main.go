// Command bus starts a demo event-bus node and exercises the whole message
// path: topic management, routing, batching, consumption, rebalance, retry,
// retention and observability.
package main

import (
	"fmt"
	"time"

	"example.com/eventbus/internal/admin"
	"example.com/eventbus/internal/broker"
	"example.com/eventbus/internal/consumer"
	"example.com/eventbus/internal/coordinator"
	"example.com/eventbus/internal/dlx"
	"example.com/eventbus/internal/history"
	"example.com/eventbus/internal/metrics"
	"example.com/eventbus/internal/model"
	"example.com/eventbus/internal/offset"
	"example.com/eventbus/internal/producer"
	"example.com/eventbus/internal/report"
	"example.com/eventbus/internal/retention"
	"example.com/eventbus/internal/routing"
)

var now = time.Date(2026, 8, 21, 12, 0, 0, 0, time.UTC)

func tick() time.Time {
	now = now.Add(time.Minute)
	return now
}

func main() {
	topics := make(map[string]*model.Topic)
	router := routing.New(topics)
	journal := broker.NewJournal()
	cleaner := retention.NewCleaner(retention.DefaultPolicy())
	bus := broker.New(router, journal, cleaner, tick)
	offsets := offset.New()
	adm := admin.New(router, topics, tick)
	archive := history.New(500)
	stats := metrics.New()

	// 1. Topic lifecycle.
	if err := adm.CreateTopic("orders", 3); err != nil {
		panic(err)
	}
	sampleKeys := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}
	before, err := router.Distribution(sampleKeys, "orders")
	if err != nil {
		panic(err)
	}
	fmt.Println("distribution before expand:", routing.RenderDistribution(before))
	if err := adm.Expand("orders", 2); err != nil {
		panic(err)
	}
	after, err := router.Distribution(sampleKeys, "orders")
	if err != nil {
		panic(err)
	}
	fmt.Println("distribution after expand:", routing.RenderDistribution(after))
	score, err := router.BalanceScore(sampleKeys, "orders")
	if err != nil {
		panic(err)
	}
	fmt.Printf("balance score after expand: %.3f\n", score)
	topic := topics["orders"]
	fmt.Println(topic.Describe())
	view := topic.Snapshot()
	fmt.Printf("snapshot writable=%d segments=%d messages=%d first=%d\n",
		view.WritableCount, view.Segments, view.Messages, view.FirstPartitionID)

	// 2. Produce a batch with explicit sequences and a single send.
	prod := producer.New(bus)
	batch := []model.Message{
		{Key: "a", Value: []byte("paid"), Timestamp: tick()},
		{Key: "b", Value: []byte("packed"), Timestamp: tick()},
		{Key: "c", Value: []byte("shipped"), Timestamp: tick()},
		{Key: "a", Value: []byte("paid2"), Timestamp: tick()},
		{Key: "d", Value: []byte("delivered"), Timestamp: tick()},
	}
	offsetsOut, err := prod.SendBatch("orders", batch)
	if err != nil {
		panic(err)
	}
	fmt.Println("batch offsets:", offsetsOut)
	if _, _, err := prod.Send("orders", "e", []byte("refunded")); err != nil {
		panic(err)
	}
	prod.Reset()
	dup := append([]model.Message(nil), batch...)
	if _, err := prod.SendBatch("orders", dup); err == nil {
		fmt.Println("duplicate retry accepted (unexpected)")
	} else {
		fmt.Println("duplicate retry rejected:", err)
	}
	stats.Add("produced", int64(len(batch)+1))

	// 3. Consume the whole topic from one group.
	group := &model.ConsumerGroup{
		Name: "payments", Topic: "orders",
		Committed: make(map[int]int64), Assignments: make(map[int]string),
	}
	coord := coordinator.New(group, offsets)
	first := consumer.New("payments", bus, offsets)
	first.Assign(coord.Assign([]string{"m1"}, 5)["m1"])
	consumed := 0
	for _, partition := range first.Partitions() {
		count, err := first.Process("orders", partition, 100, func(message model.Message) {
			stats.Incr("consumed")
		})
		if err != nil {
			panic(err)
		}
		consumed += count
	}
	fmt.Printf("consumed=%d results=%v\n", consumed, first.Results())
	fmt.Println("first cursors:", first.Positions())
	fmt.Println("committed p0:", offsets.Committed("payments", 0), "p1:", offsets.Committed("payments", 1))

	// 4. Rebalance to a two-member group and migrate cursors.
	assignments := coord.Rebalance([]string{"m2", "m1"}, 5)
	second := consumer.New("payments", bus, offsets)
	second.Assign(assignments["m2"])
	second.Migrate(first.Checkpoint())
	fmt.Println("rebalance:", coord.Summary())
	fmt.Println("m2 cursors:", second.Positions())
	if !coordinator.NewEpoch(group.Generation).Valid(group.Generation) {
		panic("epoch mismatch")
	}

	// 5. Dead-letter retry path.
	if err := adm.CreateTopic("orders-retry", 3); err != nil {
		panic(err)
	}
	if err := adm.CreateTopic("orders-dlq", 2); err != nil {
		panic(err)
	}
	queue := dlx.New(bus, "orders", 2)
	failed := model.Message{Key: "b", Value: []byte("packed"), Partition: 1, Offset: 1, Sequence: 1}
	retryPartition, retryOffset, err := queue.Retry(failed)
	if err != nil {
		panic(err)
	}
	fmt.Printf("retry -> topic=%s partition=%d offset=%d count=%d\n",
		dlx.RetryTopic(queue.Topic()), retryPartition, retryOffset, queue.Count("b"))
	queue.Retry(failed)
	queue.Retry(failed)
	fmt.Println("dead topic:", dlx.DeadTopic(queue.Topic()), "outcome:", dlx.DefaultPolicy().Outcome(queue.Count("b")))

	// 6. Retention: roll and clean expired segments.
	partition0 := topic.Partitions[0]
	partition0.RollActive(tick())
	old := tick().Add(-2 * time.Hour)
	segment := &model.Segment{BaseOffset: 100, RolledAt: old}
	segment.Messages = append(segment.Messages, model.Message{Key: "old", Value: []byte("x"), Offset: 100, Timestamp: old})
	segment.Size = 64
	partition0.Segments = append(partition0.Segments, segment)
	broker.RollSegment(partition0, tick())
	removed, err := bus.Clean("orders", 0, tick())
	if err != nil {
		panic(err)
	}
	fmt.Printf("retention removed=%d segments=%d candidates=%v\n",
		removed, len(partition0.Segments), cleaner.Candidates(partition0, tick()))
	fmt.Println("segment summary:", broker.SegmentSummary(partition0, partition0.Segments[0]))
	if earliest, ok := broker.EarliestTimestamp(partition0); ok {
		fmt.Println("earliest:", earliest)
	}

	// 7. Offsets and durability.
	offsets.CommitAndPersist("payments", 0, 3)
	offsets.Persist()
	offsets.Restore()
	snapshot := offsets.Snapshot()
	offsets.Apply(snapshot)
	fmt.Printf("committed=%d durable=%d lag=%d\n",
		offsets.Committed("payments", 0), offsets.DurableFor("payments", 0), offsets.LagBetween("payments", 0))
	fmt.Println("durable broker:", bus.DurableOffset("orders", 0), "dedup:", bus.Deduplicated(), "acked:", bus.Acked())

	// 8. Observability.
	archive.AppendAt(tick(), "admin", "orders", "expanded to 5 partitions")
	archive.AppendAt(tick(), "producer", "orders", "batch of 5 accepted")
	archive.AppendAt(tick(), "consumer", "payments", "rebalanced to m1+m2")
	fmt.Println(archive.Replay())
	fmt.Println(archive.Rollup())
	fmt.Println(stats.Render())
	fmt.Println(report.Table(topics))
	fmt.Println(report.TopicReport(topic))
	fmt.Println(report.GroupReport(group, offsets))
	fmt.Println(report.ConsumerReport(first))
	fmt.Println(report.SegmentTable(partition0))
	lagEntries := report.LagTable(bus, "orders", first.Partitions(), "payments", offsets)
	fmt.Println(report.RenderLag(lagEntries))
	fmt.Println("total lag:", report.TotalLag(lagEntries))

	// 9. Operator health check.
	if err := adm.CreateTopic("audit", 3); err != nil {
		panic(err)
	}
	if err := adm.Shrink("audit", 1); err != nil {
		panic(err)
	}
	if state, err := adm.PartitionState("audit", 2); err == nil {
		fmt.Println("audit p2 state:", state)
	}
	auditTopic := topics["audit"]
	admin.Drain(auditTopic.Partitions[0])
	admin.CloseTransition(auditTopic.Partitions[0])
	fmt.Println("audit p0 opened at:", admin.OpenedAt(auditTopic.Partitions[0]))
	router.SyncFrom()
	fmt.Printf("route table size=%d covered=%t version=%d\n",
		router.TableSize("orders"), router.CoveredByTable("orders"), router.Version())
	if writable, err := bus.Partitions("orders"); err == nil {
		fmt.Println("writable:", writable)
	}
	if rolled, err := bus.RollIfNeeded("orders", 0, tick()); err == nil {
		fmt.Println("rolled on size:", rolled)
	}
	bus.Acknowledge()
	fmt.Printf("broker acked=%d durable=%d messages=%d\n",
		bus.Acked(), bus.Durable(), broker.CountMessages(partition0))
	broker.TruncateAfter(partition0, 1000)
	fmt.Println("segment at 0 exists:", partition0.SegmentAt(0) != nil)
	fmt.Println("latest event:", partition0.Segments[0].LatestEventTime())
	fmt.Println("segment active:", partition0.Segments[0].IsActive(partition0))
	fmt.Println("partition summary:", partition0.Summary())
	retention.SortSegments(partition0)
	counts := cleaner.SegmentCounts(topic)
	fmt.Printf("segment counts: p0=%d cleaned_topics=%d window=%v cap=%d\n",
		counts[0], cleaner.CleanTopics(topic, tick()), cleaner.Policy().RetentionWindow(), cleaner.Policy().SegmentCap())
	fmt.Println("coordinator position p0:", coord.Position(0), "committedFor:", coord.CommittedFor(func(p int) int64 { return offsets.Committed("payments", p) }, 0))
	epoch := coordinator.NewEpoch(group.Generation)
	epoch.Advance()
	fmt.Printf("epoch current=%d valid=%t fenced=%t\n",
		epoch.Current(), epoch.Valid(group.Generation), epoch.Fence(group.Generation))
	tracker := producer.NewTracker()
	tracker.Accept(0, 5)
	fmt.Printf("tracker next=%d rejected=%t last=%d snapshot=%v\n",
		tracker.Next(0), tracker.Rejected(0, 5), tracker.Last(0), tracker.Snapshot())
	fmt.Println("dlx budget:", dlx.DefaultPolicy().Budget(), "exhausted:", dlx.DefaultPolicy().Exhausted(3))
	fmt.Println("assigned sorted:", first.AssignedSorted())
	fmt.Println("offset groups:", offsets.Groups(), "forGroup:", offsets.ForGroup("payments"))
	offsets.Reset()
	offsets.Restore()
	fmt.Println("history last:", archive.Last().Subject, "subjects:", archive.Subjects("admin"), "len:", archive.Len())
	snapshotCounters := stats.Snapshot()
	fmt.Println("metrics snapshot:", snapshotCounters)

	fmt.Println("demo complete")
}
