package kfake

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"math/rand"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

// Test848RegexSubscription verifies that server-side regex subscription
// matches the correct topics and excludes non-matching topics.
func Test848RegexSubscription(t *testing.T) {
	t.Parallel()
	matchA := "t848-rx-aaa"
	matchB := "t848-rx-bbb"
	noMatch := "t848-other"
	group := "g848-regex"
	nRecords := 10

	c := newCluster(t, NumBrokers(1),
		SeedTopics(2, matchA),
		SeedTopics(2, matchB),
		SeedTopics(2, noMatch),
	)
	producer := newClient848(t, c)

	// Produce to all three topics.
	for i := range nRecords {
		for _, topic := range []string{matchA, matchB, noMatch} {
			r := kgo.StringRecord("v-" + strconv.Itoa(i))
			r.Topic = topic
			produceSync(t, producer, r)
		}
	}

	// Consumer with regex - should only match t848-rx-*.
	consumer := newClient848(t, c,
		kgo.ConsumeRegex(),
		kgo.ConsumeTopics("t848-rx-.*"),
		kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.MetadataMinAge(50*time.Millisecond),
		kgo.MetadataMaxAge(100*time.Millisecond),
	)

	// Consume exactly the expected matching records.
	records := consumeN(t, consumer, nRecords*2, 10*time.Second)
	topics := make(map[string]int)
	for _, r := range records {
		topics[r.Topic]++
	}
	if topics[matchA] != nRecords {
		t.Fatalf("expected %d records from %s, got %d", nRecords, matchA, topics[matchA])
	}
	if topics[matchB] != nRecords {
		t.Fatalf("expected %d records from %s, got %d", nRecords, matchB, topics[matchB])
	}

	// Exclude path: poll briefly and verify no records from the
	// non-matching topic arrive.
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	for {
		fs := consumer.PollRecords(ctx, 100)
		if ctx.Err() != nil {
			break
		}
		fs.EachRecord(func(r *kgo.Record) {
			if r.Topic == noMatch {
				t.Fatalf("received record from non-matching topic %s", noMatch)
			}
		})
	}
}

// Test848GroupTypeIsConsumer verifies that a KIP-848 consumer group is
// reported with type "consumer" in ListGroups, confirming the client is
// actually using the 848 protocol and not falling back to classic.
func Test848GroupTypeIsConsumer(t *testing.T) {
	t.Parallel()
	topic := "t848-type"
	group := "g848-type"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	producer := newClient848(t, c, kgo.DefaultProduceTopic(topic))
	produceNStrings(t, producer, topic, 10)

	consumer := newClient848(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	_ = consumeN(t, consumer, 10, 10*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	admCl := newClient848(t, c)
	adm := kadm.NewClient(admCl)

	// ListGroupsByType with "consumer" filter should include our group.
	listed, err := adm.ListGroupsByType(ctx, []string{"consumer"})
	if err != nil {
		t.Fatalf("list groups by type failed: %v", err)
	}
	if _, ok := listed[group]; !ok {
		t.Fatalf("group %s not found in consumer-type list (got %v)", group, listed.Groups())
	}

	// Kafka matches the type filter ignoring case and names the
	// consumer protocol type.
	lreq := kmsg.NewPtrListGroupsRequest()
	lreq.TypesFilter = []string{"CONSUMER"}
	lresp, err := lreq.RequestWith(ctx, admCl)
	if err != nil || len(lresp.Groups) != 1 || lresp.Groups[0].ProtocolType != "consumer" {
		t.Fatalf("list by type CONSUMER: %v %+v, want the group with protocol type consumer", err, lresp)
	}

	// DescribeGroups describes only classic groups.
	dreq := kmsg.NewPtrDescribeGroupsRequest()
	dreq.Groups = []string{group}
	dresp, err := dreq.RequestWith(ctx, admCl)
	if err != nil || len(dresp.Groups) != 1 || dresp.Groups[0].ErrorCode != kerr.GroupIDNotFound.Code || dresp.Groups[0].ErrorMessage == nil {
		t.Fatalf("describe a consumer group: %v %+v, want GROUP_ID_NOT_FOUND", err, dresp)
	}

	// ListGroupsByType with "classic" filter should NOT include our group.
	classicListed, err := adm.ListGroupsByType(ctx, []string{"classic"})
	if err != nil {
		t.Fatalf("list classic groups failed: %v", err)
	}
	if _, ok := classicListed[group]; ok {
		t.Fatalf("group %s should not appear in classic-type list", group)
	}

	// DescribeConsumerGroups names the assigned topics.
	described, err := adm.DescribeConsumerGroups(ctx, group)
	if err != nil {
		t.Fatalf("describe consumer groups failed: %v", err)
	}
	dg := described[group]
	if got := dg.AssignedPartitions(); len(got) != 1 || len(got[topic]) != 1 {
		t.Errorf("described assignment %v, want partition 0 of %s", got, topic)
	}

	// Lag describes the group with ConsumerGroupDescribe, named or listed,
	// next to a classic group.
	classic := group + "-classic"
	consumeN(t, newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(classic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	), 10, 10*time.Second)
	for _, groups := range [][]string{{group, classic}, nil} {
		lags, err := adm.Lag(ctx, groups...)
		if err != nil {
			t.Fatalf("lag of %v failed: %v", groups, err)
		}
		for _, g := range []string{group, classic} {
			l := lags[g]
			if m, ok := l.Lag.Lookup(topic, 0); l.Error() != nil || !ok || m.Member == nil {
				t.Errorf("lag of %s from %v: err %v, partition 0 found %v with member %v; want a member", g, groups, l.Error(), ok, m.Member)
			}
		}
	}
}

// Test848DeleteGroup verifies that deleting a non-empty consumer group
// returns NonEmptyGroup, and deleting an empty group succeeds. A static
// member that left at epoch -2 is still a member, as in Kafka.
func Test848DeleteGroup(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		opts       []kgo.Opt
		closedWant error
	}{
		{"dynamic", nil, nil},
		{"static", []kgo.Opt{kgo.InstanceID("i")}, kerr.NonEmptyGroup},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic := "t848-delete"
			group := "g848-delete"

			c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
			producer := newClient848(t, c, kgo.DefaultProduceTopic(topic))
			produceNStrings(t, producer, topic, 10)

			consumer := newClient848(t, c, append([]kgo.Opt{
				kgo.ConsumeTopics(topic),
				kgo.ConsumerGroup(group),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			}, tc.opts...)...)
			_ = consumeN(t, consumer, 10, 10*time.Second)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			adm := kadm.NewClient(newClient848(t, c))

			// Deleting a non-empty group should fail.
			_, err := adm.DeleteGroup(ctx, group)
			if err == nil {
				t.Fatal("expected error deleting non-empty group")
			}
			if !errors.Is(err, kerr.NonEmptyGroup) {
				t.Fatalf("expected NonEmptyGroup error, got %v", err)
			}

			// Close consumer (sends leave heartbeat).
			consumer.Close()

			_, err = adm.DeleteGroup(ctx, group)
			if !errors.Is(err, tc.closedWant) {
				t.Fatalf("delete after the consumer closed: got %v, want %v", err, tc.closedWant)
			}
			if tc.closedWant != nil {
				return
			}

			// Verify group is gone.
			listed, err := adm.ListGroupsByType(ctx, []string{"consumer"})
			if err != nil {
				t.Fatalf("list groups failed: %v", err)
			}
			if _, ok := listed[group]; ok {
				t.Fatalf("group %s should not exist after deletion", group)
			}
		})
	}
}

// Test848ResumeAfterRestart verifies that a new consumer joining the same
// group resumes from committed offsets.
func Test848ResumeAfterRestart(t *testing.T) {
	t.Parallel()
	topic := "t848-resume"
	group := "g848-resume"
	nRecords := 20

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	producer := newClient848(t, c, kgo.DefaultProduceTopic(topic))
	produceNStrings(t, producer, topic, nRecords)

	// First consumer: consume all and commit.
	c1 := newClient848(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	records := consumeN(t, c1, nRecords, 10*time.Second)
	if len(records) != nRecords {
		t.Fatalf("expected %d records, got %d", nRecords, len(records))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c1.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatalf("commit failed: %v", err)
	}
	c1.Close()

	// Produce more records.
	moreRecords := 10
	produceNStrings(t, producer, topic, moreRecords)

	// Second consumer: should resume from committed offset and only
	// get the new records.
	c2 := newClient848(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	records = consumeN(t, c2, moreRecords, 10*time.Second)
	if len(records) != moreRecords {
		t.Fatalf("expected %d new records, got %d", moreRecords, len(records))
	}
	if records[0].Offset != int64(nRecords) {
		t.Fatalf("expected first offset %d (resuming), got %d", nRecords, records[0].Offset)
	}
}

// Test848MultipleTopics verifies assignment across multiple topics with
// different partition counts.
func Test848MultipleTopics(t *testing.T) {
	t.Parallel()
	topicA := "t848-multi-a"
	topicB := "t848-multi-b"
	group := "g848-multi"
	nRecords := 10

	c := newCluster(t, NumBrokers(1),
		SeedTopics(3, topicA),
		SeedTopics(6, topicB),
	)
	producer := newClient848(t, c)

	// Produce to both topics.
	for i := range nRecords {
		r := kgo.StringRecord("a-" + strconv.Itoa(i))
		r.Topic = topicA
		produceSync(t, producer, r)
		r2 := kgo.StringRecord("b-" + strconv.Itoa(i))
		r2.Topic = topicB
		produceSync(t, producer, r2)
	}

	consumer := newClient848(t, c,
		kgo.ConsumeTopics(topicA, topicB),
		kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)

	records := consumeN(t, consumer, nRecords*2, 10*time.Second)
	topics := make(map[string]int)
	for _, r := range records {
		topics[r.Topic]++
	}
	if topics[topicA] != nRecords {
		t.Fatalf("expected %d records from %s, got %d", nRecords, topicA, topics[topicA])
	}
	if topics[topicB] != nRecords {
		t.Fatalf("expected %d records from %s, got %d", nRecords, topicB, topics[topicB])
	}
}

// Test848TransactionalConsume verifies that transactional records are correctly
// consumed through a KIP-848 consumer group with read_committed isolation.
func Test848TransactionalConsume(t *testing.T) {
	t.Parallel()
	topic := "t848-txn"
	group := "g848-txn"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))

	// Produce 10 records in a committed transaction.
	txnClient := newClient848(t, c,
		kgo.DefaultProduceTopic(topic),
		kgo.TransactionalID("t848-txn-id"),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := txnClient.BeginTransaction(); err != nil {
		t.Fatalf("begin txn: %v", err)
	}
	for i := range 10 {
		r := kgo.StringRecord("txn-" + strconv.Itoa(i))
		r.Topic = topic
		produceSync(t, txnClient, r)
	}
	if err := txnClient.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatalf("end txn: %v", err)
	}

	// Produce 5 records in an aborted transaction.
	if err := txnClient.BeginTransaction(); err != nil {
		t.Fatalf("begin txn 2: %v", err)
	}
	for i := range 5 {
		r := kgo.StringRecord("aborted-" + strconv.Itoa(i))
		r.Topic = topic
		produceSync(t, txnClient, r)
	}
	if err := txnClient.EndTransaction(ctx, kgo.TryAbort); err != nil {
		t.Fatalf("abort txn: %v", err)
	}

	// Produce 5 more committed records.
	if err := txnClient.BeginTransaction(); err != nil {
		t.Fatalf("begin txn 3: %v", err)
	}
	for i := range 5 {
		r := kgo.StringRecord("committed2-" + strconv.Itoa(i))
		r.Topic = topic
		produceSync(t, txnClient, r)
	}
	if err := txnClient.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatalf("end txn 3: %v", err)
	}

	// Consumer with read_committed should see 15 records (10+5), not the
	// 5 aborted.
	consumer := newClient848(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)

	records := consumeN(t, consumer, 15, 10*time.Second)
	if len(records) != 15 {
		t.Fatalf("expected 15 committed records, got %d", len(records))
	}
	for _, r := range records {
		if len(r.Value) == 0 {
			continue
		}
		v := string(r.Value)
		if len(v) >= 7 && v[:7] == "aborted" {
			t.Fatalf("read_committed consumer saw aborted record: %s", v)
		}
	}
}

// Test848AddTopicSubscription verifies that adding a new topic to a
// consumer's subscription triggers a rebalance and the consumer picks
// up partitions from the newly added topic.
func Test848AddTopicSubscription(t *testing.T) {
	t.Parallel()
	topicA := "t848-addsub-a"
	topicB := "t848-addsub-b"
	group := "g848-addsub"
	nRecords := 10

	c := newCluster(t, NumBrokers(1),
		SeedTopics(1, topicA),
		SeedTopics(1, topicB),
	)
	producer := newClient848(t, c)

	// Produce to both topics.
	for i := range nRecords {
		a := kgo.StringRecord("a-" + strconv.Itoa(i))
		a.Topic = topicA
		b := kgo.StringRecord("b-" + strconv.Itoa(i))
		b.Topic = topicB
		produceSync(t, producer, a, b)
	}

	// Consumer starts subscribed to topicA only. Use fast metadata
	// refresh so AddConsumeTopics picks up the new topic quickly.
	consumer := newClient848(t, c,
		kgo.ConsumeTopics(topicA),
		kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.MetadataMinAge(50*time.Millisecond),
		kgo.MetadataMaxAge(100*time.Millisecond),
		kgo.FetchMaxWait(250*time.Millisecond),
	)
	records := consumeN(t, consumer, nRecords, 10*time.Second)
	for _, r := range records {
		if r.Topic != topicA {
			t.Fatalf("expected records from %s, got %s", topicA, r.Topic)
		}
	}

	// Add topicB to the subscription (consumer now subscribes to both).
	consumer.AddConsumeTopics(topicB)

	// Should receive records from topicB.
	records = consumeN(t, consumer, nRecords, 15*time.Second)
	topicBCount := 0
	for _, r := range records {
		if r.Topic == topicB {
			topicBCount++
		}
	}
	if topicBCount != nRecords {
		t.Fatalf("expected %d records from %s after adding subscription, got %d", nRecords, topicB, topicBCount)
	}
}

// Test848RangeAssignorContiguousBlocks verifies that when using the range
// balancer, each consumer gets a contiguous block of partitions per topic.
// Uses DescribeConsumerGroups to check the assignment directly rather than
// inferring it from consumed records.
func Test848RangeAssignorContiguousBlocks(t *testing.T) {
	t.Parallel()
	topic := "t848-range"
	group := "g848-range"
	nPartitions := 6

	c := newCluster(t, NumBrokers(1), SeedTopics(int32(nPartitions), topic))
	producer := newClient848(t, c, kgo.DefaultProduceTopic(topic))
	produceNStrings(t, producer, topic, 60)

	// Two consumers using the range balancer.
	c1 := newGroupConsumer(t, c, topic, group, kgo.Balancers(kgo.RangeBalancer()))
	c2 := newGroupConsumer(t, c, topic, group, kgo.Balancers(kgo.RangeBalancer()))

	// Wait for the group to stabilize with 2 members and verify
	// the assignment via DescribeConsumerGroups.
	dg := waitStable(t, c, group, 2)

	// Verify each member's assignment is contiguous.
	for _, m := range dg.Members {
		for topicName, ps := range m.Assignment {
			slices.Sort(ps)
			for i := 1; i < len(ps); i++ {
				if ps[i] != ps[i-1]+1 {
					t.Errorf("member %s has non-contiguous partitions for %s: %v", m.MemberID, topicName, ps)
				}
			}
		}
	}

	// Also confirm both consumers actually receive records.
	poll1FromEachClient(t, 10*time.Second, c1, c2)
}

// Test848HeartbeatValidation verifies that we reject a malformed
// ConsumerGroupHeartbeat with Kafka's error, and that a rejected heartbeat
// creates no group.
func Test848HeartbeatValidation(t *testing.T) {
	t.Parallel()

	c := newCluster(t, NumBrokers(1), SeedTopics(1, "t"), BrokerConfigs(map[string]string{"group.consumer.max.size": "1"}))
	cl := newClient848(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	for _, tc := range []struct {
		name   string
		mutate func(*kmsg.ConsumerGroupHeartbeatRequest)
		want   *kerr.Error
	}{
		{"unsupported assignor", func(r *kmsg.ConsumerGroupHeartbeatRequest) { r.ServerAssignor = new("nonexistent") }, kerr.UnsupportedAssignor},
		{"empty member id", func(r *kmsg.ConsumerGroupHeartbeatRequest) { r.MemberID = "" }, kerr.InvalidRequest},
		{"empty group id", func(r *kmsg.ConsumerGroupHeartbeatRequest) { r.Group = "" }, kerr.InvalidRequest},
		{"empty instance id", func(r *kmsg.ConsumerGroupHeartbeatRequest) { r.InstanceID = new("") }, kerr.InvalidRequest},
		{"join without rebalance timeout", func(r *kmsg.ConsumerGroupHeartbeatRequest) { r.RebalanceTimeoutMillis = -1 }, kerr.InvalidRequest},
		{"join without subscription", func(r *kmsg.ConsumerGroupHeartbeatRequest) { r.SubscribedTopicNames = nil }, kerr.InvalidRequest},
		{"join with null owned partitions", func(r *kmsg.ConsumerGroupHeartbeatRequest) { r.Topics = nil }, kerr.InvalidRequest},
		{"epoch below -2", func(r *kmsg.ConsumerGroupHeartbeatRequest) { r.MemberEpoch = -3 }, kerr.InvalidRequest},
		{"invalid regex", func(r *kmsg.ConsumerGroupHeartbeatRequest) { r.SubscribedTopicRegex = new("(") }, kerr.InvalidRegularExpression},
		{"heartbeat to a missing group", func(r *kmsg.ConsumerGroupHeartbeatRequest) { r.MemberEpoch = 3 }, kerr.GroupIDNotFound},
	} {
		req := kmsg.NewConsumerGroupHeartbeatRequest()
		req.Group = "g848-validation-" + strings.ReplaceAll(tc.name, " ", "-")
		req.MemberID = "m"
		req.MemberEpoch = 0
		req.RebalanceTimeoutMillis = 5000
		req.SubscribedTopicNames = []string{"t"}
		req.Topics = []kmsg.ConsumerGroupHeartbeatRequestTopic{}
		tc.mutate(&req)
		resp, err := req.RequestWith(ctx, cl)
		if err != nil {
			t.Fatalf("%s: request failed: %v", tc.name, err)
		}
		if err := kerr.ErrorForCode(resp.ErrorCode); !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
		if g := c.GroupInfo(req.Group); g != nil {
			t.Errorf("%s: the rejected heartbeat created group %q", tc.name, req.Group)
		}
	}

	// A transaction's commit makes an empty classic group, which a
	// rejected join leaves classic.
	stageTxnOffset(t, c, cl, "txn", "g848-staged", "t", 9)()
	req := kmsg.NewPtrConsumerGroupHeartbeatRequest()
	req.Group, req.MemberID, req.RebalanceTimeoutMillis = "g848-staged", "m", 5000
	req.SubscribedTopicRegex, req.Topics = new("("), []kmsg.ConsumerGroupHeartbeatRequestTopic{}
	faultReq(t, cl, 0, req)
	onGroup(t, c, "g848-staged", func(g *group) {
		if g.typ != "classic" {
			t.Errorf("after a rejected join, the empty group's type is %s, want classic", g.typ)
		}
	})

	// Like Kafka, a full group answers a member it does not know with
	// GROUP_MAX_SIZE_REACHED, whatever the member's epoch.
	beat := func(member string, epoch int32) int16 {
		hb := kmsg.NewPtrConsumerGroupHeartbeatRequest()
		hb.Group, hb.MemberID, hb.MemberEpoch, hb.RebalanceTimeoutMillis = "g848-full", member, epoch, 5000
		hb.SubscribedTopicNames, hb.Topics = []string{"t"}, []kmsg.ConsumerGroupHeartbeatRequestTopic{}
		return faultReq(t, cl, 0, hb).(*kmsg.ConsumerGroupHeartbeatResponse).ErrorCode
	}
	if code := beat("m", 0); code != 0 {
		t.Fatalf("join answered %v", kerr.ErrorForCode(code))
	}
	if code := beat("x", 3); code != kerr.GroupMaxSizeReached.Code {
		t.Errorf("unknown member of a full group: got %v, want GROUP_MAX_SIZE_REACHED", kerr.ErrorForCode(code))
	}
}

// TestOffsetCommitAfterLeaveClassic verifies that an admin-style OffsetCommit
// (empty memberID, generation -1) is accepted on an empty classic group after
// all members have left.
func TestOffsetCommitAfterLeaveClassic(t *testing.T) {
	t.Parallel()
	topic := "commit-after-leave"
	group := "commit-after-leave-group"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	producer := newClient848(t, c, kgo.DefaultProduceTopic(topic))
	produceNStrings(t, producer, topic, 10)

	// Classic group consumer.
	cl := newPlainClient(t, c,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
	)
	consumeN(t, cl, 10, 10*time.Second)

	// Leave the group.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cl.LeaveGroupContext(ctx); err != nil {
		t.Fatalf("leave failed: %v", err)
	}

	// Admin-style commit: empty memberID, generation -1.
	raw := newClient848(t, c)
	adm := kadm.NewClient(raw)
	offsets := kadm.Offsets{}
	offsets.Add(kadm.Offset{Topic: topic, Partition: 0, At: 10})
	_, err := adm.CommitOffsets(ctx, group, offsets)
	if err != nil {
		t.Fatalf("admin commit failed: %v", err)
	}

	// Verify committed offsets.
	o, ok := groupCommits(c, group)[topic][0]
	if !ok {
		t.Fatal("no committed offset found after commit-after-leave")
	}
	if o.Offset != 10 {
		t.Errorf("expected committed offset 10, got %d", o.Offset)
	}
}

// TestLeaveGroupNilContext verifies that LeaveGroupContext(nil), which
// returns without waiting, still sends the LeaveGroup: the member must be
// gone once Close returns, not linger until its session times out.
func TestLeaveGroupNilContext(t *testing.T) {
	t.Parallel()
	const topic, group = "leave-nil", "leave-nil-group"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	cl := newPlainClient(t, c,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
	)
	waitStable(t, c, group, 1)

	if err := cl.LeaveGroupContext(nil); err != nil {
		t.Fatalf("leave failed: %v", err)
	}
	cl.Close() // waits for the leave to finish

	if g := c.GroupInfo(group); g != nil && len(g.Members) > 0 {
		t.Fatalf("member still in the group after leaving: %+v", g.Members)
	}
}

// TestOffsetCommitAfterLeave848 verifies that an admin-style OffsetCommit
// (empty memberID, negative epoch) is accepted on an empty KIP-848 consumer
// group after the member has left.
func TestOffsetCommitAfterLeave848(t *testing.T) {
	t.Parallel()
	for _, tc := range offsetCommitVersions {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic := "commit-after-leave-848-" + tc.name
			group := "commit-after-leave-848-group-" + tc.name

			opts := append([]Opt{NumBrokers(1), SeedTopics(1, topic)}, tc.opts...)
			c := newCluster(t, opts...)
			producer := newClient848(t, c, kgo.DefaultProduceTopic(topic))
			produceNStrings(t, producer, topic, 10)

			// 848 consumer.
			consumer := newClient848(t, c,
				kgo.ConsumeTopics(topic),
				kgo.ConsumerGroup(group),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
				kgo.DisableAutoCommit(),
			)
			consumeN(t, consumer, 10, 10*time.Second)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			// Close the consumer (triggers leave via heartbeat with epoch -1).
			consumer.Close()

			// Admin-style commit: empty memberID, generation -1.
			// Set both Topic and TopicID: v9 uses Topic, v10 uses TopicID.
			ti := c.TopicInfo(topic)
			raw := newClient848(t, c)

			commitReq := kmsg.NewOffsetCommitRequest()
			commitReq.Group = group
			commitReq.Generation = -1
			rt := kmsg.NewOffsetCommitRequestTopic()
			rt.Topic = topic
			rt.TopicID = ti.TopicID
			rp := kmsg.NewOffsetCommitRequestTopicPartition()
			rp.Partition = 0
			rp.Offset = 10
			rt.Partitions = append(rt.Partitions, rp)
			commitReq.Topics = append(commitReq.Topics, rt)

			commitResp, err := commitReq.RequestWith(ctx, raw)
			if err != nil {
				t.Fatalf("commit request failed: %v", err)
			}
			for _, t2 := range commitResp.Topics {
				for _, p := range t2.Partitions {
					if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
						t.Fatalf("commit partition %d error: %v", p.Partition, err)
					}
				}
			}

			o, ok := groupCommits(c, group)[topic][0]
			if !ok {
				t.Fatal("no committed offset found after commit-after-leave")
			}
			if o.Offset != 10 {
				t.Errorf("expected committed offset 10, got %d", o.Offset)
			}

			// Also test kadm commit (auto-resolves TopicIDs from topic names via metadata).
			offsets := kadm.Offsets{}
			offsets.Add(kadm.Offset{Topic: topic, Partition: 0, At: 8, LeaderEpoch: -1})
			rs, err := kadm.NewClient(raw).CommitOffsets(ctx, group, offsets)
			if err != nil {
				t.Fatalf("kadm commit failed: %v", err)
			}
			if err := rs.Error(); err != nil {
				t.Fatalf("kadm commit response error: %v", err)
			}
			o, ok = groupCommits(c, group)[topic][0]
			if !ok {
				t.Fatal("no committed offset after kadm commit")
			}
			if o.Offset != 8 {
				t.Errorf("expected committed offset 8 after kadm commit, got %d", o.Offset)
			}
		})
	}
}

// Test848PartitionHandoffNoDuplicates verifies that when a consumer leaves,
// its partitions are reassigned to the remaining consumer without any
// partition being assigned to two consumers simultaneously.
func Test848PartitionHandoffNoDuplicates(t *testing.T) {
	t.Parallel()
	topic := "t848-handoff"
	group := "g848-handoff"
	nPartitions := 6
	nRecords := 60

	c := newCluster(t, NumBrokers(1), SeedTopics(int32(nPartitions), topic))
	producer := newClient848(t, c, kgo.DefaultProduceTopic(topic))
	produceNStrings(t, producer, topic, nRecords)

	c1 := newGroupConsumer(t, c, topic, group)
	c2 := newGroupConsumer(t, c, topic, group)

	// Wait for stable 2-member group.
	dg := waitStable(t, c, group, 2)
	if total := dg.NumAssigned(); total != nPartitions {
		t.Fatalf("expected %d total partitions, got %d", nPartitions, total)
	}

	// Verify no partition overlap.
	seen := make(map[string]string) // "topic/partition" -> memberID
	for _, m := range dg.Members {
		for topicName, ps := range m.Assignment {
			for _, p := range ps {
				key := topicName + "/" + strconv.Itoa(int(p))
				if prev, ok := seen[key]; ok {
					t.Fatalf("partition %s assigned to both %s and %s", key, prev, m.MemberID)
				}
				seen[key] = m.MemberID
			}
		}
	}

	// Close c2; c1 should pick up all partitions.
	c2.Close()
	dg = waitStable(t, c, group, 1)
	if total := dg.NumAssigned(); total != nPartitions {
		t.Fatalf("expected %d partitions after c2 leave, got %d", nPartitions, total)
	}

	// Produce more and verify c1 consumes from all partitions.
	// We poll until records from all 6 partitions are seen rather than
	// consuming a fixed count: consumeN(60) can be satisfied entirely
	// from c1's original 3 partitions (batch-1 leftovers + batch-2
	// records) without ever touching the newly-assigned partitions.
	produceNStrings(t, producer, topic, nRecords)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	partitions := make(map[int32]bool)
	for len(partitions) < nPartitions {
		fs := c1.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("timeout: records from %d/%d partitions: %v", len(partitions), nPartitions, slices.Sorted(maps.Keys(partitions)))
		}
		fs.EachRecord(func(r *kgo.Record) {
			partitions[r.Partition] = true
		})
	}
}

// Test848CooperativeRevocationDuringConsumption verifies that cooperative
// rebalancing works correctly while records are actively being consumed.
// A third consumer joining should not cause data loss or duplication.
func Test848CooperativeRevocationDuringConsumption(t *testing.T) {
	t.Parallel()
	topic := "t848-coop-consume"
	group := "g848-coop-consume"
	nPartitions := 6
	nRecords := 60

	c := newCluster(t, NumBrokers(1), SeedTopics(int32(nPartitions), topic))
	producer := newClient848(t, c, kgo.DefaultProduceTopic(topic))
	produceNStrings(t, producer, topic, nRecords)

	nocommit := kgo.DisableAutoCommit()
	c1 := newGroupConsumer(t, c, topic, group, nocommit)
	c2 := newGroupConsumer(t, c, topic, group, nocommit)

	waitStable(t, c, group, 2)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	got := 0
	for got < nRecords {
		for _, cl := range []*kgo.Client{c1, c2} {
			fs := cl.PollRecords(ctx, 100)
			fs.EachRecord(func(*kgo.Record) { got++ })
			if got >= nRecords {
				break
			}
		}
		if got < nRecords && ctx.Err() != nil {
			t.Fatalf("timeout consuming: got %d/%d", got, nRecords)
		}
	}

	if err := c1.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatalf("c1 commit: %v", err)
	}
	if err := c2.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatalf("c2 commit: %v", err)
	}

	produceNStrings(t, producer, topic, nRecords)
	c3 := newGroupConsumer(t, c, topic, group, nocommit)
	waitStable(t, c, group, 3)

	consumeCtx, consumeCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer consumeCancel()
	got = 0
	for got < nRecords {
		for _, cl := range []*kgo.Client{c1, c2, c3} {
			// Short per-poll timeout so one slow client can't
			// block polling the others for the entire deadline.
			pollCtx, pollCancel := context.WithTimeout(consumeCtx, 250*time.Millisecond)
			fs := cl.PollRecords(pollCtx, 50)
			pollCancel()
			fs.EachRecord(func(*kgo.Record) { got++ })
			if got >= nRecords {
				break
			}
		}
		if got < nRecords && consumeCtx.Err() != nil {
			t.Fatalf("timeout consuming after rebalance: got %d/%d", got, nRecords)
		}
	}
}

// Test848RebalanceTimeout verifies that the per-member rebalance timeout
// fences a member that does not complete partition revocation in time.
// Member B joins via raw kmsg so we control exactly when it heartbeats.
// After a rebalance is triggered, we send B one heartbeat (gets the
// revocation instruction and schedules the rebalance timeout), then keep
// heartbeating without releasing anything. The heartbeats must not push
// the timeout back: it fires and fences B.
func Test848RebalanceTimeout(t *testing.T) {
	t.Parallel()
	topic := "t848-rebal-timeout"
	group := "g848-rebal-timeout"
	nPartitions := 6

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(int32(nPartitions), topic),
		BrokerConfigs(map[string]string{
			// Long session timeout so it doesn't interfere.
			"group.consumer.session.timeout.ms": "30000",
		}),
	)

	// Plain client for raw requests and admin.
	raw := newPlainClient(t, c)

	// A joins via kgo (automatic heartbeating).
	a := newGroupConsumer(t, c, topic, group)
	produceNStrings(t, a, topic, 30)
	waitStable(t, c, group, 1)

	// B joins via raw heartbeat with a short rebalance timeout.
	ctx := context.Background()
	join := kmsg.NewConsumerGroupHeartbeatRequest()
	join.Group = group
	join.MemberID = "b-" + group
	join.MemberEpoch = 0
	join.RebalanceTimeoutMillis = 500
	join.ServerAssignor = new("uniform")
	join.SubscribedTopicNames = []string{topic}
	join.Topics = []kmsg.ConsumerGroupHeartbeatRequestTopic{}
	joinResp, err := join.RequestWith(ctx, raw)
	if err != nil {
		t.Fatalf("B join: %v", err)
	}
	if joinResp.ErrorCode != 0 {
		t.Fatalf("B join error: %v", kerr.ErrorForCode(joinResp.ErrorCode))
	}
	bMemberID := *joinResp.MemberID
	bEpoch := joinResp.MemberEpoch

	// Build B's current assignment from the join response.
	bAssignment := make(map[[16]byte][]int32)
	if joinResp.Assignment != nil {
		for _, at := range joinResp.Assignment.Topics {
			bAssignment[at.TopicID] = at.Partitions
		}
	}

	// Heartbeat B with its assigned partitions to confirm and stabilize.
	hb := kmsg.NewConsumerGroupHeartbeatRequest()
	hb.Group = group
	hb.MemberID = bMemberID
	hb.MemberEpoch = bEpoch
	hb.RebalanceTimeoutMillis = 500
	hb.SubscribedTopicNames = []string{topic}
	for id, parts := range bAssignment {
		tp := kmsg.NewConsumerGroupHeartbeatRequestTopic()
		tp.TopicID = id
		tp.Partitions = parts
		hb.Topics = append(hb.Topics, tp)
	}
	hbResp, err := hb.RequestWith(ctx, raw)
	if err != nil {
		t.Fatalf("B heartbeat: %v", err)
	}
	if hbResp.ErrorCode != 0 {
		t.Fatalf("B heartbeat error: %v", kerr.ErrorForCode(hbResp.ErrorCode))
	}
	if hbResp.MemberEpoch > bEpoch {
		bEpoch = hbResp.MemberEpoch
	}

	// B may need additional heartbeats to fully reconcile if the
	// epoch didn't advance on the first confirmation.
	for i := range 20 {
		if g := c.GroupInfo(group); g != nil && g.State == "Stable" && len(g.Members) == 2 {
			break
		}
		if i == 19 {
			t.Fatalf("timeout waiting for stable 2-member group: %+v", c.GroupInfo(group))
		}
		// Re-heartbeat B to nudge reconciliation.
		hb2 := kmsg.NewConsumerGroupHeartbeatRequest()
		hb2.Group = group
		hb2.MemberID = bMemberID
		hb2.MemberEpoch = bEpoch
		hb2.RebalanceTimeoutMillis = 500
		hb2.SubscribedTopicNames = []string{topic}
		for id, parts := range bAssignment {
			tp := kmsg.NewConsumerGroupHeartbeatRequestTopic()
			tp.TopicID = id
			tp.Partitions = parts
			hb2.Topics = append(hb2.Topics, tp)
		}
		resp, err := hb2.RequestWith(ctx, raw)
		if err != nil {
			t.Fatalf("B re-heartbeat: %v", err)
		}
		if resp.ErrorCode != 0 {
			t.Fatalf("B re-heartbeat error: %v", kerr.ErrorForCode(resp.ErrorCode))
		}
		if resp.MemberEpoch > bEpoch {
			bEpoch = resp.MemberEpoch
		}
		// Update bAssignment if the response includes one.
		if resp.Assignment != nil {
			bAssignment = make(map[[16]byte][]int32)
			for _, at := range resp.Assignment.Topics {
				bAssignment[at.TopicID] = at.Partitions
			}
		}
		time.Sleep(100 * time.Millisecond)
	}

	// C joins via kgo - triggers rebalance. B's target assignment
	// shrinks, so B needs to revoke partitions.
	cJoin := newGroupConsumer(t, c, topic, group)
	_ = cJoin

	// Wait for the group to leave Stable (rebalance triggered).
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := c.WaitGroupInfo(deadline, group, func(g *GroupInfo) bool {
		return g != nil && g.State != "Stable"
	}); err != nil {
		t.Fatal("timeout waiting for rebalance to start")
	}

	// Send one full heartbeat for B, reporting its current assignment.
	// The server will send B the reduced reconciled assignment and
	// schedule the rebalance timeout.
	full := kmsg.NewConsumerGroupHeartbeatRequest()
	full.Group = group
	full.MemberID = bMemberID
	full.MemberEpoch = bEpoch
	full.RebalanceTimeoutMillis = 500
	full.SubscribedTopicNames = []string{topic}
	for id, parts := range bAssignment {
		tp := kmsg.NewConsumerGroupHeartbeatRequestTopic()
		tp.TopicID = id
		tp.Partitions = parts
		full.Topics = append(full.Topics, tp)
	}
	fullResp, err := full.RequestWith(ctx, raw)
	if err != nil {
		t.Fatalf("B full heartbeat: %v", err)
	}
	if fullResp.ErrorCode != 0 {
		t.Fatalf("B full heartbeat error: %v", kerr.ErrorForCode(fullResp.ErrorCode))
	}

	// B keeps heartbeating, still reporting the partitions it was told
	// to revoke. The rebalance timeout (500ms) should fire anyway and
	// fence B, which its next heartbeat sees.
	for start := time.Now(); ; time.Sleep(100 * time.Millisecond) {
		resp, err := full.RequestWith(ctx, raw)
		if err != nil {
			t.Fatalf("B heartbeat: %v", err)
		}
		if resp.ErrorCode == kerr.UnknownMemberID.Code {
			break
		}
		if resp.ErrorCode != 0 {
			t.Fatalf("B heartbeat error: %v", kerr.ErrorForCode(resp.ErrorCode))
		}
		if time.Since(start) > 2*time.Second {
			t.Fatalf("member B (%s) is still in the group 2s after its 500ms rebalance timeout started (state=%s)", bMemberID, c.GroupInfo(group).State)
		}
	}
}

// initProducerID sends a raw InitProducerID request with the given
// parameters and returns the response.
func initProducerID(t *testing.T, cl *kgo.Client, txid string, pid int64, epoch int16, timeout int32) *kmsg.InitProducerIDResponse {
	t.Helper()
	req := kmsg.NewInitProducerIDRequest()
	req.TransactionalID = &txid
	req.TransactionTimeoutMillis = timeout
	req.ProducerID = pid
	req.ProducerEpoch = epoch
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("InitProducerID: %v", err)
	}
	return resp
}

// TestTxnInitProducerID verifies how InitProducerID answers a KIP-360
// request by its epoch, and how it matches the request's producer ID to the
// transactional ID.
func TestTxnInitProducerID(t *testing.T) {
	t.Parallel()

	c := newCluster(t, NumBrokers(1))
	cl := newPlainClient(t, c)

	// Init with a transactional ID.
	resp := initProducerID(t, cl, "txid-stale", -1, -1, 60000)
	if resp.ErrorCode != 0 {
		t.Fatalf("init: %v", kerr.ErrorForCode(resp.ErrorCode))
	}
	pid := resp.ProducerID
	epoch := resp.ProducerEpoch
	if epoch != 0 {
		t.Fatalf("expected epoch 0, got %d", epoch)
	}

	// A re-init at our epoch bumps it.
	resp2 := initProducerID(t, cl, "txid-stale", pid, epoch, 60000)
	if resp2.ErrorCode != 0 {
		t.Fatalf("bump: %v", kerr.ErrorForCode(resp2.ErrorCode))
	}
	serverEpoch := resp2.ProducerEpoch
	if serverEpoch <= epoch {
		t.Fatalf("expected bumped epoch > %d, got %d", epoch, serverEpoch)
	}

	// A retry of that re-init, as after a lost response, gets the
	// bumped epoch without another bump, and sets the new transaction
	// timeout.
	resp3 := initProducerID(t, cl, "txid-stale", pid, epoch, 30000)
	if resp3.ErrorCode != 0 {
		t.Fatalf("retry should succeed, got: %v", kerr.ErrorForCode(resp3.ErrorCode))
	}
	if resp3.ProducerEpoch != serverEpoch {
		t.Fatalf("expected epoch %d after the retry, got %d", serverEpoch, resp3.ProducerEpoch)
	}
	var timeout int32
	c.admin(func() { timeout = c.pids.byTxid["txid-stale"].txTimeout })
	if timeout != 30000 {
		t.Fatalf("expected timeout 30000 after re-init, got %d", timeout)
	}

	// The producer ID of another transactional ID is fenced:
	// PRODUCER_FENCED from v4, INVALID_PRODUCER_EPOCH below.
	if code := initProducerID(t, cl, "txid-stale-other", -1, -1, 60000).ErrorCode; code != 0 {
		t.Fatalf("init other: %v", kerr.ErrorForCode(code))
	}
	if code := initProducerID(t, cl, "txid-stale-other", pid, 0, 60000).ErrorCode; code != kerr.ProducerFenced.Code {
		t.Fatalf("another ID's producer: got %v, want PRODUCER_FENCED", kerr.ErrorForCode(code))
	}
	v := kversion.Stable()
	v.SetMaxKeyVersion(22, 3) // InitProducerID key = 22
	if code := initProducerID(t, newPlainClient(t, c, kgo.MaxVersions(v)), "txid-stale-other", pid, 0, 60000).ErrorCode; code != kerr.InvalidProducerEpoch.Code {
		t.Fatalf("another ID's producer at v3: got %v, want INVALID_PRODUCER_EPOCH", kerr.ErrorForCode(code))
	}

	// A transactional ID we do not know (here, as if it expired) gets a
	// fresh producer ID, whatever the request carries.
	resp4 := initProducerID(t, cl, "txid-stale-expired", pid, resp3.ProducerEpoch, 60000)
	if resp4.ErrorCode != 0 || resp4.ProducerID == pid || resp4.ProducerEpoch != 0 {
		t.Fatalf("unknown ID: got %v, producer ID %d epoch %d, want a fresh producer ID at epoch 0",
			kerr.ErrorForCode(resp4.ErrorCode), resp4.ProducerID, resp4.ProducerEpoch)
	}

	// A producer ID without an epoch is an invalid request.
	if code := initProducerID(t, cl, "txid-stale", pid, -1, 60000).ErrorCode; code != kerr.InvalidRequest.Code {
		t.Fatalf("producer ID without epoch: got %v, want INVALID_REQUEST", kerr.ErrorForCode(code))
	}
}

// TestTxnInitProducerIDAbortOngoing verifies that InitProducerID
// aborts an in-flight transaction before returning a new epoch.
func TestTxnInitProducerIDAbortOngoing(t *testing.T) {
	t.Parallel()
	topic := "t-init-abort"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	cl := newPlainClient(t, c)

	// Start a transactional producer and begin a transaction.
	txnCl := newPlainClient(t, c,
		kgo.DefaultProduceTopic(topic),
		kgo.TransactionalID("txid-abort-ongoing"),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := txnCl.BeginTransaction(); err != nil {
		t.Fatalf("begin: %v", err)
	}
	r := kgo.StringRecord("ongoing")
	r.Topic = topic
	produceSync(t, txnCl, r)

	// Fresh init with the SAME txid (no PID/epoch provided). The
	// server already has an ongoing transaction for this txid, so
	// it must abort the in-flight transaction before returning a
	// new PID.
	resp := initProducerID(t, cl, "txid-abort-ongoing", -1, -1, 60000)
	if resp.ErrorCode != 0 || resp.ProducerEpoch != 2 {
		t.Fatalf("reinit: got %v epoch %d, want epoch 2", kerr.ErrorForCode(resp.ErrorCode), resp.ProducerEpoch)
	}
	// The abort fences the producer, which was at epoch 0.
	c.admin(func() {
		if pw, _ := c.pids.byTxid["txid-abort-ongoing"].windows.getp(topic, 0); pw == nil || pw.epoch != 1 {
			t.Errorf("after the abort: got window %+v, want epoch 1", pw)
		}
	})

	// The original txnCl's transaction should be aborted. Consume
	// with read_committed and verify no records are visible.
	consumer := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.FetchMaxWait(250*time.Millisecond),
	)
	// Poll briefly - should get nothing since the transaction was aborted.
	pollCtx, pollCancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer pollCancel()
	fs := consumer.PollFetches(pollCtx)
	if fs.NumRecords() > 0 {
		t.Fatalf("expected 0 committed records after abort, got %d", fs.NumRecords())
	}
}

// TestTxnEpochBumpMonotonic verifies that repeated InitProducerID
// calls with the current epoch bump monotonically.
func TestTxnEpochBumpMonotonic(t *testing.T) {
	t.Parallel()

	c := newCluster(t, NumBrokers(1))
	cl := newPlainClient(t, c)

	// Init producer - epoch starts at 0.
	resp := initProducerID(t, cl, "txid-exhaust", -1, -1, 60000)
	if resp.ErrorCode != 0 {
		t.Fatalf("init: %v", kerr.ErrorForCode(resp.ErrorCode))
	}
	pid := resp.ProducerID
	epoch := resp.ProducerEpoch
	if epoch != 0 {
		t.Fatalf("expected epoch 0, got %d", epoch)
	}

	// Bump 10 times and verify monotonic increase.
	for i := range 10 {
		resp = initProducerID(t, cl, "txid-exhaust", pid, epoch, 60000)
		if resp.ErrorCode != 0 {
			t.Fatalf("bump %d at epoch %d: %v", i, epoch, kerr.ErrorForCode(resp.ErrorCode))
		}
		newEpoch := resp.ProducerEpoch
		if newEpoch != epoch+1 {
			t.Fatalf("bump %d: expected epoch %d, got %d", i, epoch+1, newEpoch)
		}
		pid = resp.ProducerID
		epoch = newEpoch
	}
	if epoch != 10 {
		t.Fatalf("expected epoch 10 after 10 bumps, got %d", epoch)
	}
}

// TestProduceDuplicateReturnsOriginalOffset verifies that when a
// duplicate idempotent batch is detected (same PID, epoch, sequence),
// the produce response returns the ORIGINAL base offset, not 0.
// This is critical for kgo's produce callback correctness.
func TestProduceDuplicateReturnsOriginalOffset(t *testing.T) {
	t.Parallel()
	topic := "t-dup-offset"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	// Pin Produce to v11 (topic names, not IDs) so our raw requests work.
	v := kversion.Stable()
	v.SetMaxKeyVersion(0, 11) // Produce key = 0
	cl := newPlainClient(t, c, kgo.MaxVersions(v))
	ctx := context.Background()

	// Produce padding records to move partition 0 past offset 0.
	producer := newPlainClient(t, c, kgo.DefaultProduceTopic(topic), kgo.MaxVersions(v))
	for range 20 {
		r := kgo.StringRecord("pad")
		r.Topic = topic
		r.Partition = 0
		produceSync(t, producer, r)
	}

	// Get an idempotent (non-txn) producer ID.
	initReq := kmsg.NewInitProducerIDRequest()
	initReq.TransactionTimeoutMillis = 0
	initReq.ProducerID = -1
	initReq.ProducerEpoch = -1
	initResp, err := initReq.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("init: %v", err)
	}
	if initResp.ErrorCode != 0 {
		t.Fatalf("init: %v", kerr.ErrorForCode(initResp.ErrorCode))
	}
	pid := initResp.ProducerID
	epoch := initResp.ProducerEpoch

	// First produce: sequence 0, should succeed.
	b1 := rawBatch(0, pid, epoch, 0, kvRecord())
	var orig kmsg.RecordBatch
	if err := orig.ReadFrom(b1); err != nil {
		t.Fatal(err)
	}
	p1 := produceRawV11(t, cl, topic, b1)
	if p1.ErrorCode != 0 {
		t.Fatalf("produce 1 error: %v", kerr.ErrorForCode(p1.ErrorCode))
	}
	origOffset := p1.BaseOffset
	if origOffset < 20 {
		t.Fatalf("expected offset >= 20 (after padding), got %d", origOffset)
	}

	// Duplicate produce: same PID, epoch, sequence 0.
	p2 := produceRawV11(t, cl, topic, rawBatch(0, pid, epoch, 0, kvRecord()))
	if p2.ErrorCode != 0 {
		t.Fatalf("dup produce error: %v", kerr.ErrorForCode(p2.ErrorCode))
	}
	if p2.BaseOffset != origOffset {
		t.Fatalf("dup produce should return original offset %d, got %d", origOffset, p2.BaseOffset)
	}
	// Like Kafka, the duplicate answers the original batch's max
	// timestamp as its LogAppendTime, even on a CreateTime topic.
	if p2.LogAppendTime != orig.MaxTimestamp {
		t.Errorf("dup produce LogAppendTime %d, want the original batch's %d", p2.LogAppendTime, orig.MaxTimestamp)
	}
}

// TestTxnConcurrentDescribeAndInit verifies that ListTransactions and
// InitProducerID can run concurrently without data races. Run with
// -race to detect.
func TestTxnConcurrentDescribeAndInit(t *testing.T) {
	t.Parallel()

	c := newCluster(t, NumBrokers(1))
	cl := newPlainClient(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				req := kmsg.NewInitProducerIDRequest()
				req.TransactionalID = new("txid-race-" + strconv.Itoa(rand.Intn(100)))
				req.TransactionTimeoutMillis = 60000
				req.ProducerID = -1
				req.ProducerEpoch = -1
				req.RequestWith(ctx, cl) //nolint:errcheck // fire-and-forget request
			}
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				req := kmsg.NewListTransactionsRequest()
				req.RequestWith(ctx, cl) //nolint:errcheck // fire-and-forget request
			}
		}()
	}
	wg.Wait()
}

// TestTxnAddOffsetsWithoutGroup verifies that AddOffsetsToTxn
// succeeds even when the consumer group does not yet exist. The
// group is created lazily when TxnOffsetCommit arrives.
func TestTxnAddOffsetsWithoutGroup(t *testing.T) {
	t.Parallel()

	c := newCluster(t, NumBrokers(1))
	cl := newPlainClient(t, c)
	ctx := context.Background()

	resp := initProducerID(t, cl, "txid-no-group", -1, -1, 60000)
	if resp.ErrorCode != 0 {
		t.Fatalf("init: %v", kerr.ErrorForCode(resp.ErrorCode))
	}
	pid := resp.ProducerID
	epoch := resp.ProducerEpoch

	// AddOffsetsToTxn for a group that does not exist yet.
	addReq := kmsg.NewAddOffsetsToTxnRequest()
	addReq.TransactionalID = "txid-no-group"
	addReq.ProducerID = pid
	addReq.ProducerEpoch = epoch
	addReq.Group = "nonexistent-group"
	addResp, err := addReq.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("add offsets: %v", err)
	}
	if addResp.ErrorCode != 0 {
		t.Fatalf("AddOffsetsToTxn should succeed for non-existent group, got: %v",
			kerr.ErrorForCode(addResp.ErrorCode))
	}

	// TxnOffsetCommit with a non-existent topic/partition should return
	// an error for that partition only: UNKNOWN_TOPIC_OR_PARTITION by
	// name below v6, UNKNOWN_TOPIC_ID from v6, where the topic is sent
	// by id and a topic that does not exist has none.
	ocReq := kmsg.NewTxnOffsetCommitRequest()
	ocReq.TransactionalID = "txid-no-group"
	ocReq.Group = "nonexistent-group"
	ocReq.ProducerID = pid
	ocReq.ProducerEpoch = epoch
	ocReq.Generation = -1
	ocT := kmsg.NewTxnOffsetCommitRequestTopic()
	ocT.Topic = "no-such-topic"
	ocP := kmsg.NewTxnOffsetCommitRequestTopicPartition()
	ocP.Partition = 99
	ocP.Offset = 0
	ocT.Partitions = append(ocT.Partitions, ocP)
	ocReq.Topics = append(ocReq.Topics, ocT)
	ocResp, err := ocReq.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("txn offset commit: %v", err)
	}
	if len(ocResp.Topics) != 1 || len(ocResp.Topics[0].Partitions) != 1 {
		t.Fatalf("expected 1 topic/1 partition in response, got %d topics", len(ocResp.Topics))
	}
	want := kerr.UnknownTopicOrPartition
	if ocResp.Version >= 6 {
		want = kerr.UnknownTopicID
	}
	if ec := ocResp.Topics[0].Partitions[0].ErrorCode; ec != want.Code {
		t.Fatalf("expected %s, got: %v", want.Message, kerr.ErrorForCode(ec))
	}

	// A v4 commit for a group the transaction does not have is refused
	// and creates no group.
	v4 := kversion.Stable()
	v4.SetMaxKeyVersion(int16(kmsg.TxnOffsetCommit), 4)
	ocReq.Group = "other-group"
	if ocResp, err = ocReq.RequestWith(ctx, newPlainClient(t, c, kgo.MaxVersions(v4))); err != nil {
		t.Fatal(err)
	}
	if ec := ocResp.Topics[0].Partitions[0].ErrorCode; ec != kerr.InvalidTxnState.Code || c.GroupInfo("other-group") != nil {
		t.Errorf("v4 commit for a group outside the transaction: got %v, group %+v; want INVALID_TXN_STATE and no group", kerr.ErrorForCode(ec), c.GroupInfo("other-group"))
	}
}

// TestTxnDescribeTransactions verifies that DescribeTransactions
// returns correct state for empty, ongoing, and completed transactions.
func TestTxnDescribeTransactions(t *testing.T) {
	t.Parallel()
	topic := "t-describe-txn"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	cl := newPlainClient(t, c)
	ctx := context.Background()

	txnID := "txid-describe"
	resp := initProducerID(t, cl, txnID, -1, -1, 60000)
	if resp.ErrorCode != 0 {
		t.Fatalf("init: %v", kerr.ErrorForCode(resp.ErrorCode))
	}
	pid := resp.ProducerID
	epoch := resp.ProducerEpoch

	// Before any transaction: state should be Empty.
	descReq := kmsg.NewDescribeTransactionsRequest()
	descReq.TransactionalIDs = []string{txnID}
	descResp, err := descReq.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("describe: %v", err)
	}
	if len(descResp.TransactionStates) != 1 {
		t.Fatalf("expected 1 state, got %d", len(descResp.TransactionStates))
	}
	st := descResp.TransactionStates[0]
	if st.ErrorCode != 0 {
		t.Fatalf("describe error: %v", kerr.ErrorForCode(st.ErrorCode))
	}
	if st.State != "Empty" {
		t.Fatalf("expected Empty state before transaction, got %q", st.State)
	}
	if st.ProducerID != pid {
		t.Fatalf("expected pid %d, got %d", pid, st.ProducerID)
	}
	if st.StartTimestamp != -1 {
		t.Fatalf("expected start -1 before transaction, got %d", st.StartTimestamp)
	}

	// Start a transaction by adding a partition.
	addReq := kmsg.NewAddPartitionsToTxnRequest()
	addReq.TransactionalID = txnID
	addReq.ProducerID = pid
	addReq.ProducerEpoch = epoch
	addT := kmsg.NewAddPartitionsToTxnRequestTopic()
	addT.Topic = topic
	addT.Partitions = []int32{0}
	addReq.Topics = append(addReq.Topics, addT)
	if _, err := addReq.RequestWith(ctx, cl); err != nil {
		t.Fatalf("add partitions: %v", err)
	}

	// A broker's batched VerifyOnly check (v4+) sees the partition in the
	// transaction.
	verify := kmsg.NewPtrAddPartitionsToTxnRequest()
	vt := kmsg.NewAddPartitionsToTxnRequestTransaction()
	vt.TransactionalID, vt.ProducerID, vt.ProducerEpoch, vt.VerifyOnly = txnID, pid, epoch, true
	vtt := kmsg.NewAddPartitionsToTxnRequestTransactionTopic()
	vtt.Topic = topic
	vtt.Partitions = []int32{0}
	vt.Topics = append(vt.Topics, vtt)
	verify.Transactions = append(verify.Transactions, vt)
	vresp, err := verify.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if len(vresp.Transactions) != 1 || len(vresp.Transactions[0].Topics) != 1 || len(vresp.Transactions[0].Topics[0].Partitions) != 1 {
		t.Fatalf("verify: unexpected response shape %+v", vresp)
	}
	if code := vresp.Transactions[0].Topics[0].Partitions[0].ErrorCode; code != 0 {
		t.Fatalf("verify: %v, want the partition in the transaction", kerr.ErrorForCode(code))
	}

	// During transaction: state should be Ongoing with the partition.
	descResp, err = descReq.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("describe during txn: %v", err)
	}
	st = descResp.TransactionStates[0]
	if st.ErrorCode != 0 {
		t.Fatalf("describe error: %v", kerr.ErrorForCode(st.ErrorCode))
	}
	if st.State != "Ongoing" {
		t.Fatalf("expected Ongoing state during transaction, got %q", st.State)
	}
	start := st.StartTimestamp
	if len(st.Topics) == 0 {
		t.Fatal("expected at least one topic in ongoing transaction")
	}
	found := false
	for _, dt := range st.Topics {
		if dt.Topic == topic {
			for _, p := range dt.Partitions {
				if p == 0 {
					found = true
				}
			}
		}
	}
	if !found {
		t.Fatalf("partition 0 of topic %s not in transaction describe", topic)
	}

	// Commit the transaction.
	endReq := kmsg.NewEndTxnRequest()
	endReq.TransactionalID = txnID
	endReq.ProducerID = pid
	endReq.ProducerEpoch = epoch
	endReq.Commit = true
	endResp, err := endReq.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("end txn: %v", err)
	}
	if endResp.ErrorCode != 0 {
		t.Fatalf("end txn error: %v", kerr.ErrorForCode(endResp.ErrorCode))
	}

	// After commit: CompleteCommit, no partitions, and the start of the
	// finished transaction.
	descResp, err = descReq.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("describe after commit: %v", err)
	}
	st = descResp.TransactionStates[0]
	if st.ErrorCode != 0 {
		t.Fatalf("describe error: %v", kerr.ErrorForCode(st.ErrorCode))
	}
	if st.State != "CompleteCommit" {
		t.Fatalf("expected CompleteCommit state after commit, got %q", st.State)
	}
	if len(st.Topics) != 0 {
		t.Fatalf("expected no topics after commit, got %d", len(st.Topics))
	}
	if st.StartTimestamp != start {
		t.Fatalf("expected start %d after commit, got %d", start, st.StartTimestamp)
	}

	// An empty transactional ID is an invalid request.
	descReq.TransactionalIDs = []string{""}
	if descResp, err = descReq.RequestWith(ctx, cl); err != nil {
		t.Fatalf("describe empty ID: %v", err)
	}
	if code := descResp.TransactionStates[0].ErrorCode; code != kerr.InvalidRequest.Code {
		t.Fatalf("describe empty ID: got %v, want INVALID_REQUEST", kerr.ErrorForCode(code))
	}
}

// TestProduceSyncUnlinger verifies that ProduceSync does not wait for the full
// linger duration before completing. With a 10s linger, ProduceSync should
// still return quickly because it unlingers partitions after enqueuing records.
func TestProduceSyncUnlinger(t *testing.T) {
	t.Parallel()
	topic := "produce-sync-unlinger"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))

	producer := newPlainClient(t, c,
		kgo.DefaultProduceTopic(topic),
		kgo.ProducerLinger(10*time.Second),
	)

	// Produce one record and flush to load topic metadata and
	// establish connections. Without this, the first ProduceSync
	// would buffer to the unknown-topic path and not benefit from
	// the unlinger optimization.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	producer.Produce(ctx, kgo.StringRecord("warmup"), nil)
	if err := producer.Flush(ctx); err != nil {
		t.Fatalf("warmup flush failed: %v", err)
	}

	start := time.Now()
	results := producer.ProduceSync(ctx, kgo.StringRecord("v1"), kgo.StringRecord("v2"), kgo.StringRecord("v3"))
	elapsed := time.Since(start)

	if err := results.FirstErr(); err != nil {
		t.Fatalf("ProduceSync failed: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(results))
	}

	// With the unlinger fix, ProduceSync should complete well within 5s
	// despite the 10s linger. Without the fix, it would block for 10s.
	if elapsed > 5*time.Second {
		t.Fatalf("ProduceSync took %v, expected well under 5s with unlinger", elapsed)
	}

	// Verify all records are consumable (warmup + 3 = 4 records total).
	consumer := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	records := consumeN(t, consumer, 4, 5*time.Second)
	if len(records) != 4 {
		t.Fatalf("expected 4 consumed records, got %d", len(records))
	}
}

// TestTxnInitProducerIDMaxTimeout verifies that InitProducerID with a
// timeout exceeding transaction.max.timeout.ms returns
// INVALID_TRANSACTION_TIMEOUT.
func TestTxnInitProducerIDMaxTimeout(t *testing.T) {
	t.Parallel()

	c := newCluster(t, NumBrokers(1), BrokerConfigs(map[string]string{
		"transaction.max.timeout.ms": "5000",
	}))
	cl := newPlainClient(t, c)

	// Timeout within limit - should succeed.
	resp := initProducerID(t, cl, "txid-timeout-ok", -1, -1, 5000)
	if resp.ErrorCode != 0 {
		t.Fatalf("expected success for timeout <= max, got: %v", kerr.ErrorForCode(resp.ErrorCode))
	}

	// Timeout exceeding limit - should fail.
	resp2 := initProducerID(t, cl, "txid-timeout-bad", -1, -1, 5001)
	if resp2.ErrorCode != kerr.InvalidTransactionTimeout.Code {
		t.Fatalf("expected INVALID_TRANSACTION_TIMEOUT for timeout > max, got: %v", kerr.ErrorForCode(resp2.ErrorCode))
	}
}

// TestProduceBatch verifies how the broker validates and
// stamps a batch: client-sent control batches and records without a key on a
// compacted topic are INVALID_RECORD, and the topic's timestamp type, not the
// client's, decides the batch's type and the LogAppendTime we answer. Like
// Kafka, we answer a corrupt batch or a failed append with no log start
// offset, and send an error message only for the records without a key.
func TestProduceBatch(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		configs        map[string]string
		attrs          int16
		rec            kmsg.Record
		mod            func([]byte) []byte // changes the sealed batch
		want           error
		wantRecErrs    int
		wantMsg        string
		wantAppendTime bool
		failWrite      bool // the append fails
		blackhole      bool // the cluster discards what it is sent
	}{
		// Attributes 0x0030 is transactional plus the control bit.
		{name: "control", attrs: 0x0030, rec: kmsg.Record{Key: []byte{0, 0, 0, 1}, Value: []byte{}}, want: kerr.InvalidRecord},
		// Bytes 26 and 60 end the last offset delta and the record
		// count, and byte 61 starts the record: four records, of which
		// the message shows three.
		{name: "keyless-compacted", configs: map[string]string{"cleanup.policy": "compact"}, rec: kmsg.Record{Value: []byte("v")}, mod: func(b []byte) []byte {
			b[26], b[60] = 3, 4
			return sealBatch(append(b, slices.Repeat(b[61:], 3)...))
		}, want: kerr.InvalidRecord, wantRecErrs: 4, wantMsg: "One or more records have been rejected due to 4 record errors in total, and only showing the first three errors at most: [RecordError(batchIndex=0, message='Compacted topic cannot accept message without key in topic partition t-produce-validate-keyless-compacted-0'), RecordError(batchIndex=1, message='Compacted topic cannot accept message without key in topic partition t-produce-validate-keyless-compacted-0'), RecordError(batchIndex=2, message='Compacted topic cannot accept message without key in topic partition t-produce-validate-keyless-compacted-0')]"},
		{name: "keyed-compacted", configs: map[string]string{"cleanup.policy": "compact,delete"}, rec: kvRecord()},
		{name: "log-append-time", configs: map[string]string{"message.timestamp.type": "LogAppendTime"}, rec: kmsg.Record{Key: []byte("k"), Value: []byte("v"), TimestampDelta: 5}, wantAppendTime: true},
		// 0x0008 is the client asking for LogAppendTime on a
		// CreateTime topic.
		{name: "client-append-time", attrs: 0x0008, rec: kvRecord()},
		{name: "crc", rec: kvRecord(), mod: func(b []byte) []byte { b[len(b)-1] ^= 1; return b }, want: kerr.CorruptMessage},
		{name: "first-offset", rec: kvRecord(), mod: func(b []byte) []byte { b[7] = 1; return b }, want: kerr.InvalidRecord},
		{name: "last-offset-delta", rec: kvRecord(), mod: func(b []byte) []byte { b[26] = 1; return sealBatch(b) }, want: kerr.InvalidRecord},
		// Bytes 26 and 60 end the last offset delta and the record
		// count: one record that claims to be two.
		{name: "record-count", rec: kvRecord(), mod: func(b []byte) []byte { b[26], b[60] = 1, 2; return sealBatch(b) }, want: kerr.InvalidRecord},
		// A blackholed cluster reads no record, so it accepts a false
		// count and a record with no key.
		{name: "record-count-blackhole", blackhole: true, rec: kvRecord(), mod: func(b []byte) []byte { b[26], b[60] = 1, 2; return sealBatch(b) }},
		{name: "keyless-compacted-blackhole", blackhole: true, configs: map[string]string{"cleanup.policy": "compact"}, rec: kmsg.Record{Value: []byte("v")}},
		// A count of -1 and a delta of -2 agree, so only the count's
		// sign refuses the batch.
		{name: "record-count-negative-blackhole", blackhole: true, rec: kvRecord(), mod: func(b []byte) []byte {
			copy(b[23:], []byte{0xff, 0xff, 0xff, 0xfe})
			copy(b[57:], []byte{0xff, 0xff, 0xff, 0xff})
			return sealBatch(b)
		}, want: kerr.InvalidRecord},
		// Bytes 23 through 26 are the last offset delta: no records, a
		// count of zero, and a delta of -1.
		{name: "record-count-zero", rec: kvRecord(), mod: func(b []byte) []byte {
			copy(b[23:], []byte{0xff, 0xff, 0xff, 0xff})
			b[60] = 0
			return sealBatch(b[:61])
		}, want: kerr.InvalidRecord},
		{name: "append-fails", rec: kvRecord(), want: kerr.KafkaStorageError, failWrite: true},
		// Byte 61 starts the record: a length varint of 63 runs past
		// the batch, and one byte more than its fields take pads it.
		{name: "record-length", configs: map[string]string{"cleanup.policy": "compact"}, rec: kvRecord(), mod: func(b []byte) []byte { b[61] = 0x7e; return sealBatch(b) }, want: kerr.InvalidRecord},
		{name: "record-padding", configs: map[string]string{"cleanup.policy": "compact"}, rec: kvRecord(), mod: func(b []byte) []byte { b[61] += 2; return sealBatch(append(b, 0)) }, want: kerr.InvalidRecord},
		{name: "empty", rec: kvRecord(), mod: func([]byte) []byte { return []byte{} }, want: kerr.InvalidRecord},
		{name: "null", rec: kvRecord(), mod: func([]byte) []byte { return nil }, want: kerr.InvalidRecord},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic := "t-produce-validate-" + tc.name
			opts := []Opt{NumBrokers(1)}
			if tc.blackhole {
				opts = append(opts, BlackholeProduce())
			}
			c := newCluster(t, opts...)
			if err := c.CreateTopic(topic, 1, tc.configs); err != nil {
				t.Fatal(err)
			}
			v := kversion.Stable()
			v.SetMaxKeyVersion(0, 11)
			cl := newPlainClient(t, c, kgo.MaxVersions(v))

			// A transactional batch needs a transactional ID.
			pid := int64(-1)
			var txid []string
			if tc.attrs&0x0010 != 0 {
				pid, txid = 1, []string{"txid-" + tc.name}
			}
			if tc.failWrite {
				c.admin(func() { c.fs.(*memFS).failNextWrite = &testError{"injected"} })
			}
			before := time.Now().UnixMilli()
			batch := rawBatch(tc.attrs, pid, 0, -1, tc.rec)
			if tc.mod != nil {
				batch = tc.mod(batch)
			}
			p := produceRawV11(t, cl, topic, batch, txid...)
			if err := kerr.ErrorForCode(p.ErrorCode); err != tc.want {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			wantStart := int64(0)
			if tc.want == kerr.CorruptMessage || tc.want == kerr.KafkaStorageError || len(batch) == 0 {
				wantStart = -1
			}
			if p.LogStartOffset != wantStart {
				t.Errorf("got log start offset %d, want %d", p.LogStartOffset, wantStart)
			}
			if len(p.ErrorRecords) != tc.wantRecErrs {
				t.Errorf("got %d record errors, want %d", len(p.ErrorRecords), tc.wantRecErrs)
			}
			var msg string
			if p.ErrorMessage != nil {
				msg = *p.ErrorMessage
			}
			if msg != tc.wantMsg {
				t.Errorf("got error message %q, want %q", msg, tc.wantMsg)
			}
			if tc.want != nil {
				return
			}
			if tc.wantAppendTime && p.LogAppendTime < before || !tc.wantAppendTime && p.LogAppendTime != -1 {
				t.Errorf("got LogAppendTime %d, want it set %v", p.LogAppendTime, tc.wantAppendTime)
			}
			if tc.blackhole {
				return // nothing is stored
			}

			// The stored batch must still pass its CRC, and carry
			// the topic's timestamp type.
			var (
				stored *partBatch
				err    error
			)
			c.admin(func() {
				pd, _ := c.data.tps.getp(topic, 0)
				stored, err = c.readBatchFull(pd, 0, &pd.segments[0].index[0])
			})
			if err != nil {
				t.Fatalf("reading the stored batch: %v", err)
			}
			if got := stored.Attributes&0x0008 != 0; got != tc.wantAppendTime {
				t.Errorf("stored batch has the LogAppendTime bit %v, want %v", got, tc.wantAppendTime)
			}
			// Compaction keeps a LogAppendTime batch's max timestamp,
			// and recomputes another batch's from the records that
			// remain.
			const delta = 30 * 24 * 60 * 60 * 1000 // 30 days, past an int32
			wantMax := stored.FirstTimestamp + delta
			if tc.wantAppendTime {
				wantMax = stored.MaxTimestamp
			}
			if got := rebuildBatch(stored, []kmsg.Record{{TimestampDelta64: delta}}).MaxTimestamp; got != wantMax {
				t.Errorf("compacted batch's max timestamp: got %d, want %d", got, wantMax)
			}
			// Every record of a LogAppendTime batch lists at the
			// batch's time.
			lo := listOffsetsReq(topic, 0)
			lo.Topics[0].Partitions[0].Timestamp = -3 // the max timestamp
			if lp := faultReq(t, cl, 0, lo).(*kmsg.ListOffsetsResponse).Topics[0].Partitions[0]; lp.Offset != 0 || lp.Timestamp != stored.MaxTimestamp {
				t.Errorf("listing the max timestamp: got offset %d at %d, want 0 at %d", lp.Offset, lp.Timestamp, stored.MaxTimestamp)
			}
		})
	}
}

// TestClientProduceBatch verifies kgo's ProduceBatch: the records go to one
// partition in one batch, the call fails as a whole when they cannot, and
// when a broker rejects the batch, the error names the rejected records by
// their position.
func TestClientProduceBatch(t *testing.T) {
	t.Parallel()
	str, key := kgo.StringRecord, kgo.KeyStringRecord
	repeat := func(n int, v string) []*kgo.Record {
		rs := make([]*kgo.Record, n)
		for i := range rs {
			rs[i] = str(v)
		}
		return rs
	}
	manual := func(p int32) *kgo.Record { return &kgo.Record{Partition: p, Value: []byte("v")} }
	manualOpts := []kgo.Opt{kgo.RecordPartitioner(kgo.ManualPartitioner())}
	var (
		counted    atomic.Int64 // choices countingPartitioner made
		stickyPart int32        // the partition of the first ProduceBatch in the sticky row
	)
	produceTwo := func(cl *kgo.Client) {
		cl.Produce(context.Background(), str("x"), nil)
		cl.Produce(context.Background(), str("y"), nil)
	}
	for _, tc := range []struct {
		name     string
		opts     []kgo.Opt
		configs  map[string]string // of topic "t", which is created before producing unless noTopic is set
		noTopic  bool              // do not create "t"; the cluster creates it when the client asks
		canceled bool              // call ProduceBatch with a canceled context
		rs       []*kgo.Record
		before   func(cl *kgo.Client) // runs before ProduceBatch
		wantErr  error
		check    func(t *testing.T, rs []*kgo.Record, err error)
	}{
		{name: "keyless records follow the key", rs: []*kgo.Record{str("a"), key("k", "b"), str("c"), key("k", "d")}},
		// A partitioner such as RoundRobinPartitioner moves on for
		// every choice.
		{name: "the partitioner chooses once", opts: []kgo.Opt{kgo.RecordPartitioner(countingPartitioner{&counted})}, rs: repeat(3, "a"), check: func(t *testing.T, _ []*kgo.Record, _ error) {
			if n := counted.Load(); n != 1 {
				t.Errorf("the partitioner chose %d times, want 1", n)
			}
		}},
		// Every ProduceBatch starts a new batch, and a sticky partitioner
		// chooses another partition for each new batch.
		{name: "a sticky partitioner chooses again", opts: []kgo.Opt{kgo.RecordPartitioner(kgo.StickyPartitioner())}, rs: repeat(2, "a"), before: func(cl *kgo.Client) {
			done := make(chan []*kgo.Record, 1)
			cl.ProduceBatch(context.Background(), repeat(2, "b"), func(rs []*kgo.Record, _ error) { done <- rs })
			stickyPart = (<-done)[0].Partition
		}, check: func(t *testing.T, rs []*kgo.Record, _ error) {
			if rs[0].Partition == stickyPart {
				t.Errorf("both batches in partition %d", stickyPart)
			}
		}},
		{name: "manual partition", opts: manualOpts, rs: []*kgo.Record{manual(1), manual(1)}, check: func(t *testing.T, rs []*kgo.Record, _ error) {
			if rs[0].Partition != 1 {
				t.Errorf("records in partition %d, want 1", rs[0].Partition)
			}
		}},
		{name: "manual partitions differ", opts: manualOpts, rs: []*kgo.Record{manual(1), manual(0)}, wantErr: errAny},
		{name: "manual partition does not exist", opts: manualOpts, rs: []*kgo.Record{manual(1), manual(9)}, wantErr: errAny},
		{name: "topics differ", rs: []*kgo.Record{str("a"), {Topic: "other", Value: []byte("b")}}, wantErr: errAny},
		{name: "too large for one batch", opts: []kgo.Opt{kgo.ProducerBatchMaxBytes(1024)}, rs: repeat(3, strings.Repeat("v", 400)), wantErr: kerr.MessageTooLarge},
		// The message set form of these records is over the limit.
		{name: "fits a record batch before the first response", opts: []kgo.Opt{kgo.ProducerBatchMaxBytes(2000)}, rs: repeat(100, "v")},
		{name: "more than MaxBufferedRecords", opts: []kgo.Opt{kgo.MaxBufferedRecords(2)}, rs: repeat(3, "a"), wantErr: kgo.ErrMaxBuffered},
		{name: "more than MaxBufferedBytes", opts: []kgo.Opt{kgo.MaxBufferedBytes(10)}, rs: repeat(3, "aaaa"), wantErr: kgo.ErrMaxBuffered},
		// Two lingering records leave one of three slots, too few for
		// the batch. While ProduceBatch waits, the client stops
		// lingering and sends the two records, which frees their slots.
		{name: "waits for buffer space", opts: []kgo.Opt{kgo.MaxBufferedRecords(3), kgo.ProducerLinger(time.Minute)}, rs: repeat(2, "a"), before: produceTwo},
		// With ManualFlushing, ProduceBatch does not wait.
		{name: "counts every record against MaxBufferedRecords", opts: []kgo.Opt{kgo.MaxBufferedRecords(3), kgo.ManualFlushing()}, rs: repeat(2, "a"), before: produceTwo, wantErr: kgo.ErrMaxBuffered},
		// With ManualFlushing, records that ProduceBatch buffered would
		// stay buffered until the Flush below.
		{name: "canceled context", opts: []kgo.Opt{kgo.ManualFlushing()}, canceled: true, rs: repeat(2, "a"), wantErr: context.Canceled},
		{name: "topic not loaded yet", noTopic: true, opts: []kgo.Opt{kgo.AllowAutoTopicCreation()}, rs: []*kgo.Record{str("a"), key("k", "b"), str("c")}},
		{name: "broker rejects some records", configs: map[string]string{"cleanup.policy": "compact"}, rs: []*kgo.Record{key("k", "a"), str("b"), key("k", "c"), str("d")}, wantErr: kerr.InvalidRecord, check: func(t *testing.T, rs []*kgo.Record, err error) {
			errs, ok := err.(interface{ Unwrap() []error })
			if !ok {
				t.Fatalf("got %T, want an error with Unwrap() []error", err)
			}
			for i, err := range errs.Unwrap() {
				rej, ok := errors.AsType[*kgo.ErrRecordRejected](err)
				named := ok && rej.RecordMessage != ""
				if want := len(rs[i].Key) == 0; named != want {
					t.Errorf("record %d: named %v, want %v (err %v)", i, named, want, err)
				}
			}
			for _, want := range []string{"record 1: ", "record 3: "} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
		}},
		{name: "no records"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := []Opt{NumBrokers(1)}
			if tc.noTopic {
				opts = append(opts, AllowAutoTopicCreation())
			}
			c := newCluster(t, opts...)
			if !tc.noTopic {
				if err := c.CreateTopic("t", 4, tc.configs); err != nil {
					t.Fatal(err)
				}
			}
			var most atomic.Int64 // the most records in one written batch
			cl := newPlainClient(t, c, append([]kgo.Opt{
				kgo.DefaultProduceTopic("t"),
				kgo.WithHooks(batchWritten(func(n int) {
					for m := most.Load(); int64(n) > m; m = most.Load() {
						if most.CompareAndSwap(m, int64(n)) {
							return
						}
					}
				})),
			}, tc.opts...)...)
			if tc.before != nil {
				tc.before(cl)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			pctx, pcancel := context.WithCancel(ctx)
			if tc.canceled {
				pcancel()
			}
			defer pcancel()
			rs := tc.rs
			var got []*kgo.Record
			done := make(chan error, 1)
			cl.ProduceBatch(pctx, rs, func(rs []*kgo.Record, err error) { got = rs; done <- err })
			if tc.canceled && cl.BufferedProduceRecords() != 0 {
				t.Error("ProduceBatch buffered records with a canceled context")
			}
			if err := cl.Flush(ctx); err != nil {
				t.Fatalf("flush: %v", err)
			}
			var err error
			select {
			case err = <-done:
			case <-ctx.Done():
				t.Fatal("the promise was not called")
			}
			if len(got) != len(rs) {
				t.Fatalf("promise got %d records, want %d", len(got), len(rs))
			}
			switch {
			case tc.wantErr == errAny && err == nil, tc.wantErr != errAny && !errors.Is(err, tc.wantErr):
				t.Fatalf("got err %v, want %v", err, tc.wantErr)
			}
			if tc.check != nil {
				tc.check(t, rs, err)
			}
			if err != nil {
				for i, r := range rs {
					if r.Offset != -1 {
						t.Errorf("failed record %d has offset %d, want -1", i, r.Offset)
					}
				}
				return
			}
			if len(rs) > 1 {
				// OnProduceBatchWritten can run after the promise.
				waitFor(t, 5*time.Second, "no written batch had all of the records", func() bool { return most.Load() >= int64(len(rs)) })
			}
			for i, r := range rs {
				if r.Partition != rs[0].Partition || r.Offset != rs[0].Offset+int64(i) {
					t.Errorf("record %d at %d/%d, want %d/%d", i, r.Partition, r.Offset, rs[0].Partition, rs[0].Offset+int64(i))
				}
				if len(r.Key) > 0 {
					if p := keyPartition(t, cl, string(r.Key)); r.Partition != p {
						t.Errorf("record %d with key %q in partition %d, want the key's partition %d", i, r.Key, r.Partition, p)
					}
				}
			}
		})
	}
}

// TestClientProduceBatchRandom produces random records to a topic that is
// loaded and to topics that are not, including a record twice, records with
// empty keys, and records for another topic. Each ProduceBatch must call the
// promise once with all of the records and leave nothing buffered, and records
// that a ProduceBatch accepts must succeed. On success with no record twice,
// the records must be in one partition at consecutive offsets. Half of the
// time, the test overwrites rs as soon as ProduceBatch returns; otherwise, rs
// must be unchanged.
func TestClientProduceBatchRandom(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(1))
	c := newCluster(t, NumBrokers(1), AllowAutoTopicCreation(), SeedTopics(4, "t"))
	cl := newPlainClient(t, c, kgo.AllowAutoTopicCreation(), kgo.MetadataMinAge(50*time.Millisecond), kgo.ProducerBatchMaxBytes(4096))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := range 200 {
		topic := "t"
		if i%2 == 1 {
			topic = "new" + strconv.Itoa(i) // not loaded yet
		}
		var dup, other bool
		rs := make([]*kgo.Record, rng.Intn(8))
		for j := range rs {
			r := &kgo.Record{Topic: topic, Value: []byte("v")}
			switch rng.Intn(10) {
			case 0:
				if j > 0 {
					r, dup = rs[rng.Intn(j)], true
				}
			case 1:
				r.Key = []byte{}
			case 2:
				r.Key = []byte(strconv.Itoa(rng.Intn(4)))
			case 3:
				r.Topic, other = "other", true
			case 4:
				r.Value = make([]byte, rng.Intn(2048))
			}
			rs[j] = r
		}
		// A ProduceBatch accepts records for one topic, with at most one
		// key, that fit in one batch.
		keys, size := make(map[string]bool), 0
		for _, r := range rs {
			if r.Key != nil {
				keys[string(r.Key)] = true
			}
			size += len(r.Value)
		}
		valid := !dup && !other && len(keys) <= 1 && size < 2048
		orig, reuse := slices.Clone(rs), rng.Intn(2) == 0
		var err error
		done := make(chan []*kgo.Record, 2)
		cl.ProduceBatch(ctx, rs, func(got []*kgo.Record, perr error) { err = perr; done <- got })
		if reuse {
			for j := range rs {
				rs[j] = kgo.StringRecord("reused")
			}
		}
		if ferr := cl.Flush(ctx); ferr != nil {
			t.Fatalf("call %d: flush: %v", i, ferr)
		}
		select {
		case got := <-done:
			if len(got) != len(orig) {
				t.Fatalf("call %d: promise got %d records, want %d", i, len(got), len(orig))
			}
		case <-ctx.Done():
			t.Fatalf("call %d: the promise was not called", i)
		}
		if n := cl.BufferedProduceRecords(); n != 0 {
			t.Fatalf("call %d: %d records still buffered", i, n)
		}
		if valid && err != nil {
			t.Fatalf("call %d: valid records failed: %v", i, err)
		}
		if !reuse && !slices.Equal(rs, orig) {
			t.Fatalf("call %d: ProduceBatch changed rs", i)
		}
		if err != nil || dup || len(orig) == 0 {
			continue
		}
		for j, r := range orig {
			if r.Partition != orig[0].Partition || r.Offset != orig[0].Offset+int64(j) {
				t.Errorf("call %d: record %d at %d/%d, want %d/%d", i, j, r.Partition, r.Offset, orig[0].Partition, orig[0].Offset+int64(j))
			}
		}
	}
}

var errAny = errors.New("any error")

// countingPartitioner sends every record to partition 0 and counts its
// choices.
type countingPartitioner struct{ n *atomic.Int64 }

func (p countingPartitioner) ForTopic(string) kgo.TopicPartitioner { return p }
func (countingPartitioner) RequiresConsistency(*kgo.Record) bool   { return false }
func (p countingPartitioner) Partition(*kgo.Record, int) int {
	p.n.Add(1)
	return 0
}

// batchWritten is a hook that receives the NumRecords of each written batch.
type batchWritten func(int)

func (f batchWritten) OnProduceBatchWritten(_ kgo.BrokerMetadata, _ string, _ int32, m kgo.ProduceBatchMetrics) {
	f(m.NumRecords)
}

// keyPartition produces a record with the given key to topic "t" and returns
// the record's partition.
func keyPartition(t *testing.T, cl *kgo.Client, key string) int32 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r, err := cl.ProduceSync(ctx, &kgo.Record{Topic: "t", Key: []byte(key)}).First()
	if err != nil {
		t.Fatal(err)
	}
	return r.Partition
}

// TestConnectionClose verifies that we close a connection as Kafka does: on
// a request key we do not know, on a request over socket.request.max.bytes,
// and on an acks=0 produce with a partition error. An acks=0 client reads no
// response, so the close is how it learns to refresh its metadata.
func TestConnectionClose(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(1), SeedTopics(1, "t"))
	produce := func(topic string, attrs int16) []byte {
		req := kmsg.NewPtrProduceRequest()
		req.Version = 9 // by name
		req.Acks = 0
		rt := kmsg.NewProduceRequestTopic()
		rt.Topic = topic
		rp := kmsg.NewProduceRequestTopicPartition()
		rp.Records = rawBatch(attrs, -1, -1, -1, kvRecord())
		rt.Partitions = append(rt.Partitions, rp)
		req.Topics = append(req.Topics, rt)
		return kmsg.NewRequestFormatter().AppendRequest(nil, req, 1)
	}
	for _, tc := range []struct {
		name      string
		frame     []byte
		wantClose bool
	}{
		// size, key 9999, version 0, correlation ID 1, null client ID
		{"unknown key", []byte{0, 0, 0, 10, 0x27, 0x0f, 0, 0, 0, 0, 0, 1, 0xff, 0xff}, true},
		{"size over socket.request.max.bytes", []byte{0xff, 0xff, 0xff, 0xff}, true},
		{"acks=0 to a missing topic", produce("missing", 0), true},
		{"acks=0 transactional without a transactional ID", produce("t", 0x0010), true},
		{"acks=0", produce("t", 0), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := net.DialTimeout("tcp", c.ListenAddrs()[0], 5*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			// We handle one request at a time per connection, so the
			// ApiVersions after the frame is answered only if the
			// frame left the connection open.
			frames := append(tc.frame, kmsg.NewRequestFormatter().AppendRequest(nil, kmsg.NewPtrApiVersionsRequest(), 2)...)
			if _, err := conn.Write(frames); err != nil {
				t.Fatal(err)
			}
			conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			_, err = conn.Read(make([]byte, 1))
			if closed := errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET); closed != tc.wantClose || !closed && err != nil {
				t.Errorf("read after the frame: %v, want the connection closed %v", err, tc.wantClose)
			}
		})
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := newPlainClient(t, c).Ping(ctx); err != nil {
		t.Fatalf("cluster stopped serving: %v", err)
	}

	// RemoveNode closes the removed broker's connections, as a broker
	// shutdown does. An answer shows the broker took this connection.
	c2 := newCluster(t, NumBrokers(2))
	conn, err := net.DialTimeout("tcp", c2.ListenAddrs()[0], 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write(kmsg.NewRequestFormatter().AppendRequest(nil, kmsg.NewPtrApiVersionsRequest(), 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Read(make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	if err := c2.RemoveNode(0); err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, conn); err != nil && !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("reading the removed broker's connection: %v, want it closed", err)
	}
}

// TestTxnNonTransactionalProduceDuringTx verifies that a
// non-transactional produce to a partition holding records of the
// producer's open transaction returns INVALID_TXN_STATE, and that one to a
// partition only added to the transaction succeeds, as Kafka checks per
// partition.
func TestTxnNonTransactionalProduceDuringTx(t *testing.T) {
	t.Parallel()
	topic, added := "t-non-txn-during-tx", "t-non-txn-during-tx-added"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic, added))
	v := kversion.Stable()
	v.SetMaxKeyVersion(0, 11)
	cl := newPlainClient(t, c, kgo.MaxVersions(v))
	ctx := context.Background()

	// Init a transactional producer.
	resp := initProducerID(t, cl, "txid-non-txn-during", -1, -1, 60000)
	if resp.ErrorCode != 0 {
		t.Fatalf("init: %v", kerr.ErrorForCode(resp.ErrorCode))
	}
	pid := resp.ProducerID
	epoch := resp.ProducerEpoch

	// Before the partition is in the transaction, a v11 transactional
	// produce is TRANSACTION_ABORTABLE, with no log start offset.
	if p := produceRawV11(t, cl, topic, rawBatch(0x0010, pid, epoch, 0, kvRecord()), "txid-non-txn-during"); p.ErrorCode != kerr.TransactionAbortable.Code || p.LogStartOffset != -1 {
		t.Fatalf("transactional produce before AddPartitionsToTxn: got %v with log start offset %d, want TRANSACTION_ABORTABLE with -1", kerr.ErrorForCode(p.ErrorCode), p.LogStartOffset)
	}
	// Below v11, it is INVALID_TXN_STATE with Kafka's message.
	v10 := kversion.Stable()
	v10.SetMaxKeyVersion(0, 10)
	if p := produceRawV11(t, newPlainClient(t, c, kgo.MaxVersions(v10)), topic, rawBatch(0x0010, pid, epoch, 0, kvRecord()), "txid-non-txn-during"); p.ErrorCode != kerr.InvalidTxnState.Code || p.ErrorMessage == nil || *p.ErrorMessage != "Partition was not added to the transaction" {
		t.Fatalf("v10 transactional produce before AddPartitionsToTxn: got %v with message %v, want INVALID_TXN_STATE with Kafka's message", kerr.ErrorForCode(p.ErrorCode), p.ErrorMessage)
	}

	// Start a transaction by adding a partition.
	addReq := kmsg.NewAddPartitionsToTxnRequest()
	addReq.TransactionalID = "txid-non-txn-during"
	addReq.ProducerID = pid
	addReq.ProducerEpoch = epoch
	addT := kmsg.NewAddPartitionsToTxnRequestTopic()
	addT.Topic = topic
	addT.Partitions = []int32{0}
	addReq.Topics = append(addReq.Topics, addT)
	addT.Topic = added
	addReq.Topics = append(addReq.Topics, addT)
	if _, err := addReq.RequestWith(ctx, cl); err != nil {
		t.Fatalf("add partitions: %v", err)
	}

	if errCode := produceRawV11(t, cl, added, rawBatch(0, pid, epoch, 0, kvRecord())).ErrorCode; errCode != 0 {
		t.Fatalf("non-txn produce to a partition with no txn records: %v", kerr.ErrorForCode(errCode))
	}
	if errCode := produceRawV11(t, cl, topic, rawBatch(0x0010, pid, epoch, 0, kvRecord()), "txid-non-txn-during").ErrorCode; errCode != 0 {
		t.Fatalf("transactional produce: %v", kerr.ErrorForCode(errCode))
	}

	// Produce a NON-transactional batch (attributes 0) using the same
	// producer ID.
	errCode := produceRawV11(t, cl, topic, rawBatch(0, pid, epoch, 1, kvRecord())).ErrorCode
	if errCode != kerr.InvalidTxnState.Code {
		t.Fatalf("expected INVALID_TXN_STATE for non-txn produce during tx, got: %v", kerr.ErrorForCode(errCode))
	}
}

// TestTxnFencedEpochProduce verifies that a transactional batch the
// coordinator rejects (a fenced epoch, a producer ID that is not the
// request's transactional ID's) is rejected before its partition is added,
// so it does not open a transaction for the producer that fenced it.
func TestTxnFencedEpochProduce(t *testing.T) {
	t.Parallel()
	const topic, txid, otherTxid = "t-txn-fenced-epoch", "txid-fenced-epoch", "txid-fenced-epoch-other"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	cl := newPlainClient(t, c)
	old := initProducerID(t, cl, txid, -1, -1, 60000)
	cur := initProducerID(t, cl, txid, -1, -1, 60000)
	other := initProducerID(t, cl, otherTxid, -1, -1, 60000)

	for _, tc := range []struct {
		name  string
		txid  *string
		pid   int64
		epoch int16
		want  int16
	}{
		{"fenced-epoch", new(txid), old.ProducerID, old.ProducerEpoch, kerr.InvalidProducerEpoch.Code},
		{"no-transactional-id", nil, cur.ProducerID, cur.ProducerEpoch, kerr.TransactionalIDAuthorizationFailed.Code},
		{"other-ids-producer", new(txid), other.ProducerID, other.ProducerEpoch, kerr.InvalidProducerIDMapping.Code},
		// An expired transactional ID: kgo recovers through
		// InitProducerID with this producer ID.
		{"unknown-producer", new(txid), cur.ProducerID ^ 1, 0, kerr.InvalidProducerIDMapping.Code},
	} {
		req := kmsg.NewPtrProduceRequest()
		req.TransactionID = tc.txid
		req.Acks = -1
		req.TimeoutMillis = 5000
		rt := kmsg.NewProduceRequestTopic()
		rt.TopicID = c.TopicInfo(topic).TopicID
		rp := kmsg.NewProduceRequestTopicPartition()
		rp.Records = rawBatch(0x0010, tc.pid, tc.epoch, 0, kvRecord())
		rt.Partitions = append(rt.Partitions, rp)
		req.Topics = append(req.Topics, rt)
		resp, err := req.RequestWith(context.Background(), cl)
		if err != nil {
			t.Fatalf("%s: produce: %v", tc.name, err)
		}
		if code := resp.Topics[0].Partitions[0].ErrorCode; code != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, kerr.ErrorForCode(code), kerr.ErrorForCode(tc.want))
		}
	}
	var open bool
	c.admin(func() { open = c.pids.byTxid[txid].inTx || c.pids.byTxid[otherTxid].inTx })
	if open {
		t.Fatal("a rejected batch opened a transaction")
	}
}

// TestTxnProduceUnknownProducerIDPre360 verifies that below KIP-360
// (InitProducerID v3, Kafka 2.5), a transactional append continuing its
// sequence into a log that has never seen the producer is rejected with
// UNKNOWN_PRODUCER_ID. At 2.5 and above the broker seeds state from any
// first sequence and the same append is accepted.
func TestProduceUnknownProducerIDPre360(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		txn     bool
		initMax int16
		want    int16
	}{
		{"txn-pre-360", true, 2, kerr.UnknownProducerID.Code},
		{"txn-post-360", true, 4, 0},
		{"idempotent-pre-360", false, 2, kerr.UnknownProducerID.Code},
		{"idempotent-post-360", false, 4, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			topic := "t-unknown-pid-" + test.name
			txid := "txid-unknown-pid-" + test.name

			v := kversion.Stable()
			v.SetMaxKeyVersion(0, 11) // Produce v11: partitions are added explicitly
			v.SetMaxKeyVersion(22, test.initMax)
			c := newCluster(t, NumBrokers(1), SeedTopics(1, topic), MaxVersions(v))
			cl := newPlainClient(t, c, kgo.MaxVersions(v))
			ctx := context.Background()

			var initResp *kmsg.InitProducerIDResponse
			var attrs int16
			if test.txn {
				initResp = initProducerID(t, cl, txid, -1, -1, 60000)
				attrs = 0x0010 // transactional
			} else {
				initReq := kmsg.NewPtrInitProducerIDRequest()
				initReq.ProducerID = -1
				initReq.ProducerEpoch = -1
				var err error
				if initResp, err = initReq.RequestWith(ctx, cl); err != nil {
					t.Fatalf("init: %v", err)
				}
			}
			if initResp.ErrorCode != 0 {
				t.Fatalf("init: %v", kerr.ErrorForCode(initResp.ErrorCode))
			}

			if test.txn {
				addReq := kmsg.NewAddPartitionsToTxnRequest()
				addReq.TransactionalID = txid
				addReq.ProducerID = initResp.ProducerID
				addReq.ProducerEpoch = initResp.ProducerEpoch
				addT := kmsg.NewAddPartitionsToTxnRequestTopic()
				addT.Topic = topic
				addT.Partitions = []int32{0}
				addReq.Topics = append(addReq.Topics, addT)
				if _, err := addReq.RequestWith(ctx, cl); err != nil {
					t.Fatalf("add partitions: %v", err)
				}
			}

			// Continue the sequence at 7 into a log that has never
			// seen this producer, as a producer whose topic was
			// deleted and recreated under it does.
			batch := rawBatch(attrs, initResp.ProducerID, initResp.ProducerEpoch, 7, kvRecord())
			if got := produceRawV11(t, cl, topic, batch, txid).ErrorCode; got != test.want {
				t.Fatalf("got %v, want %v", kerr.ErrorForCode(got), kerr.ErrorForCode(test.want))
			}
		})
	}
}

// idempotentProduceRaw sends a one record idempotent produce for the given
// producer ID, epoch, and first sequence, and returns the partition's error
// code.
func idempotentProduceRaw(t *testing.T, c *Cluster, cl *kgo.Client, topic string, pid int64, epoch int16, firstSeq int32) int16 {
	t.Helper()
	req := kmsg.NewPtrProduceRequest()
	req.Acks = -1
	req.TimeoutMillis = 5000
	rt := kmsg.NewProduceRequestTopic()
	rt.Topic = topic
	rt.TopicID = c.TopicInfo(topic).TopicID
	rp := kmsg.NewProduceRequestTopicPartition()
	rp.Partition = 0
	rp.Records = rawBatch(0, pid, epoch, firstSeq, kvRecord())
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("produce: %v", err)
	}
	return resp.Topics[0].Partitions[0].ErrorCode
}

// initIdempotentPID returns a fresh idempotent producer ID and epoch.
func initIdempotentPID(t *testing.T, cl *kgo.Client) (int64, int16) {
	t.Helper()
	req := kmsg.NewPtrInitProducerIDRequest()
	req.ProducerID = -1
	req.ProducerEpoch = -1
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("init: %v", err)
	}
	if resp.ErrorCode != 0 {
		t.Fatalf("init: %v", kerr.ErrorForCode(resp.ErrorCode))
	}
	return resp.ProducerID, resp.ProducerEpoch
}

// TestProduceNeverWrittenPartitionFirstSeq verifies KAFKA-15591. A producer
// the broker has no state for sends a nonzero first sequence. On an uncapped
// cluster, a partition whose log never held a record answers
// OUT_OF_ORDER_SEQUENCE_NUMBER. A partition that held records and was then
// emptied by DeleteRecords accepts the append. A cluster capped at 4.2 accepts
// both, since no released Kafka carries the check.
func TestProduceNeverWrittenPartitionFirstSeq(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		capped  bool // cap the cluster at 4.2, which lacks the check
		written bool // write a record and delete it back to the end first
		want    int16
	}{
		{"never-written", false, false, kerr.OutOfOrderSequenceNumber.Code},
		{"never-written-capped-4-2", true, false, 0},
		{"emptied-by-delete-records", false, true, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			topic := "t-never-written-" + test.name

			opts := []Opt{NumBrokers(1), SeedTopics(1, topic)}
			if test.capped {
				opts = append(opts, MaxVersions(kversion.V4_2_0()))
			}
			c := newCluster(t, opts...)
			cl := newPlainClient(t, c)

			if test.written {
				pid, epoch := initIdempotentPID(t, cl)
				if code := idempotentProduceRaw(t, c, cl, topic, pid, epoch, 0); code != 0 {
					t.Fatalf("seeding produce: %v", kerr.ErrorForCode(code))
				}
				// Delete every record: -1 truncates to the
				// high watermark.
				if err := c.DeleteRecords(topic, 0, -1); err != nil {
					t.Fatalf("delete records: %v", err)
				}
			}

			// Send a first sequence of 7 as a producer we have
			// no state for. A client does this when its topic
			// was deleted and recreated under it.
			pid, epoch := initIdempotentPID(t, cl)
			got := idempotentProduceRaw(t, c, cl, topic, pid, epoch, 7)
			if got != test.want {
				t.Fatalf("got %v, want %v", kerr.ErrorForCode(got), kerr.ErrorForCode(test.want))
			}
		})
	}
}

// TestProduceEpochPerPartition verifies that producer epochs are checked per
// partition, as Kafka keeps producer state per partition: after an idempotent
// producer bumps its epoch on one partition, another accepts the old epoch
// until it sees the new one. The last steps check that sequences wrap from
// math.MaxInt32 to 0.
func TestProduceEpochPerPartition(t *testing.T) {
	t.Parallel()
	const a, b = "t-epoch-per-partition-a", "t-epoch-per-partition-b"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, a, b))
	cl := newPlainClient(t, c)
	pid, epoch := initIdempotentPID(t, cl)
	otherPID, otherEpoch := initIdempotentPID(t, cl)
	for i, s := range []struct {
		topic string
		other bool // from a second producer
		epoch int16
		seq   int32
		want  int16
	}{
		{a, false, epoch, 0, 0},
		{b, false, epoch, 0, 0},
		{a, false, epoch + 1, 0, 0},
		{b, false, epoch, 1, 0},
		{a, false, epoch, 1, kerr.InvalidProducerEpoch.Code},
		{a, true, otherEpoch, math.MaxInt32 - 1, 0},
		{a, true, otherEpoch, math.MaxInt32, 0},
		{a, true, otherEpoch, 0, 0},
	} {
		p := pid
		if s.other {
			p = otherPID
		}
		if got := idempotentProduceRaw(t, c, cl, s.topic, p, s.epoch, s.seq); got != s.want {
			t.Fatalf("step %d: got %v, want %v", i, kerr.ErrorForCode(got), kerr.ErrorForCode(s.want))
		}
	}
}

// produceErrLogger records the errors a client logs. A test uses it to see
// the error code the broker answered a produce with.
type produceErrLogger struct {
	mu   sync.Mutex
	errs []error
}

func (*produceErrLogger) Level() kgo.LogLevel { return kgo.LogLevelInfo }

func (l *produceErrLogger) Log(_ kgo.LogLevel, _ string, keyvals ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i := 0; i+1 < len(keyvals); i += 2 {
		if k, _ := keyvals[i].(string); k != "err" {
			continue
		}
		if err, ok := keyvals[i+1].(error); ok {
			l.errs = append(l.errs, err)
		}
	}
}

func (l *produceErrLogger) saw(target error) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.ContainsFunc(l.errs, func(err error) bool { return errors.Is(err, target) })
}

// TestProduceRecreatedTopicFirstSeq deletes and recreates a topic under an
// idempotent client producing by name. On an uncapped cluster the broker
// answers the client's continued sequence with OUT_OF_ORDER_SEQUENCE_NUMBER.
// The client reloads its producer ID and refreshes metadata before resending;
// the refresh reports the new topic ID, so the client fails the records with
// UNKNOWN_TOPIC_ID rather than resending into the recreated topic, which
// stays empty. A cluster capped at 4.2 accepts the continued sequence: the
// client had no signal, and the three records land.
func TestProduceRecreatedTopicFirstSeq(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		capped  bool // cap the cluster at 4.2, which lacks the check
		wantOOO bool
		wantErr error
		wantEnd int64
	}{
		{"reject", false, true, kerr.UnknownTopicID, 0},
		{"capped-4-2", true, false, nil, 3},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			topic := "t-recreate-seq-" + test.name

			opts := []Opt{NumBrokers(1), SeedTopics(1, topic)}
			if test.capped {
				opts = append(opts, MaxVersions(kversion.V4_2_0()))
			}
			c := newCluster(t, opts...)

			// Produce v13 addresses topics by ID (KIP-516). The
			// client keeps the deleted topic's ID, so the broker
			// answers UNKNOWN_TOPIC_ID before it looks at any
			// sequence. Cap the client at v12. It then addresses
			// the recreated topic by name, and its sequence
			// reaches the producer state check.
			v := kversion.Stable()
			v.SetMaxKeyVersion(0, 12)
			logger := new(produceErrLogger)
			cl := newPlainClient(t, c,
				kgo.MaxVersions(v),
				// After the rejection the client waits for a
				// metadata refresh before it resends. The
				// default minimum age holds that refresh for
				// 5 seconds.
				kgo.MetadataMinAge(100*time.Millisecond),
				kgo.WithLogger(logger),
			)

			produceNStrings(t, cl, topic, 3) // sequences 0 through 2
			recreateTopic(t, c, topic)

			// Record the first sequence of every batch the client
			// sends from here on.
			var (
				seqMu sync.Mutex
				seqs  []int32
			)
			c.ControlKey(int16(kmsg.Produce), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
				c.KeepControl()
				req := kreq.(*kmsg.ProduceRequest)
				seqMu.Lock()
				defer seqMu.Unlock()
				for _, rt := range req.Topics {
					for _, rp := range rt.Partitions {
						var b kmsg.RecordBatch
						if err := b.ReadFrom(rp.Records); err == nil {
							seqs = append(seqs, b.FirstSequence)
						}
					}
				}
				return nil, nil, false
			})

			var records []*kgo.Record
			for i := range 3 {
				r := kgo.StringRecord("post-" + strconv.Itoa(i))
				r.Topic = topic
				records = append(records, r)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := cl.ProduceSync(ctx, records...).FirstErr(); !errors.Is(err, test.wantErr) {
				t.Fatalf("produce after the recreation returned %v, want %v", err, test.wantErr)
			}

			if got := logger.saw(kerr.OutOfOrderSequenceNumber); got != test.wantOOO {
				t.Errorf("saw OUT_OF_ORDER_SEQUENCE_NUMBER: got %v, want %v", got, test.wantOOO)
			}

			seqMu.Lock()
			sent := slices.Clone(seqs)
			seqMu.Unlock()
			var sawNonzero, sawRestart bool
			for _, seq := range sent {
				switch {
				case seq != 0:
					sawNonzero = true
				case sawNonzero:
					sawRestart = true
				}
			}
			if !sawNonzero {
				t.Errorf("client never continued its sequence into the recreated topic: sent %v", sent)
			}
			if sawRestart {
				t.Errorf("client restarted sequences into the recreated topic (sent %v)", sent)
			}

			adm := kadm.NewClient(cl)
			ends, err := adm.ListEndOffsets(ctx, topic)
			if err != nil {
				t.Fatalf("list end offsets: %v", err)
			}
			end, ok := ends.Lookup(topic, 0)
			if !ok || end.Err != nil {
				t.Fatalf("no end offset for %s: ok=%v err=%v", topic, ok, end.Err)
			}
			if end.Offset != test.wantEnd {
				t.Fatalf("recreated topic ends at %d, want %d", end.Offset, test.wantEnd)
			}
			if test.wantEnd == 0 {
				return
			}

			consumer := newPlainClient(t, c,
				kgo.ConsumeTopics(topic),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
				kgo.FetchMaxWait(250*time.Millisecond),
			)
			var got []string
			for _, r := range consumeN(t, consumer, 3, 10*time.Second) {
				got = append(got, string(r.Value))
			}
			want := []string{"post-0", "post-1", "post-2"}
			if !slices.Equal(got, want) {
				t.Fatalf("consumed %v, want %v", got, want)
			}
		})
	}
}

// TestClassicIncompatibleProtocolRejected verifies that a member whose
// protocols are not supported by all existing members is rejected with
// INCONSISTENT_GROUP_PROTOCOL.
func TestClassicIncompatibleProtocolRejected(t *testing.T) {
	t.Parallel()
	topic := "t-incompat-proto"
	group := "g-incompat-proto"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	cl := newPlainClient(t, c)
	ctx := context.Background()

	// Member A joins with protocols ["range"].
	joinA := kmsg.NewJoinGroupRequest()
	joinA.Group = group
	joinA.SessionTimeoutMillis = 30000
	joinA.RebalanceTimeoutMillis = 10000
	joinA.ProtocolType = "consumer"
	pRange := kmsg.NewJoinGroupRequestProtocol()
	pRange.Name = "range"
	pRange.Metadata = []byte{0, 0, 0, 0, 0, 0, 0, 0}
	joinA.Protocols = append(joinA.Protocols, pRange)
	respA, err := joinA.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("A join: %v", err)
	}
	// First join with no member ID gets MEMBER_ID_REQUIRED (v4+).
	if respA.ErrorCode != kerr.MemberIDRequired.Code {
		t.Fatalf("A join: expected MEMBER_ID_REQUIRED, got %v", kerr.ErrorForCode(respA.ErrorCode))
	}
	joinA.MemberID = respA.MemberID

	// Complete A's join.
	respA2, err := joinA.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("A rejoin: %v", err)
	}
	if respA2.ErrorCode != 0 {
		t.Fatalf("A rejoin error: %v", kerr.ErrorForCode(respA2.ErrorCode))
	}

	// Sync A so group is stable.
	syncA := kmsg.NewSyncGroupRequest()
	syncA.Group = group
	syncA.MemberID = joinA.MemberID
	syncA.Generation = respA2.Generation
	syncA.ProtocolType = kmsg.StringPtr("consumer")
	syncA.Protocol = kmsg.StringPtr("range")
	sa := kmsg.NewSyncGroupRequestGroupAssignment()
	sa.MemberID = joinA.MemberID
	sa.MemberAssignment = []byte{0, 0, 0, 0, 0, 0, 0, 0}
	syncA.GroupAssignment = append(syncA.GroupAssignment, sa)
	if _, err := syncA.RequestWith(ctx, cl); err != nil {
		t.Fatalf("A sync: %v", err)
	}

	// Member B joins with ONLY ["roundrobin"] - incompatible with A's ["range"].
	joinB := kmsg.NewJoinGroupRequest()
	joinB.Group = group
	joinB.SessionTimeoutMillis = 30000
	joinB.RebalanceTimeoutMillis = 10000
	joinB.ProtocolType = "consumer"
	pRR := kmsg.NewJoinGroupRequestProtocol()
	pRR.Name = "roundrobin"
	pRR.Metadata = []byte{0, 0, 0, 0, 0, 0, 0, 0}
	joinB.Protocols = append(joinB.Protocols, pRR)
	respB, err := joinB.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("B join: %v", err)
	}
	if respB.ErrorCode != kerr.InconsistentGroupProtocol.Code {
		t.Fatalf("expected INCONSISTENT_GROUP_PROTOCOL for incompatible member, got %v", kerr.ErrorForCode(respB.ErrorCode))
	}
}

// TestClassicPendingSyncTimeout verifies that members who receive
// JoinGroup responses but don't send SyncGroup within the rebalance
// timeout are removed and a new rebalance is triggered, also after the
// leader's sync has made the group Stable.
func TestClassicPendingSyncTimeout(t *testing.T) {
	t.Parallel()
	topic := "t-pending-sync"
	groupID := "g-pending-sync"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	cl := newPlainClient(t, c)
	ctx := context.Background()

	// waitGone waits until member is not in groupID. Members have a 30s
	// session timeout, so only the pending sync timer removes one in
	// time.
	waitGone := func(groupID, member string) {
		for start := time.Now(); ; time.Sleep(10 * time.Millisecond) {
			dg := c.GroupInfo(groupID)
			if dg == nil || !slices.ContainsFunc(dg.Members, func(m GroupMember) bool { return m.MemberID == member }) {
				return
			}
			if time.Since(start) > 5*time.Second {
				t.Fatalf("member %s is still in group %s: %+v", member, groupID, dg)
			}
		}
	}

	// Member A joins with a short rebalance timeout.
	joinA := kmsg.NewJoinGroupRequest()
	joinA.Group = groupID
	joinA.SessionTimeoutMillis = 30000
	joinA.RebalanceTimeoutMillis = 500 // short
	joinA.ProtocolType = "consumer"
	p := kmsg.NewJoinGroupRequestProtocol()
	p.Name = "range"
	p.Metadata = []byte{0, 0, 0, 0, 0, 0, 0, 0}
	joinA.Protocols = append(joinA.Protocols, p)
	respA, err := joinA.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("A join: %v", err)
	}
	if respA.ErrorCode != kerr.MemberIDRequired.Code {
		t.Fatalf("A join: expected MEMBER_ID_REQUIRED, got %v", kerr.ErrorForCode(respA.ErrorCode))
	}
	joinA.MemberID = respA.MemberID
	respA2, err := joinA.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("A rejoin: %v", err)
	}
	if respA2.ErrorCode != 0 {
		t.Fatalf("A rejoin error: %v", kerr.ErrorForCode(respA2.ErrorCode))
	}

	// Don't send SyncGroup. Wait for the pending sync timeout to fire.
	waitGone(groupID, respA2.MemberID)

	// A and B join group2, and only A, the leader, syncs.
	group2 := groupID + "-stable"
	joinReq := func(memberID string) *kmsg.JoinGroupRequest {
		req := classicJoinReq(group2, memberID)
		req.RebalanceTimeoutMillis = 500
		return req
	}
	a := faultReq(t, cl, 0, joinReq("")).(*kmsg.JoinGroupResponse)
	a = faultReq(t, cl, 0, joinReq(a.MemberID)).(*kmsg.JoinGroupResponse)
	clB := newPlainClient(t, c)
	b := faultReq(t, clB, 0, joinReq("")).(*kmsg.JoinGroupResponse)
	bJoined := make(chan *kmsg.JoinGroupResponse, 1)
	go func() {
		r, _ := joinReq(b.MemberID).RequestWith(ctx, clB)
		bJoined <- r
	}()
	for start, parked := time.Now(), false; !parked; time.Sleep(5 * time.Millisecond) {
		if time.Since(start) > 5*time.Second {
			t.Fatal("B never waited in its join")
		}
		onGroup(t, c, group2, func(g *group) { parked = g.members[b.MemberID] != nil && !g.members[b.MemberID].waitingReply.empty() })
	}
	a = faultReq(t, cl, 0, joinReq(a.MemberID)).(*kmsg.JoinGroupResponse)
	if r := <-bJoined; a.ErrorCode != 0 || r == nil || r.ErrorCode != 0 {
		t.Fatalf("rejoin of A: %v, join of B: %+v", kerr.ErrorForCode(a.ErrorCode), r)
	}
	sync := kmsg.NewPtrSyncGroupRequest()
	sync.Group, sync.MemberID, sync.Generation = group2, a.MemberID, a.Generation
	sync.ProtocolType, sync.Protocol = kmsg.StringPtr("consumer"), kmsg.StringPtr("range")
	if r := faultReq(t, cl, 0, sync).(*kmsg.SyncGroupResponse); r.ErrorCode != 0 {
		t.Fatalf("leader sync: %v", kerr.ErrorForCode(r.ErrorCode))
	}
	waitGone(group2, b.MemberID)
}

// TestClassicProtocolVoting verifies that protocol selection uses
// Kafka-style voting: each member votes for their most-preferred
// protocol that is universally supported.
func TestClassicProtocolVoting(t *testing.T) {
	t.Parallel()
	topic := "t-proto-vote"
	group := "g-proto-vote"

	c := newCluster(t, NumBrokers(1), SeedTopics(2, topic))
	ctx := context.Background()

	makeJoinReq := func(protos []string) *kmsg.JoinGroupRequest {
		req := kmsg.NewPtrJoinGroupRequest()
		req.Group = group
		req.SessionTimeoutMillis = 30000
		req.RebalanceTimeoutMillis = 250
		req.ProtocolType = "consumer"
		for _, name := range protos {
			p := kmsg.NewJoinGroupRequestProtocol()
			p.Name = name
			p.Metadata = []byte{0, 0, 0, 0, 0, 0, 0, 0}
			req.Protocols = append(req.Protocols, p)
		}
		return req
	}

	// Both members support "range" and "sticky", but in different preference order.
	// A prefers sticky, B prefers range. Both support both.
	// Result should be: sticky gets 1 vote (A), range gets 1 vote (B).
	// Kafka breaks the tie by its Java HashMap order of the votes, in
	// which sticky comes before range.
	clA := newPlainClient(t, c)
	clB := newPlainClient(t, c)

	// A joins with [sticky, range].
	joinA := makeJoinReq([]string{"sticky", "range"})
	respA, err := joinA.RequestWith(ctx, clA)
	if err != nil {
		t.Fatalf("A join: %v", err)
	}
	if respA.ErrorCode != kerr.MemberIDRequired.Code {
		t.Fatalf("A join: expected MEMBER_ID_REQUIRED, got %v", kerr.ErrorForCode(respA.ErrorCode))
	}
	joinA.MemberID = respA.MemberID

	// B joins with [range, sticky] - range is preferred.
	joinB := makeJoinReq([]string{"range", "sticky"})
	respB, err := joinB.RequestWith(ctx, clB)
	if err != nil {
		t.Fatalf("B join: %v", err)
	}
	if respB.ErrorCode != kerr.MemberIDRequired.Code {
		t.Fatalf("B join: expected MEMBER_ID_REQUIRED, got %v", kerr.ErrorForCode(respB.ErrorCode))
	}
	joinB.MemberID = respB.MemberID

	// Complete both joins concurrently (both must be in join for the
	// rebalance to complete).
	type joinResult struct {
		resp *kmsg.JoinGroupResponse
		err  error
	}
	chA := make(chan joinResult, 1)
	chB := make(chan joinResult, 1)
	go func() {
		r, e := joinA.RequestWith(ctx, clA)
		chA <- joinResult{r, e}
	}()
	go func() {
		r, e := joinB.RequestWith(ctx, clB)
		chB <- joinResult{r, e}
	}()

	rA := <-chA
	rB := <-chB
	if rA.err != nil {
		t.Fatalf("A rejoin: %v", rA.err)
	}
	if rB.err != nil {
		t.Fatalf("B rejoin: %v", rB.err)
	}
	if rA.resp.ErrorCode != 0 {
		t.Fatalf("A rejoin error: %v", kerr.ErrorForCode(rA.resp.ErrorCode))
	}
	if rB.resp.ErrorCode != 0 {
		t.Fatalf("B rejoin error: %v", kerr.ErrorForCode(rB.resp.ErrorCode))
	}

	proto := ""
	if rA.resp.Protocol != nil {
		proto = *rA.resp.Protocol
	}
	if proto != "sticky" {
		t.Fatalf("expected protocol 'sticky', got %q", proto)
	}
}

// TestClassicProtocolVoteTie verifies that a tied vote goes where Kafka's
// does: to the first tied protocol in the Java HashMap order of the votes,
// which is sticky, range, roundrobin, then cooperative-sticky.
func TestClassicProtocolVoteTie(t *testing.T) {
	t.Parallel()
	names := []string{"cooperative-sticky", "roundrobin", "range", "sticky"}
	g := &group{members: make(map[string]*groupMember), protocols: make(map[string]int)}
	for i := range names {
		// Each member supports every protocol and prefers a different one.
		m := &groupMember{memberID: strconv.Itoa(i), join: new(kmsg.JoinGroupRequest)}
		for j := range names {
			name := names[(i+j)%len(names)]
			m.join.Protocols = append(m.join.Protocols, kmsg.JoinGroupRequestProtocol{Name: name})
			g.protocols[name]++
		}
		g.members[m.memberID] = m
	}
	// One vote could land on sticky by chance; twenty in a row do not.
	for range 20 {
		if got := g.selectProtocol(); got != "sticky" {
			t.Fatalf("tied vote went to %q, want sticky", got)
		}
	}
}

// TestFetchSessionEviction verifies that when the per-broker session
// cache is full, the oldest session is evicted. The evicted client
// gets FETCH_SESSION_ID_NOT_FOUND on its next incremental fetch and
// must re-establish a session to continue consuming.
func TestFetchSessionEviction(t *testing.T) {
	t.Parallel()
	topic := "t-session-evict"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic), BrokerConfigs(map[string]string{
		"max.incremental.fetch.session.cache.slots": "3",
	}))
	v := kversion.Stable()
	v.SetMaxKeyVersion(1, 11)
	cl := newPlainClient(t, c, kgo.MaxVersions(v))
	ctx := context.Background()

	// Produce a record so fetches have data.
	r := kgo.StringRecord("evict-test")
	r.Topic = topic
	r.Partition = 0
	produceSync(t, cl, r)

	mkFetch := func(sessionID, epoch int32) *kmsg.FetchRequest {
		return fetchRequest(sessionID, epoch, topic, pp{0, 0})
	}

	// Create session A and do an incremental fetch to confirm it works.
	respA, err := mkFetch(0, 0).RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("create session A: %v", err)
	}
	sidA := respA.SessionID

	resp, err := mkFetch(sidA, 1).RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("incremental A: %v", err)
	}
	if resp.ErrorCode != 0 {
		t.Fatalf("incremental A error: %v", kerr.ErrorForCode(resp.ErrorCode))
	}

	// Fill the remaining 2 slots with sessions B and C.
	for range 2 {
		resp, err := mkFetch(0, 0).RequestWith(ctx, cl)
		if err != nil {
			t.Fatal(err)
		}
		if resp.ErrorCode != 0 {
			t.Fatalf("create session: %v", kerr.ErrorForCode(resp.ErrorCode))
		}
	}

	// Create session D - this should evict session A (oldest).
	resp, err = mkFetch(0, 0).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if resp.ErrorCode != 0 {
		t.Fatalf("create session D: %v", kerr.ErrorForCode(resp.ErrorCode))
	}

	// Session A's next incremental fetch should get FETCH_SESSION_ID_NOT_FOUND.
	resp, err = mkFetch(sidA, 2).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if resp.ErrorCode != kerr.FetchSessionIDNotFound.Code {
		t.Fatalf("expected FETCH_SESSION_ID_NOT_FOUND for evicted session, got: %v", kerr.ErrorForCode(resp.ErrorCode))
	}

	// The evicted client can re-establish a session and continue consuming.
	resp, err = mkFetch(0, 0).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if resp.ErrorCode != 0 {
		t.Fatalf("re-establish error: %v", kerr.ErrorForCode(resp.ErrorCode))
	}
	if len(resp.Topics) == 0 || len(resp.Topics[0].Partitions) == 0 {
		t.Fatal("expected data in re-established session response")
	}
	if len(resp.Topics[0].Partitions[0].RecordBatches) == 0 {
		t.Fatal("expected records in re-established session")
	}
}

// fetchRequest builds a kmsg.FetchRequest for the given topic/partitions.
func fetchRequest(sessionID, sessionEpoch int32, topic string, partitions ...struct {
	p      int32
	offset int64
},
) *kmsg.FetchRequest {
	req := kmsg.NewPtrFetchRequest()
	req.Version = 11
	req.MaxWaitMillis = 100
	req.MinBytes = 1
	req.MaxBytes = 1 << 20
	req.SessionID = sessionID
	req.SessionEpoch = sessionEpoch
	if len(partitions) > 0 {
		ft := kmsg.NewFetchRequestTopic()
		ft.Topic = topic
		for _, p := range partitions {
			fp := kmsg.NewFetchRequestTopicPartition()
			fp.Partition = p.p
			fp.FetchOffset = p.offset
			fp.PartitionMaxBytes = 1 << 20
			fp.CurrentLeaderEpoch = -1
			ft.Partitions = append(ft.Partitions, fp)
		}
		req.Topics = append(req.Topics, ft)
	}
	return req
}

type pp struct {
	p      int32
	offset int64
}

func TestIncrementalFetchOmitsUnchanged(t *testing.T) {
	t.Parallel()
	topic := "t-incr-fetch"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	v := kversion.Stable()
	v.SetMaxKeyVersion(1, 11)
	cl := newPlainClient(t, c, kgo.MaxVersions(v))
	ctx := context.Background()

	// Produce 5 records.
	produceNStrings(t, cl, topic, 5)

	// Step 1: epoch=0 fetch creates session, returns all records.
	req := fetchRequest(0, 0, topic, pp{0, 0})
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if resp.ErrorCode != 0 {
		t.Fatalf("fetch error: %v", kerr.ErrorForCode(resp.ErrorCode))
	}
	sessionID := resp.SessionID
	if sessionID == 0 {
		t.Fatal("expected non-zero session ID")
	}
	if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
		t.Fatalf("expected 1 topic with 1 partition, got %d topics", len(resp.Topics))
	}
	if len(resp.Topics[0].Partitions[0].RecordBatches) == 0 {
		t.Fatal("expected records in initial fetch")
	}

	// Step 2: epoch=1 incremental, advance offset to 5 (caught up).
	// No new data - should return 0 partitions.
	req = fetchRequest(sessionID, 1, topic, pp{0, 5})
	resp, err = req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if resp.ErrorCode != 0 {
		t.Fatalf("fetch error: %v", kerr.ErrorForCode(resp.ErrorCode))
	}
	totalPartitions := 0
	for _, rt := range resp.Topics {
		totalPartitions += len(rt.Partitions)
	}
	if totalPartitions != 0 {
		t.Fatalf("expected 0 partitions in unchanged incremental, got %d", totalPartitions)
	}

	// Step 3: Produce 5 more records.
	produceNStrings(t, cl, topic, 5)

	// Step 4: epoch=2 incremental (session has offset=5, new records at 5-9).
	// HWM changed and there are records - partition should be included.
	req = fetchRequest(sessionID, 2, topic)
	resp, err = req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if resp.ErrorCode != 0 {
		t.Fatalf("fetch error: %v", kerr.ErrorForCode(resp.ErrorCode))
	}
	if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
		t.Fatalf("expected 1 topic/1 partition, got %d topics", len(resp.Topics))
	}
	if len(resp.Topics[0].Partitions[0].RecordBatches) == 0 {
		t.Fatal("expected records in incremental after produce")
	}

	// Step 5: epoch=3 incremental, advance offset past all records.
	// Should return 0 partitions (caught up, nothing changed).
	req = fetchRequest(sessionID, 3, topic, pp{0, 10})
	resp, err = req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if resp.ErrorCode != 0 {
		t.Fatalf("fetch error: %v", kerr.ErrorForCode(resp.ErrorCode))
	}
	totalPartitions = 0
	for _, rt := range resp.Topics {
		totalPartitions += len(rt.Partitions)
	}
	if totalPartitions != 0 {
		t.Fatalf("expected 0 partitions when caught up, got %d", totalPartitions)
	}
}

func TestIncrementalFetchIncludesErrors(t *testing.T) {
	t.Parallel()
	topic := "t-incr-err"

	// Only 1 partition exists. We'll fetch p0 (exists) and p99 (does not).
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	v := kversion.Stable()
	v.SetMaxKeyVersion(1, 11)
	cl := newPlainClient(t, c, kgo.MaxVersions(v))
	ctx := context.Background()

	produceNStrings(t, cl, topic, 1)

	// Step 1: epoch=0 creates session with p0 and p99.
	// p0 returns data, p99 returns UnknownTopicOrPartition.
	req := fetchRequest(0, 0, topic, pp{0, 0}, pp{99, 0})
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	sessionID := resp.SessionID

	// Step 2: epoch=1 incremental, advance p0 offset to 1 (caught up).
	// p0 should be filtered (unchanged HWM, no records).
	// p99 should be included (error partitions always included since
	// cached HWM is set to -1 on error).
	req = fetchRequest(sessionID, 1, topic, pp{0, 1})
	resp, err = req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	var sawError bool
	var sawP0 bool
	for _, rt := range resp.Topics {
		for _, rp := range rt.Partitions {
			if rp.Partition == 99 && rp.ErrorCode != 0 {
				sawError = true
			}
			if rp.Partition == 0 {
				sawP0 = true
			}
		}
	}
	if !sawError {
		t.Fatal("expected error partition p99 in incremental response")
	}
	if sawP0 {
		t.Fatal("p0 should have been filtered from incremental response")
	}
}

func TestIncrementalFetchEndToEnd(t *testing.T) {
	t.Parallel()
	topic := "t-incr-e2e"

	c := newCluster(t, NumBrokers(1), SeedTopics(3, topic))
	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.FetchMaxWait(250*time.Millisecond),
	)

	// Produce to each partition in sequence.
	for p := range int32(3) {
		r := kgo.StringRecord("val-" + strconv.Itoa(int(p)))
		r.Topic = topic
		r.Partition = p
		produceSync(t, cl, r)
	}

	// Consume all 3 records through incremental sessions.
	records := consumeN(t, cl, 3, 10*time.Second)
	if len(records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(records))
	}

	// Verify all partitions represented.
	seen := make(map[int32]bool)
	for _, r := range records {
		seen[r.Partition] = true
	}
	for p := range int32(3) {
		if !seen[p] {
			t.Fatalf("missing record from partition %d", p)
		}
	}
}

func TestAbortedTxnIndexOverlap(t *testing.T) {
	t.Parallel()
	topic := "t-abort-idx"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	v := kversion.Stable()
	v.SetMaxKeyVersion(1, 11)
	cl := newPlainClient(t, c, kgo.MaxVersions(v))
	ctx := context.Background()

	// Produce a transactional batch, then abort. This creates records
	// at offsets 0-4 and an abort marker at offset 5.
	txnCl := newPlainClient(t, c,
		kgo.TransactionalID("abort-idx-txn"),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.MaxVersions(v),
	)
	if err := txnCl.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		r := kgo.StringRecord("txn-" + strconv.Itoa(i))
		r.Topic = topic
		r.Partition = 0
		produceSync(t, txnCl, r)
	}
	if err := txnCl.AbortBufferedRecords(ctx); err != nil {
		t.Fatal(err)
	}
	if err := txnCl.EndTransaction(ctx, kgo.TryAbort); err != nil {
		t.Fatal(err)
	}

	// Produce 5 non-txn records (offsets 6-10).
	for i := range 5 {
		r := kgo.StringRecord("plain-" + strconv.Itoa(i))
		r.Topic = topic
		r.Partition = 0
		produceSync(t, cl, r)
	}

	// Fetch from offset 3 (mid-aborted-transaction) with read_committed.
	// The aborted transaction started at offset 0, abort marker at offset 5.
	// The fetch should include this in AbortedTransactions even though
	// firstOffset (0) is before fetchOffset (3).
	req := kmsg.NewPtrFetchRequest()
	req.Version = 11
	req.MaxWaitMillis = 100
	req.MinBytes = 1
	req.MaxBytes = 1 << 20
	req.SessionEpoch = -1
	req.IsolationLevel = 1 // read_committed
	ft := kmsg.NewFetchRequestTopic()
	ft.Topic = topic
	fp := kmsg.NewFetchRequestTopicPartition()
	fp.Partition = 0
	fp.FetchOffset = 3
	fp.PartitionMaxBytes = 1 << 20
	fp.CurrentLeaderEpoch = -1
	ft.Partitions = append(ft.Partitions, fp)
	req.Topics = append(req.Topics, ft)

	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
		t.Fatalf("expected 1 topic/1 partition, got %d topics", len(resp.Topics))
	}
	rp := resp.Topics[0].Partitions[0]
	if rp.ErrorCode != 0 {
		t.Fatalf("partition error: %v", kerr.ErrorForCode(rp.ErrorCode))
	}

	// Verify AbortedTransactions includes the overlapping transaction.
	var found bool
	for _, at := range rp.AbortedTransactions {
		if at.FirstOffset == 0 {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected AbortedTransactions to include txn starting at offset 0, got %v", rp.AbortedTransactions)
	}
}

// TestCompactControlBatch verifies control batch handling: abort markers are
// removed when no data remains for the PID, commit markers are kept when the
// PID has surviving data.
func TestCompactControlBatch(t *testing.T) {
	t.Parallel()
	topic := "compact-ctrl"
	c := newCluster(t, NumBrokers(1))

	cl := newPlainClient(t, c)
	if err := c.CreateTopic(topic, 1, map[string]string{"cleanup.policy": "compact"}); err != nil {
		t.Fatal(err)
	}

	// Aborted txn - its data and control batch should be removed.
	abortCl := newPlainClient(t, c,
		kgo.TransactionalID("compact-tx-abort"),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err := abortCl.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	produceSync(t, abortCl, &kgo.Record{Topic: topic, Partition: 0, Key: []byte("aborted"), Value: []byte("gone")})
	if err := abortCl.AbortBufferedRecords(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := abortCl.EndTransaction(context.Background(), kgo.TryAbort); err != nil {
		t.Fatal(err)
	}

	// Committed txn - its data and control batch should survive.
	commitCl := newPlainClient(t, c,
		kgo.TransactionalID("compact-tx-commit"),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	if err := commitCl.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	produceSync(t, commitCl, &kgo.Record{Topic: topic, Partition: 0, Key: []byte("committed"), Value: []byte("kept")})
	if err := commitCl.EndTransaction(context.Background(), kgo.TryCommit); err != nil {
		t.Fatal(err)
	}

	// Active segment sentinel.
	produceSync(t, cl, &kgo.Record{Topic: topic, Key: []byte("sentinel"), Value: []byte("val")})

	c.Compact()

	// read_committed consumer: verifies commit control batch is intact
	// (without it, committed data would be invisible).
	consumer := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)
	records := consumeN(t, consumer, 2, 5*time.Second)
	got := make(map[string]string)
	for _, r := range records {
		got[string(r.Key)] = string(r.Value)
	}
	if got["committed"] != "kept" {
		t.Fatalf("committed txn record should survive, got: %v", got)
	}
	if got["sentinel"] != "val" {
		t.Fatalf("sentinel should survive, got: %v", got)
	}
}

// TestCompactBackgroundTicker verifies that the background compaction ticker
// runs automatically for compact topics.
func TestCompactBackgroundTicker(t *testing.T) {
	t.Parallel()
	topic := "compact-ticker"
	backoff := "50"
	c := newCluster(t, NumBrokers(1), BrokerConfigs(map[string]string{"log.cleaner.backoff.ms": backoff}))

	cl := newPlainClient(t, c)
	if err := c.CreateTopic(topic, 1, map[string]string{"cleanup.policy": "compact"}); err != nil {
		t.Fatal(err)
	}

	// Produce duplicate keys plus active segment.
	produceSync(t, cl, &kgo.Record{Topic: topic, Key: []byte("x"), Value: []byte("old")})
	produceSync(t, cl, &kgo.Record{Topic: topic, Key: []byte("x"), Value: []byte("new")})
	produceSync(t, cl, &kgo.Record{Topic: topic, Key: []byte("y"), Value: []byte("only")})

	// Wait for the ticker to fire and compact.
	time.Sleep(200 * time.Millisecond)

	consumer := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	records := consumeN(t, consumer, 2, 5*time.Second)
	got := make(map[string]string)
	for _, r := range records {
		got[string(r.Key)] = string(r.Value)
	}
	if got["x"] != "new" || got["y"] != "only" {
		t.Fatalf("expected compaction to run via ticker, got: %v", got)
	}
}

// TestStaticMemberClassicFencing verifies that a second classic group
// client with the same instanceID fences the first (the first gets
// FENCED_INSTANCE_ID).
func TestStaticMemberClassicFencing(t *testing.T) {
	t.Parallel()
	topic := "static-classic-fence"
	group := "static-classic-fence-group"
	instanceID := "fence-instance-1"

	c := newCluster(t, NumBrokers(1), SeedTopics(2, topic))
	producer := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
	produceNStrings(t, producer, topic, 20)

	// First client.
	cl1 := newPlainClient(t, c,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.InstanceID(instanceID),
	)
	consumeN(t, cl1, 20, 10*time.Second)
	waitStable(t, c, group, 1)

	// Second client with the same instanceID - should fence the first.
	newPlainClient(t, c,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.InstanceID(instanceID),
	)

	// The group should stabilize with 1 member (cl2 replaced cl1).
	dg := waitStable(t, c, group, 1)
	found := false
	for _, m := range dg.Members {
		if m.InstanceID != nil && *m.InstanceID == instanceID {
			found = true
		}
	}
	if !found {
		t.Fatalf("instanceID %q not found after fencing", instanceID)
	}
}

// TestStaticMemberLeaveByInstance verifies that a LeaveGroup naming a static
// member's instance ID removes the member from a classic or KIP-848 group,
// and fences a member ID that no longer holds the instance.
func TestStaticMemberLeaveByInstance(t *testing.T) {
	t.Parallel()
	topic := "static-classic-leave-inst"
	group := "static-classic-leave-inst-group"
	instanceID := "leave-instance-1"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	producer := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
	produceNStrings(t, producer, topic, 10)

	cl := newPlainClient(t, c,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.InstanceID(instanceID),
	)
	consumeN(t, cl, 10, 10*time.Second)

	waitStable(t, c, group, 1)

	raw := newPlainClient(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// A member ID that no longer holds the instance is fenced.
	staleReq := kmsg.NewPtrLeaveGroupRequest()
	staleReq.Group = group
	sm := kmsg.NewLeaveGroupRequestMember()
	sm.MemberID, sm.InstanceID = "stale", &instanceID
	staleReq.Members = append(staleReq.Members, sm)
	staleResp, err := staleReq.RequestWith(ctx, raw)
	if err != nil || len(staleResp.Members) != 1 || staleResp.Members[0].ErrorCode != kerr.FencedInstanceID.Code {
		t.Fatalf("leave with a stale member ID: %v %+v, want FENCED_INSTANCE_ID", err, staleResp)
	}

	// Send a raw LeaveGroup with instanceID (no memberID).
	leaveReq := kmsg.NewPtrLeaveGroupRequest()
	leaveReq.Group = group
	leaveReq.Version = 3
	lm := kmsg.NewLeaveGroupRequestMember()
	lm.InstanceID = &instanceID
	leaveReq.Members = append(leaveReq.Members, lm)
	leaveResp, err := leaveReq.RequestWith(ctx, raw)
	if err != nil {
		t.Fatalf("leave request failed: %v", err)
	}
	if leaveResp.ErrorCode != 0 {
		t.Fatalf("leave top-level error: %v", kerr.ErrorForCode(leaveResp.ErrorCode))
	}
	for _, m := range leaveResp.Members {
		if m.ErrorCode != 0 {
			t.Fatalf("leave member error: %v", kerr.ErrorForCode(m.ErrorCode))
		}
		// Kafka echoes the member ID from the request.
		if m.MemberID != "" {
			t.Fatalf("leave answered member ID %q, want the request's empty one", m.MemberID)
		}
	}

	// A KIP-848 member leaves by instance ID as well.
	leaveReq.Group = group + "-848"
	member848(ctx, t, raw, topic, leaveReq.Group, "m", &instanceID)("consumer join", 0)
	if lr := faultReq(t, raw, 0, leaveReq).(*kmsg.LeaveGroupResponse); len(lr.Members) != 1 || lr.Members[0].ErrorCode != 0 {
		t.Fatalf("leave of the consumer member by instance: %+v", lr.Members)
	}
	if g := c.GroupInfo(leaveReq.Group); g != nil && len(g.Members) != 0 {
		t.Fatalf("the consumer member is still in the group: %+v", g.Members)
	}
}

// TestClassicStaticRejoinStable verifies a restarted static member's join into
// a Stable group, as in Kafka: changed metadata under the same protocol does
// not rebalance, and before v9 the replaced leader is not named leader.
func TestClassicStaticRejoinStable(t *testing.T) {
	t.Parallel()
	const groupID = "g-static-rejoin-stable"
	c, cl, ctx := newGuardCluster(t)
	v := kversion.Stable()
	v.SetMaxKeyVersion(int16(kmsg.JoinGroup), 8)
	cl8 := newPlainClient(t, c, kgo.MaxVersions(v))

	join := classicJoinReq(groupID, "")
	join.InstanceID = kmsg.StringPtr("s")
	first, err := join.RequestWith(ctx, cl)
	if err != nil || first.ErrorCode != 0 {
		t.Fatalf("join: %v %v", err, first)
	}
	sync := kmsg.NewPtrSyncGroupRequest()
	sync.Group, sync.MemberID, sync.InstanceID, sync.Generation = groupID, first.MemberID, join.InstanceID, first.Generation
	sync.ProtocolType, sync.Protocol = kmsg.StringPtr("consumer"), kmsg.StringPtr("range")
	if _, err := sync.RequestWith(ctx, cl); err != nil {
		t.Fatalf("sync: %v", err)
	}

	join.Protocols[0].Metadata = []byte{0, 0, 0, 0, 0, 0, 0, 1}
	resp, err := join.RequestWith(ctx, cl8)
	if err != nil || resp.ErrorCode != 0 {
		t.Fatalf("rejoin: %v %v", err, resp)
	}
	if resp.Generation != first.Generation {
		t.Fatalf("the rejoin rebalanced: generation %d, want %d", resp.Generation, first.Generation)
	}
	if resp.LeaderID != first.MemberID || len(resp.Members) != 0 {
		t.Fatalf("v8 rejoin named leader %s with %d members, want the old leader %s and none", resp.LeaderID, len(resp.Members), first.MemberID)
	}
}

// TestClassicStaticMissedRejoin verifies that a static member that does not
// rejoin stays in the group, as in Kafka: the new leader gets its metadata.
func TestClassicStaticMissedRejoin(t *testing.T) {
	t.Parallel()
	const groupID = "g-static-missed-rejoin"
	_, cl, ctx := newGuardCluster(t)

	join := func(instance string) *kmsg.JoinGroupResponse {
		req := classicJoinReq(groupID, "")
		req.InstanceID = kmsg.StringPtr(instance)
		req.RebalanceTimeoutMillis = 100
		resp, err := req.RequestWith(ctx, cl)
		if err != nil || resp.ErrorCode != 0 {
			t.Fatalf("join %s: %v %v", instance, err, resp)
		}
		return resp
	}
	join("a")
	// b's join starts a rebalance that a does not rejoin.
	if resp := join("b"); len(resp.Members) != 2 {
		t.Fatalf("the leader got %d members, want 2", len(resp.Members))
	}
}

// TestClassicStaticJoinLostMember verifies that a static join whose instance
// ID maps to no live member, as after a restart that lost the member, joins at
// once as in Kafka, with no MEMBER_ID_REQUIRED.
func TestClassicStaticJoinLostMember(t *testing.T) {
	t.Parallel()
	const groupID = "g-static-join-lost-member"
	c, cl, ctx := newGuardCluster(t)

	if _, err := classicJoinReq(groupID, "").RequestWith(ctx, cl); err != nil {
		t.Fatalf("join: %v", err)
	}
	onGroup(t, c, groupID, func(g *group) { g.staticMembers["s"] = "s-lost" })
	join := classicJoinReq(groupID, "")
	join.InstanceID = kmsg.StringPtr("s")
	if resp, err := join.RequestWith(ctx, cl); err != nil || resp.ErrorCode != 0 {
		t.Fatalf("static join: %v %v", err, resp)
	}
}

// TestClassicRebalanceDeadlineKept verifies that a rebalance keeps the
// deadline set when it began, as in Kafka: a join or leave during it calls
// rebalance() again, which must not restart the timer.
func TestClassicRebalanceDeadlineKept(t *testing.T) {
	t.Parallel()
	const groupID = "g-rebalance-deadline-kept"
	c, cl, ctx := newGuardCluster(t)

	classicJoin(ctx, t, cl, "join", groupID, "")
	var first, second *time.Timer
	onGroup(t, c, groupID, func(g *group) {
		g.rebalance()
		first = g.tRebalance
		g.rebalance()
		second = g.tRebalance
	})
	if first == nil || second != first {
		t.Fatal("a second rebalance() while preparing restarted the deadline")
	}
}

// TestClassicStaticReplaceParkedSync verifies that a static member whose
// SyncGroup is parked outlives its session timer, as in Kafka, and that
// replacing it keeps the count of members waiting in join right: the
// rebalance the replacement starts completes as soon as the other member
// rejoins, not at the rebalance timeout.
func TestClassicStaticReplaceParkedSync(t *testing.T) {
	t.Parallel()
	const groupID = "g-static-replace-parked-sync"
	c, cl, ctx := newGuardCluster(t)

	// Each parked request needs its own client: we answer one request at
	// a time per connection. A failed request sends nil.
	async := func(req kmsg.Request) <-chan kmsg.Response {
		ch := make(chan kmsg.Response, 1)
		cl := newPlainClient(t, c)
		go func() {
			resp, _ := cl.Request(ctx, req)
			ch <- resp
		}()
		return ch
	}
	waitGroup := func(cond func(g *group) bool) {
		t.Helper()
		waitFor(t, 5*time.Second, "the group never reached the state", func() (done bool) {
			onGroup(t, c, groupID, func(g *group) { done = cond(g) })
			return done
		})
	}
	static := classicJoinReq(groupID, "")
	static.InstanceID = kmsg.StringPtr("s")

	leader := classicJoin(ctx, t, cl, "leader join", groupID, "").MemberID
	joined := async(static)
	waitGroup(func(g *group) bool { return len(g.members) == 2 })
	classicJoin(ctx, t, cl, "leader rejoin", groupID, leader)
	s, ok := (<-joined).(*kmsg.JoinGroupResponse)
	if !ok {
		t.Fatal("static join failed")
	}

	sync := kmsg.NewPtrSyncGroupRequest()
	sync.Group, sync.MemberID, sync.InstanceID, sync.Generation = groupID, s.MemberID, static.InstanceID, s.Generation
	sync.ProtocolType, sync.Protocol = kmsg.StringPtr("consumer"), kmsg.StringPtr("range")
	synced := async(sync)
	waitGroup(func(g *group) bool { return !g.members[s.MemberID].waitingReply.empty() })
	var expired bool
	onGroup(t, c, groupID, func(g *group) {
		g.expireSession(g.members[s.MemberID])
		expired = g.members[s.MemberID] == nil
	})
	if expired {
		t.Fatal("the session timer removed a member waiting in SyncGroup")
	}
	async(static)
	if r, _ := (<-synced).(*kmsg.SyncGroupResponse); r == nil || r.ErrorCode != kerr.FencedInstanceID.Code {
		t.Fatalf("parked sync got %v, want FENCED_INSTANCE_ID", r)
	}

	rctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	classicJoin(rctx, t, cl, "leader rejoin after the replacement", groupID, leader)
}

// TestClassicGroupRequests verifies answers to classic group requests that
// match Kafka and that no client flow above reaches.
func TestClassicGroupRequests(t *testing.T) {
	t.Parallel()
	const topic = "t"

	// commitReq is a simple commit of offset 3 for partition 0.
	commitReq := func(c *Cluster, group string) *kmsg.OffsetCommitRequest {
		req := kmsg.NewPtrOffsetCommitRequest()
		req.Group, req.Generation = group, -1
		rt := kmsg.NewOffsetCommitRequestTopic()
		rt.Topic, rt.TopicID = topic, c.TopicInfo(topic).TopicID
		rp := kmsg.NewOffsetCommitRequestTopicPartition()
		rp.Offset = 3
		rt.Partitions = append(rt.Partitions, rp)
		req.Topics = append(req.Topics, rt)
		return req
	}
	syncReq := func(memberID string, gen int32) *kmsg.SyncGroupRequest {
		sync := kmsg.NewPtrSyncGroupRequest()
		sync.Group, sync.MemberID, sync.Generation = "g", memberID, gen
		sync.ProtocolType, sync.Protocol = kmsg.StringPtr("consumer"), kmsg.StringPtr("range")
		return sync
	}

	for _, tc := range []struct {
		name string
		run  func(ctx context.Context, t *testing.T, c *Cluster, cl *kgo.Client)
	}{
		{"a member of a missing group is unknown", func(_ context.Context, t *testing.T, _ *Cluster, cl *kgo.Client) {
			hb := kmsg.NewPtrHeartbeatRequest()
			hb.Group = "missing"
			sync := syncReq("m", 0)
			sync.Group = "missing"
			leave := kmsg.NewPtrLeaveGroupRequest()
			leave.Group = "missing"
			leave.Members = []kmsg.LeaveGroupRequestMember{{MemberID: "m"}}
			hr := faultReq(t, cl, 0, hb).(*kmsg.HeartbeatResponse)
			sr := faultReq(t, cl, 0, sync).(*kmsg.SyncGroupResponse)
			lr := faultReq(t, cl, 0, leave).(*kmsg.LeaveGroupResponse)
			unknown := kerr.UnknownMemberID.Code
			if hr.ErrorCode != unknown || sr.ErrorCode != unknown || lr.ErrorCode != 0 || len(lr.Members) != 1 || lr.Members[0].ErrorCode != unknown {
				t.Fatalf("heartbeat %d, sync %d, leave %d %+v: want UNKNOWN_MEMBER_ID, per member for the leave", hr.ErrorCode, sr.ErrorCode, lr.ErrorCode, lr.Members)
			}
			fetch := kmsg.NewPtrOffsetFetchRequest()
			fetch.Groups = []kmsg.OffsetFetchRequestGroup{{Group: "missing", MemberEpoch: -1}}
			if fg := faultReq(t, cl, 0, fetch).(*kmsg.OffsetFetchResponse).Groups[0]; fg.ErrorCode != 0 || len(fg.Topics) != 0 {
				t.Fatalf("fetching the offsets of a missing group: %+v, want none and no error", fg)
			}
			// From v5, a sync must name the protocol type and protocol.
			sync.ProtocolType = nil
			if sr := faultReq(t, cl, 0, sync).(*kmsg.SyncGroupResponse); sr.ErrorCode != kerr.InconsistentGroupProtocol.Code {
				t.Fatalf("sync without a protocol type: %v, want INCONSISTENT_GROUP_PROTOCOL", kerr.ErrorForCode(sr.ErrorCode))
			}
		}},

		{"a classic join takes over an empty consumer group", func(ctx context.Context, t *testing.T, c *Cluster, cl *kgo.Client) {
			hb := member848(ctx, t, cl, topic, "g", "m", nil)
			hb("consumer join", 0)
			if r := faultReq(t, cl, 0, classicJoinReq("g", "")).(*kmsg.JoinGroupResponse); r.ErrorCode != kerr.InconsistentGroupProtocol.Code {
				t.Fatalf("classic join beside a consumer member: %v, want INCONSISTENT_GROUP_PROTOCOL", kerr.ErrorForCode(r.ErrorCode))
			}
			hb("consumer leave", -1)
			faultReq(t, cl, 0, commitReq(c, "g"))
			classicJoin(ctx, t, cl, "classic join", "g", "")
			onGroup(t, c, "g", func(g *group) {
				if g.typ != "classic" || !g.commits.checkp(topic, 0) {
					t.Errorf("after the classic join: type %s, commits %v; want classic with the offset kept", g.typ, g.commits)
				}
			})
		}},

		{"a refused first join", func(_ context.Context, t *testing.T, c *Cluster, cl *kgo.Client) {
			// Like Kafka, a new member's refused join keeps the
			// group it created, and a join naming a member creates
			// no group.
			join := classicJoinReq("fresh", "")
			join.Protocols = nil
			if r := faultReq(t, cl, 0, join).(*kmsg.JoinGroupResponse); r.ErrorCode != kerr.InconsistentGroupProtocol.Code || c.GroupInfo("fresh") == nil {
				t.Errorf("join without protocols to a new group: %v, group %+v; want INCONSISTENT_GROUP_PROTOCOL and an empty group", kerr.ErrorForCode(r.ErrorCode), c.GroupInfo("fresh"))
			}
			join = classicJoinReq("missing", "m")
			join.Protocols = nil
			if r := faultReq(t, cl, 0, join).(*kmsg.JoinGroupResponse); r.ErrorCode != kerr.UnknownMemberID.Code || r.MemberID != "m" || c.GroupInfo("missing") != nil {
				t.Errorf("join naming member m to a missing group: %v for %q, group %+v; want UNKNOWN_MEMBER_ID for m and no group", kerr.ErrorForCode(r.ErrorCode), r.MemberID, c.GroupInfo("missing"))
			}
		}},

		{"protocols in an empty group", func(ctx context.Context, t *testing.T, c *Cluster, cl *kgo.Client) {
			m := classicJoin(ctx, t, cl, "join", "g", "")
			leave := kmsg.NewPtrLeaveGroupRequest()
			leave.Group = "g"
			leave.Members = []kmsg.LeaveGroupRequestMember{{MemberID: m.MemberID}}
			faultReq(t, cl, 0, leave)
			join := classicJoinReq("g", "")
			join.ProtocolType = "connect"
			if r := faultReq(t, cl, 0, join).(*kmsg.JoinGroupResponse); r.ErrorCode != kerr.MemberIDRequired.Code {
				t.Fatalf("join of a new protocol type into the empty group: %v, want MEMBER_ID_REQUIRED", kerr.ErrorForCode(r.ErrorCode))
			}

			// A group restored from disk has a protocol type and no
			// protocols. A join with none must be refused before
			// protocol selection.
			faultReq(t, cl, 0, commitReq(c, "restored"))
			onGroup(t, c, "restored", func(g *group) { g.protocolType = "consumer" })
			join = classicJoinReq("restored", "")
			join.Protocols = nil
			for range 2 { // the second join names the member ID from the first
				r := faultReq(t, cl, 0, join).(*kmsg.JoinGroupResponse)
				if r.ErrorCode == kerr.InconsistentGroupProtocol.Code {
					return
				}
				join.MemberID = r.MemberID
			}
			t.Fatal("a join with no protocols was not refused")
		}},

		{"a parked join or sync that its member replaces is answered", func(ctx context.Context, t *testing.T, c *Cluster, cl *kgo.Client) {
			// Each parked request needs its own client: we answer
			// one request at a time per connection. The client must
			// not retry NOT_COORDINATOR.
			async := func(req kmsg.Request) <-chan kmsg.Response {
				ch := make(chan kmsg.Response, 1)
				acl := newPlainClient(t, c)
				go func() {
					resp, _ := acl.Broker(0).Request(ctx, req)
					ch <- resp
				}()
				return ch
			}
			parked := func(id string) {
				for done := false; !done; time.Sleep(5 * time.Millisecond) {
					if ctx.Err() != nil {
						t.Fatalf("member %s never parked", id)
					}
					onGroup(t, c, "g", func(g *group) { done = g.members[id] != nil && !g.members[id].waitingReply.empty() })
				}
			}
			a := classicJoin(ctx, t, cl, "a join", "g", "")
			b := faultReq(t, cl, 0, classicJoinReq("g", "")).(*kmsg.JoinGroupResponse).MemberID
			first := async(classicJoinReq("g", b))
			parked(b)
			second := async(classicJoinReq("g", b))
			if r, _ := (<-first).(*kmsg.JoinGroupResponse); r == nil || r.ErrorCode != kerr.NotCoordinator.Code {
				t.Fatalf("replaced join got %v, want NOT_COORDINATOR", r)
			}
			a = classicJoin(ctx, t, cl, "a rejoin", "g", a.MemberID)
			if r, _ := (<-second).(*kmsg.JoinGroupResponse); r == nil || r.ErrorCode != 0 {
				t.Fatalf("replacing join got %v", r)
			}

			first = async(syncReq(b, a.Generation))
			parked(b)
			second = async(syncReq(b, a.Generation))
			if r, _ := (<-first).(*kmsg.SyncGroupResponse); r == nil || r.ErrorCode != kerr.NotCoordinator.Code {
				t.Fatalf("replaced sync got %v, want NOT_COORDINATOR", r)
			}
			faultReq(t, cl, 0, syncReq(a.MemberID, a.Generation))
			if r, _ := (<-second).(*kmsg.SyncGroupResponse); r == nil || r.ErrorCode != 0 {
				t.Fatalf("replacing sync got %v", r)
			}
		}},

		{"DescribeGroups during a rebalance", func(ctx context.Context, t *testing.T, c *Cluster, cl *kgo.Client) {
			a := classicJoin(ctx, t, cl, "join", "g", "")
			sync := syncReq(a.MemberID, a.Generation)
			sync.GroupAssignment = []kmsg.SyncGroupRequestGroupAssignment{{MemberID: a.MemberID, MemberAssignment: []byte{1}}}
			faultReq(t, cl, 0, sync)
			onGroup(t, c, "g", func(g *group) { g.rebalance() })
			describe := kmsg.NewPtrDescribeGroupsRequest()
			describe.Groups = []string{"g"}
			dg := faultReq(t, cl, 0, describe).(*kmsg.DescribeGroupsResponse).Groups[0]
			if dg.State != "PreparingRebalance" || len(dg.Members) != 1 {
				t.Fatalf("described %+v, want one member preparing a rebalance", dg)
			}
			// Kafka names the client by IP alone, after a slash.
			if m := dg.Members[0]; string(m.MemberAssignment) != "\x01" || m.ClientHost != "/127.0.0.1" {
				t.Fatalf("described member assignment %v, host %q; want the assignment and /127.0.0.1", m.MemberAssignment, m.ClientHost)
			}
		}},

		{"deleting a group", func(_ context.Context, t *testing.T, c *Cluster, cl *kgo.Client) {
			faultReq(t, cl, 0, commitReq(c, "g"))
			commitTxn := stageTxnOffset(t, c, cl, "txn", "g", topic, 9)
			del := kmsg.NewPtrDeleteGroupsRequest()
			del.Groups = []string{"g", "g"}
			if dr := faultReq(t, cl, 0, del).(*kmsg.DeleteGroupsResponse); len(dr.Groups) != 1 || dr.Groups[0].ErrorCode != 0 {
				t.Fatalf("deleting g twice in one request: %+v, want it deleted and answered once", dr.Groups)
			}
			// The offset in the open transaction went with the group.
			commitTxn()
			if c.GroupInfo("g") != nil {
				t.Fatal("committing the transaction brought the deleted group back")
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, cl, ctx := newGuardCluster(t, SeedTopics(1, topic))
			tc.run(ctx, t, c, cl)
		})
	}
}

// Test848FetchOffsetsStaleEpochRetry verifies that the kgo client retries
// OffsetFetch when the server returns STALE_MEMBER_EPOCH at the group
// level. This can happen when the member epoch changes between the
// heartbeat that assigned partitions and the subsequent OffsetFetch.
func Test848FetchOffsetsStaleEpochRetry(t *testing.T) {
	t.Parallel()
	topic := "t-stale-epoch"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))

	pCl := newPlainClient(t, c)
	for i := 0; i < 10; i++ {
		produceSync(t, pCl, &kgo.Record{Topic: topic, Value: []byte("v")})
	}

	// Intercept the first OffsetFetch and return STALE_MEMBER_EPOCH at
	// the group level. The client should force a heartbeat, update its
	// epoch, and retry successfully.
	var staleOnce sync.Once
	c.ControlKey(int16(kmsg.OffsetFetch), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		var fail bool
		staleOnce.Do(func() { fail = true })
		if !fail {
			return nil, nil, false
		}
		c.KeepControl()
		req := kreq.(*kmsg.OffsetFetchRequest)
		resp := req.ResponseKind().(*kmsg.OffsetFetchResponse)
		if req.Version >= 8 {
			sg := kmsg.NewOffsetFetchResponseGroup()
			sg.ErrorCode = kerr.StaleMemberEpoch.Code
			if len(req.Groups) > 0 {
				sg.Group = req.Groups[0].Group
			}
			resp.Groups = append(resp.Groups, sg)
		} else {
			resp.ErrorCode = kerr.StaleMemberEpoch.Code
		}
		return resp, nil, true
	})

	cl := newClient848(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup("test-stale-epoch"),
		kgo.FetchMaxWait(250*time.Millisecond),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var total int
	for total < 10 {
		fetches := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("timed out after consuming %d/10 records", total)
		}
		total += fetches.NumRecords()
	}
}

// TestFetchOffsetsUnstableRetryCancel verifies that if the kgo client is
// in the 1s wait between OffsetFetch retries (because the broker returned
// UNSTABLE_OFFSET_COMMIT) and the fetchOffsets ctx is canceled by a
// rebalance, the client does NOT surface the retryable error to the user
// as a fake fetch error. fetchOffsets is shared between classic and 848
// group management, so this race affects both; the test exercises it via
// 848 because that is where TestTxnEtl/sticky/848 first surfaced it.
//
// Regression test for: fetchOffsets used to fall through from the retry
// wait into the "non-retryable partition error" injection path whenever
// ctx.Done() fired during the wait, even though the underlying error was
// retryable. The user's next PollFetches then surfaced a spurious
// UNSTABLE_OFFSET_COMMIT.
func TestFetchOffsetsUnstableRetryCancel(t *testing.T) {
	t.Parallel()
	topic := "t-unstable-retry-cancel"
	group := "test-unstable-retry-cancel"
	c := newCluster(t, NumBrokers(1), SeedTopics(4, topic))

	// Produce one record to every partition so cl1 will have records to
	// consume after the rebalance completes (which is how the test exits).
	pCl := newPlainClient(t, c)
	for p := int32(0); p < 4; p++ {
		produceSync(t, pCl, &kgo.Record{Topic: topic, Partition: p, Value: []byte("v")})
	}
	pCl.Close()

	// Intercept the FIRST OffsetFetch and return UNSTABLE_OFFSET_COMMIT
	// for every requested partition. The kgo client treats this as
	// retryable and enters a 1s sleep before retrying.
	var firstOnce sync.Once
	fetchSeen := make(chan struct{}, 1)
	c.ControlKey(int16(kmsg.OffsetFetch), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		var fail bool
		firstOnce.Do(func() { fail = true })
		if !fail {
			return nil, nil, false
		}
		c.KeepControl()
		req := kreq.(*kmsg.OffsetFetchRequest)
		resp := req.ResponseKind().(*kmsg.OffsetFetchResponse)
		if len(req.Groups) == 0 {
			return nil, nil, false
		}
		sg := kmsg.NewOffsetFetchResponseGroup()
		sg.Group = req.Groups[0].Group
		for _, rt := range req.Groups[0].Topics {
			st := kmsg.NewOffsetFetchResponseGroupTopic()
			st.Topic = rt.Topic
			st.TopicID = rt.TopicID
			for _, p := range rt.Partitions {
				sp := kmsg.NewOffsetFetchResponseGroupTopicPartition()
				sp.Partition = p
				sp.ErrorCode = kerr.UnstableOffsetCommit.Code
				st.Partitions = append(st.Partitions, sp)
			}
			sg.Topics = append(sg.Topics, st)
		}
		resp.Groups = append(resp.Groups, sg)
		select {
		case fetchSeen <- struct{}{}:
		default:
		}
		return resp, nil, true
	})

	cl1 := newClient848(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(250*time.Millisecond),
	)

	// Wait for the broker to send UNSTABLE_OFFSET_COMMIT. After that cl1
	// is processing the response and about to enter the 1s retry sleep;
	// a short pause makes the rebalance land inside the sleep window.
	select {
	case <-fetchSeen:
	case <-time.After(5 * time.Second):
		t.Fatal("did not see OffsetFetch within 5s")
	}
	time.Sleep(200 * time.Millisecond)

	// Joining a second consumer in the same group forces the server to
	// push a new assignment to cl1. cl1's heartbeat exits and cancels
	// the in-flight fetchOffsets retry ctx. With the bug, fetchOffsets
	// falls through and adds a fake UNSTABLE_OFFSET_COMMIT to cl1's
	// fakeReadyForDraining queue, which the user observes on the next
	// PollFetches. With the fix, no fake error is added.
	newClient848(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(250*time.Millisecond),
	)

	// Poll cl1 for a few seconds. With the bug, the fake UNSTABLE
	// error sits in fakeReadyForDraining and surfaces on the first
	// poll. With the fix, nothing of the sort is queued, so the
	// poll either returns records (rebalance reconciled) or times
	// out on its short context. We only care that UNSTABLE is never
	// surfaced; records are nice but not required.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		fetches := cl1.PollFetches(ctx)
		cancel()
		for _, fe := range fetches.Errors() {
			if errors.Is(fe.Err, kerr.UnstableOffsetCommit) {
				t.Fatalf("regression: PollFetches surfaced UNSTABLE_OFFSET_COMMIT: %v", fe.Err)
			}
		}
	}
}

func TestElectLeaders(t *testing.T) {
	t.Parallel()
	topic := "t-elect-leaders"

	c := newCluster(t, NumBrokers(3), SeedTopics(3, topic))
	cl := newPlainClient(t, c)
	ctx := context.Background()

	// expectAll checks that resp answers nparts partitions, each with
	// code.
	expectAll := func(name string, resp *kmsg.ElectLeadersResponse, code int16, nparts int) {
		t.Helper()
		var n int
		for _, rt := range resp.Topics {
			for _, rp := range rt.Partitions {
				n++
				if rp.ErrorCode != code {
					t.Errorf("%s: partition %d: expected %v, got %v", name, rp.Partition, kerr.ErrorForCode(code), kerr.ErrorForCode(rp.ErrorCode))
				}
			}
		}
		if n != nparts {
			t.Errorf("%s: expected %d partitions, got %d", name, nparts, n)
		}
	}

	// Record original leaders.
	meta, err := kmsg.NewPtrMetadataRequest().RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	var mt *kmsg.MetadataResponseTopic
	for i := range meta.Topics {
		if meta.Topics[i].Topic != nil && *meta.Topics[i].Topic == topic {
			mt = &meta.Topics[i]
			break
		}
	}
	if mt == nil {
		t.Fatal("topic not in metadata")
	}
	origLeaders := make(map[int32]int32, len(mt.Partitions))
	origEpochs := make(map[int32]int32, len(mt.Partitions))
	for _, p := range mt.Partitions {
		origLeaders[p.Partition] = p.Leader
		origEpochs[p.Partition] = p.LeaderEpoch
	}

	// Elect leaders for partitions 0 and 1 only.
	electReq := kmsg.NewPtrElectLeadersRequest()
	et := kmsg.NewElectLeadersRequestTopic()
	et.Topic = topic
	et.Partitions = []int32{0, 1}
	electReq.Topics = append(electReq.Topics, et)
	electResp, err := electReq.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	expectAll("elect 0 and 1", electResp, 0, 2)

	// Verify leaders rotated and epochs bumped for 0 and 1.
	meta2, err := kmsg.NewPtrMetadataRequest().RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	for i := range meta2.Topics {
		if meta2.Topics[i].Topic == nil || *meta2.Topics[i].Topic != topic {
			continue
		}
		for _, p := range meta2.Topics[i].Partitions {
			switch p.Partition {
			case 0, 1:
				if p.Leader == origLeaders[p.Partition] {
					t.Errorf("partition %d: leader did not rotate (still %d)", p.Partition, p.Leader)
				}
				if p.LeaderEpoch <= origEpochs[p.Partition] {
					t.Errorf("partition %d: epoch did not bump (%d <= %d)", p.Partition, p.LeaderEpoch, origEpochs[p.Partition])
				}
			case 2:
				if p.Leader != origLeaders[2] {
					t.Errorf("partition 2: leader should not have changed (was %d, now %d)", origLeaders[2], p.Leader)
				}
			}
		}
	}

	// Elect with an unknown partition and an unknown topic; Kafka's
	// message names which one is missing.
	electReq2 := kmsg.NewPtrElectLeadersRequest()
	et2 := kmsg.NewElectLeadersRequestTopic()
	et2.Topic = topic
	et2.Partitions = []int32{99}
	electReq2.Topics = append(electReq2.Topics, et2)
	et2.Topic = "t-elect-missing"
	electReq2.Topics = append(electReq2.Topics, et2)
	electResp2, err := electReq2.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	expectAll("unknown partition", electResp2, kerr.UnknownTopicOrPartition.Code, 2)
	for i, want := range []string{"No such partition as t-elect-leaders-99", "No such topic as t-elect-missing"} {
		if got := electResp2.Topics[i].Partitions[0].ErrorMessage; got == nil || *got != want {
			t.Errorf("unknown partition: topic %d: expected message %q, got %v", i, want, got)
		}
	}

	// Elect with nil topics (all partitions).
	electReq3 := kmsg.NewPtrElectLeadersRequest()
	electResp3, err := electReq3.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	var totalElected int
	for _, rt := range electResp3.Topics {
		for _, rp := range rt.Partitions {
			if rp.ErrorCode != 0 {
				t.Fatalf("elect all: partition error: %v", kerr.ErrorForCode(rp.ErrorCode))
			}
			totalElected++
		}
	}
	if totalElected < 3 {
		t.Fatalf("expected at least 3 partitions elected, got %d", totalElected)
	}

	// UNCLEAN never needs an election, since every partition has a
	// leader. Electing all partitions leaves them out but lists each topic.
	before := c.LeaderFor(topic, 0)
	unclean := kmsg.NewPtrElectLeadersRequest()
	unclean.ElectionType = 1
	unclean.Topics = append(unclean.Topics, et)
	uresp, err := unclean.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	expectAll("unclean", uresp, kerr.ElectionNotNeeded.Code, 2)
	if got := uresp.Topics[0].Partitions[0].ErrorMessage; got == nil || *got != "Leader election not needed for topic partition." {
		t.Errorf("unclean: expected Kafka's message, got %v", got)
	}
	if after := c.LeaderFor(topic, 0); after != before {
		t.Errorf("unclean: leader moved from %d to %d", before, after)
	}
	unclean.Topics = nil
	if uresp, err = unclean.RequestWith(ctx, cl); err != nil {
		t.Fatal(err)
	}
	if len(uresp.Topics) != 1 || len(uresp.Topics[0].Partitions) != 0 {
		t.Errorf("unclean all: expected one topic with no partitions, got %+v", uresp.Topics)
	}

	// An unknown type, and a request-level fault, fail the request and
	// every named partition; asking for all partitions answers none.
	bad := kmsg.NewPtrElectLeadersRequest()
	bad.ElectionType = 2
	bad.Topics = append(bad.Topics, et)
	bresp, err := bad.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if bresp.ErrorCode != kerr.InvalidRequest.Code {
		t.Errorf("unknown type: expected INVALID_REQUEST, got %v", kerr.ErrorForCode(bresp.ErrorCode))
	}
	expectAll("unknown type", bresp, kerr.InvalidRequest.Code, 2)
	if m := bresp.Topics[0].Partitions[0].ErrorMessage; m == nil || *m != "Unknown election type 2" {
		t.Errorf("unknown type: got message %v, want Kafka's", m)
	}

	// A timed-out election of all partitions still elects, and answers
	// no partitions.
	c.Fault(Fault{Keys: []kmsg.Key{kmsg.ElectLeaders}, Err: kerr.RequestTimedOut})
	before = c.LeaderFor(topic, 0)
	tresp, err := kmsg.NewPtrElectLeadersRequest().RequestWith(ctx, cl)
	if err != nil || tresp.ErrorCode != kerr.RequestTimedOut.Code || c.LeaderFor(topic, 0) == before {
		t.Errorf("timed out all: err %v, code %v, leader %d before and after; want REQUEST_TIMED_OUT and a new leader", err, kerr.ErrorForCode(tresp.ErrorCode), before)
	}
	expectAll("timed out all", tresp, 0, 0)

	// A top-level error on an all-partitions election comes with no
	// topics, so kadm must return it.
	c.Fault(Fault{Keys: []kmsg.Key{kmsg.ElectLeaders}, TopLevel: true, Err: kerr.RequestTimedOut})
	if _, err := kadm.NewClient(cl).ElectLeaders(ctx, kadm.ElectPreferredReplica, nil); !errors.Is(err, kerr.RequestTimedOut) {
		t.Fatalf("elect all with a top-level error: got err %v, want %v", err, kerr.RequestTimedOut)
	}

	h := c.Fault(Fault{Keys: []kmsg.Key{kmsg.ElectLeaders}, Count: -1, Err: kerr.ClusterAuthorizationFailed})
	defer h.Remove()
	fresp, err := electReq.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	expectAll("fault named", fresp, kerr.ClusterAuthorizationFailed.Code, 2)
}

func TestIncrementalAlterConfigAppendSubtract(t *testing.T) {
	t.Parallel()

	c := newCluster(t, NumBrokers(1), SeedTopics(1, "t-incr-cfg"))
	cl := newPlainClient(t, c)
	ctx := context.Background()

	sp := func(s string) *string { return &s }

	mkReq := func(rtype kmsg.ConfigResourceType, name string, configs ...kmsg.IncrementalAlterConfigsRequestResourceConfig) *kmsg.IncrementalAlterConfigsRequest {
		req := kmsg.NewPtrIncrementalAlterConfigsRequest()
		rr := kmsg.NewIncrementalAlterConfigsRequestResource()
		rr.ResourceType = rtype
		rr.ResourceName = name
		rr.Configs = configs
		req.Resources = append(req.Resources, rr)
		return req
	}

	mkCfg := func(name string, val *string, op kmsg.IncrementalAlterConfigOp) kmsg.IncrementalAlterConfigsRequestResourceConfig {
		rc := kmsg.NewIncrementalAlterConfigsRequestResourceConfig()
		rc.Name = name
		rc.Value = val
		rc.Op = op
		return rc
	}

	getConfig := func(rtype kmsg.ConfigResourceType, name, key string) *string {
		t.Helper()
		req := kmsg.NewPtrDescribeConfigsRequest()
		rr := kmsg.NewDescribeConfigsRequestResource()
		rr.ResourceType = rtype
		rr.ResourceName = name
		rr.ConfigNames = []string{key}
		req.Resources = append(req.Resources, rr)
		resp, err := req.RequestWith(ctx, cl)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range resp.Resources {
			for _, c := range r.Configs {
				if c.Name == key {
					return c.Value
				}
			}
		}
		return nil
	}

	// APPEND to broker list config (cleanup.policy on a topic).
	resp, err := mkReq(kmsg.ConfigResourceTypeTopic, "t-incr-cfg",
		mkCfg("cleanup.policy", sp("compact"), kmsg.IncrementalAlterConfigOpSet),
	).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Resources[0].ErrorCode != 0 {
		t.Fatalf("set cleanup.policy: %v", kerr.ErrorForCode(resp.Resources[0].ErrorCode))
	}

	// APPEND "delete" to it.
	resp, err = mkReq(kmsg.ConfigResourceTypeTopic, "t-incr-cfg",
		mkCfg("cleanup.policy", sp("delete"), kmsg.IncrementalAlterConfigOpAppend),
	).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Resources[0].ErrorCode != 0 {
		t.Fatalf("append cleanup.policy: %v", kerr.ErrorForCode(resp.Resources[0].ErrorCode))
	}

	val := getConfig(kmsg.ConfigResourceTypeTopic, "t-incr-cfg", "cleanup.policy")
	if val == nil || *val != "compact,delete" {
		got := "<nil>"
		if val != nil {
			got = *val
		}
		t.Fatalf("expected 'compact,delete', got %q", got)
	}

	// SUBTRACT "compact" from it.
	resp, err = mkReq(kmsg.ConfigResourceTypeTopic, "t-incr-cfg",
		mkCfg("cleanup.policy", sp("compact"), kmsg.IncrementalAlterConfigOpSubtract),
	).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Resources[0].ErrorCode != 0 {
		t.Fatalf("subtract cleanup.policy: %v", kerr.ErrorForCode(resp.Resources[0].ErrorCode))
	}

	val = getConfig(kmsg.ConfigResourceTypeTopic, "t-incr-cfg", "cleanup.policy")
	if val == nil || *val != "delete" {
		got := "<nil>"
		if val != nil {
			got = *val
		}
		t.Fatalf("expected 'delete', got %q", got)
	}

	// APPEND on a non-list config should fail.
	resp, err = mkReq(kmsg.ConfigResourceTypeTopic, "t-incr-cfg",
		mkCfg("retention.ms", sp("1000"), kmsg.IncrementalAlterConfigOpAppend),
	).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Resources[0].ErrorCode != kerr.InvalidConfig.Code {
		t.Fatalf("expected InvalidConfig for APPEND on non-list config, got %v", kerr.ErrorForCode(resp.Resources[0].ErrorCode))
	}

	// APPEND adds only values not present, and on an unset config it
	// starts from the default. Like Java's split, we drop trailing empty
	// values.
	for _, step := range []struct {
		cfg  kmsg.IncrementalAlterConfigsRequestResourceConfig
		want string
	}{
		{mkCfg("cleanup.policy", sp("delete,compact"), kmsg.IncrementalAlterConfigOpAppend), "delete,compact"},
		{mkCfg("cleanup.policy", nil, kmsg.IncrementalAlterConfigOpDelete), "delete"},
		{mkCfg("cleanup.policy", sp("compact"), kmsg.IncrementalAlterConfigOpAppend), "delete,compact"},
		{mkCfg("cleanup.policy", sp("compact,"), kmsg.IncrementalAlterConfigOpAppend), "delete,compact"},
		{mkCfg("cleanup.policy", sp(",,"), kmsg.IncrementalAlterConfigOpAppend), "delete,compact"},
	} {
		resp, err = mkReq(kmsg.ConfigResourceTypeTopic, "t-incr-cfg", step.cfg).RequestWith(ctx, cl)
		if err != nil {
			t.Fatal(err)
		}
		if resp.Resources[0].ErrorCode != 0 {
			t.Fatalf("op %d on cleanup.policy: %v", step.cfg.Op, kerr.ErrorForCode(resp.Resources[0].ErrorCode))
		}
		if val := getConfig(kmsg.ConfigResourceTypeTopic, "t-incr-cfg", "cleanup.policy"); val == nil || *val != step.want {
			t.Fatalf("after op %d: cleanup.policy is not %q", step.cfg.Op, step.want)
		}
	}

	// A known topic config must parse as its type, a name we do not know
	// is accepted, and a null value, a key named twice, or a resource
	// listed twice is refused before anything applies.
	for _, step := range []struct {
		name string
		req  *kmsg.IncrementalAlterConfigsRequest
		want []int16
	}{
		{"bad value", mkReq(kmsg.ConfigResourceTypeTopic, "t-incr-cfg", mkCfg("retention.ms", sp("abc"), kmsg.IncrementalAlterConfigOpSet)), []int16{kerr.InvalidConfig.Code}},
		{"unknown name", mkReq(kmsg.ConfigResourceTypeTopic, "t-incr-cfg", mkCfg("custom.thing", sp("abc"), kmsg.IncrementalAlterConfigOpSet)), []int16{0}},
		{"null value", mkReq(kmsg.ConfigResourceTypeTopic, "t-incr-cfg", mkCfg("retention.ms", nil, kmsg.IncrementalAlterConfigOpSet)), []int16{kerr.InvalidRequest.Code}},
		{"key twice", mkReq(kmsg.ConfigResourceTypeTopic, "t-incr-cfg",
			mkCfg("retention.ms", sp("1"), kmsg.IncrementalAlterConfigOpSet),
			mkCfg("retention.ms", nil, kmsg.IncrementalAlterConfigOpDelete),
		), []int16{kerr.InvalidRequest.Code}},
		{"resource twice", func() *kmsg.IncrementalAlterConfigsRequest {
			req := mkReq(kmsg.ConfigResourceTypeTopic, "t-incr-cfg", mkCfg("retention.ms", sp("1"), kmsg.IncrementalAlterConfigOpSet))
			req.Resources = append(req.Resources, req.Resources[0])
			return req
		}(), []int16{kerr.InvalidRequest.Code, kerr.InvalidRequest.Code}},
		{"empty topic", mkReq(kmsg.ConfigResourceTypeTopic, "", mkCfg("retention.ms", sp("1"), kmsg.IncrementalAlterConfigOpSet)), []int16{kerr.InvalidRequest.Code}},
	} {
		resp, err := step.req.RequestWith(ctx, cl)
		if err != nil {
			t.Fatal(err)
		}
		var got []int16
		for _, r := range resp.Resources {
			got = append(got, r.ErrorCode)
		}
		if !slices.Equal(got, step.want) {
			t.Errorf("%s: got %v, want %v", step.name, got, step.want)
		}
	}
	if val := getConfig(kmsg.ConfigResourceTypeTopic, "t-incr-cfg", "retention.ms"); val == nil || *val != "604800000" {
		t.Error("refused alters changed retention.ms")
	}

	// APPEND on broker list config.
	resp, err = mkReq(kmsg.ConfigResourceTypeBroker, "0",
		mkCfg("cleanup.policy", sp("compact"), kmsg.IncrementalAlterConfigOpAppend),
	).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Resources[0].ErrorCode != 0 {
		t.Fatalf("broker append: %v", kerr.ErrorForCode(resp.Resources[0].ErrorCode))
	}
	val = getConfig(kmsg.ConfigResourceTypeBroker, "0", "cleanup.policy")
	if val == nil || *val != "compact" {
		got := "<nil>"
		if val != nil {
			got = *val
		}
		t.Fatalf("expected broker config 'compact', got %q", got)
	}
}

func TestApiVersionsSupportedFeatures(t *testing.T) {
	t.Parallel()

	c := newCluster(t, NumBrokers(1))
	cl := newPlainClient(t, c)
	ctx := context.Background()

	req := kmsg.NewPtrApiVersionsRequest()
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}

	findFeature := func(features []kmsg.ApiVersionsResponseSupportedFeature, name string) *kmsg.ApiVersionsResponseSupportedFeature {
		for i := range features {
			if features[i].Name == name {
				return &features[i]
			}
		}
		return nil
	}
	findFinalized := func(features []kmsg.ApiVersionsResponseFinalizedFeature, name string) *kmsg.ApiVersionsResponseFinalizedFeature {
		for i := range features {
			if features[i].Name == name {
				return &features[i]
			}
		}
		return nil
	}

	// Default cluster has all keys, should have both features.
	txnFeature := findFeature(resp.SupportedFeatures, "transaction.version")
	if txnFeature == nil {
		t.Fatal("expected transaction.version in SupportedFeatures")
	}
	if txnFeature.MaxVersion != 2 {
		t.Fatalf("expected transaction.version max=2, got %d", txnFeature.MaxVersion)
	}

	groupFeature := findFeature(resp.SupportedFeatures, "group.version")
	if groupFeature == nil {
		t.Fatal("expected group.version in SupportedFeatures")
	}
	if groupFeature.MaxVersion != 1 {
		t.Fatalf("expected group.version max=1, got %d", groupFeature.MaxVersion)
	}

	txnFinalized := findFinalized(resp.FinalizedFeatures, "transaction.version")
	if txnFinalized == nil {
		t.Fatal("expected transaction.version in FinalizedFeatures")
	}
	groupFinalized := findFinalized(resp.FinalizedFeatures, "group.version")
	if groupFinalized == nil {
		t.Fatal("expected group.version in FinalizedFeatures")
	}

	if resp.FinalizedFeaturesEpoch < 0 {
		t.Fatalf("expected a finalized features epoch, got %d", resp.FinalizedFeaturesEpoch)
	}

	// Below v4, a supported feature with min 0 is left out, because
	// clients before 3.8 fail to parse it (KAFKA-17011).
	cl37 := newPlainClient(t, c, kgo.MaxVersions(kversion.V3_7_0()))
	resp, err = req.RequestWith(ctx, cl37)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Version != 3 {
		t.Fatalf("ApiVersions went out at v%d, want v3", resp.Version)
	}
	if len(resp.SupportedFeatures) == 0 {
		t.Fatal("v3 lists no supported features")
	}
	for _, f := range resp.SupportedFeatures {
		if f.MinVersion == 0 {
			t.Errorf("v3 lists %s with min 0", f.Name)
		}
	}
}

// DescribeCluster answers only a request for brokers, and authorized
// operations list what Kafka supports for the resource type, only for a
// resource answered without an error.
func TestAuthorizedOperationsAndEndpointType(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(1), SeedTopics(1, "t"))
	cl := newPlainClient(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	offsets := kadm.Offsets{}
	offsets.Add(kadm.Offset{Topic: "t", Partition: 0, At: 1})
	if _, err := kadm.NewClient(cl).CommitOffsets(ctx, "g", offsets); err != nil {
		t.Fatal(err)
	}

	ops := func(os ...kmsg.ACLOperation) (n int32) {
		for _, o := range os {
			n |= 1 << o
		}
		return n
	}
	for _, tc := range []struct {
		endpoint int8
		code     int16
		ops      int32
	}{
		{1, 0, ops(kmsg.ACLOperationCreate, kmsg.ACLOperationAlter, kmsg.ACLOperationDescribe, kmsg.ACLOperationClusterAction,
			kmsg.ACLOperationDescribeConfigs, kmsg.ACLOperationAlterConfigs, kmsg.ACLOperationIdempotentWrite)},
		{2, kerr.MismatchedEndpointType.Code, math.MinInt32},
		{0, kerr.UnsupportedEndpointType.Code, math.MinInt32},
	} {
		req := kmsg.NewPtrDescribeClusterRequest()
		req.EndpointType, req.IncludeClusterAuthorizedOperations = tc.endpoint, true
		if r := faultReq(t, cl, 0, req).(*kmsg.DescribeClusterResponse); r.ErrorCode != tc.code || r.ClusterAuthorizedOperations != tc.ops {
			t.Errorf("endpoint %d: got error %d with operations %b, want error %d with %b", tc.endpoint, r.ErrorCode, r.ClusterAuthorizedOperations, tc.code, tc.ops)
		}
	}
	for _, tc := range []struct {
		group string
		code  int16
		ops   int32
	}{
		{"g", 0, ops(kmsg.ACLOperationRead, kmsg.ACLOperationDelete, kmsg.ACLOperationDescribe, kmsg.ACLOperationDescribeConfigs, kmsg.ACLOperationAlterConfigs)},
		{"missing", kerr.GroupIDNotFound.Code, math.MinInt32},
	} {
		req := kmsg.NewPtrDescribeGroupsRequest()
		req.Groups, req.IncludeAuthorizedOperations = []string{tc.group}, true
		if dg := faultReq(t, cl, 0, req).(*kmsg.DescribeGroupsResponse).Groups[0]; dg.ErrorCode != tc.code || dg.AuthorizedOperations != tc.ops {
			t.Errorf("group %s: got error %d with operations %b, want error %d with %b", tc.group, dg.ErrorCode, dg.AuthorizedOperations, tc.code, tc.ops)
		}
	}
	req := kmsg.NewPtrConsumerGroupDescribeRequest()
	req.Groups, req.IncludeAuthorizedOperations = []string{"missing"}, true
	if dg := faultReq(t, cl, 0, req).(*kmsg.ConsumerGroupDescribeResponse).Groups[0]; dg.ErrorCode != kerr.GroupIDNotFound.Code || dg.AuthorizedOperations != math.MinInt32 {
		t.Errorf("missing consumer group: got error %d with operations %b", dg.ErrorCode, dg.AuthorizedOperations)
	}
}

// AlterClientQuotas validates entities, keys, and values as Kafka does, and
// DescribeClientQuotas filters as Kafka does.
func TestClientQuotas(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(1))
	cl := newPlainClient(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	alice := "alice"
	entity := func(kvs ...any) []kmsg.AlterClientQuotasRequestEntryEntity {
		var es []kmsg.AlterClientQuotasRequestEntryEntity
		for i := 0; i < len(kvs); i += 2 {
			e := kmsg.NewAlterClientQuotasRequestEntryEntity()
			e.Type = kvs[i].(string)
			e.Name, _ = kvs[i+1].(*string)
			es = append(es, e)
		}
		return es
	}
	specified := func(typ string) kmsg.DescribeClientQuotasRequestComponent {
		comp := kmsg.NewDescribeClientQuotasRequestComponent()
		comp.EntityType = typ
		comp.MatchType = 2
		return comp
	}

	// The cases run in order against one cluster.
	for _, tc := range []struct {
		name string

		entity    []kmsg.AlterClientQuotasRequestEntryEntity // nil skips the alter
		key       string
		value     float64
		twice     bool // the request repeats the entity with value+1
		wantAlter *kerr.Error

		describe     bool
		strict       bool
		faulted      bool // a fault fails alice's entity
		comps        []kmsg.DescribeClientQuotasRequestComponent
		wantEntries  int
		wantDescribe *kerr.Error
	}{
		{name: "nothing to describe answers an empty list", describe: true},
		{name: "set a default user quota", entity: entity("user", nil), key: "producer_byte_rate", value: 1000},
		{name: "set a user quota", entity: entity("user", &alice), key: "producer_byte_rate", value: 2000},
		{name: "specified includes the default", describe: true, comps: []kmsg.DescribeClientQuotasRequestComponent{specified("user")}, wantEntries: 2},
		{name: "strict with no components matches nothing", describe: true, strict: true},
		{name: "not strict with no components matches everything", describe: true, wantEntries: 2},
		{name: "a faulted entity fails the describe", describe: true, faulted: true, wantDescribe: kerr.InvalidRequest},
		{name: "zero", entity: entity("user", &alice), key: "producer_byte_rate", value: 0, wantAlter: kerr.InvalidRequest},
		{name: "fraction of an integral key", entity: entity("user", &alice), key: "producer_byte_rate", value: 1.5, wantAlter: kerr.InvalidRequest},
		{name: "not a number", entity: entity("user", &alice), key: "request_percentage", value: math.NaN(), wantAlter: kerr.InvalidRequest},
		{name: "unknown key", entity: entity("user", &alice), key: "producer_rate", value: 1, wantAlter: kerr.InvalidRequest},
		{name: "ip key on a user", entity: entity("user", &alice), key: "connection_creation_rate", value: 1, wantAlter: kerr.InvalidRequest},
		{name: "empty user", entity: entity("user", new("")), key: "producer_byte_rate", value: 1, wantAlter: kerr.InvalidRequest},
		{name: "ip with a user", entity: entity("ip", nil, "user", &alice), key: "connection_creation_rate", value: 1, wantAlter: kerr.InvalidRequest},
		{name: "unknown entity type", entity: entity("group", &alice), key: "producer_byte_rate", value: 1, wantAlter: kerr.InvalidRequest},
		{name: "an entity twice keeps the first entry", entity: entity("user", &alice), key: "producer_byte_rate", value: 3000, twice: true, wantAlter: kerr.InvalidRequest},
		{name: "an entity type twice keeps the last component", entity: entity("user", new(""), "user", &alice), key: "producer_byte_rate", value: 3500},
		{name: "invalid alters stored nothing", describe: true, wantEntries: 2},
		{name: "exact match without a name", describe: true, comps: []kmsg.DescribeClientQuotasRequestComponent{{EntityType: "user"}}, wantDescribe: kerr.InvalidRequest},
		{name: "unknown entity type in a filter", describe: true, comps: []kmsg.DescribeClientQuotasRequestComponent{specified("group")}, wantDescribe: kerr.UnsupportedVersion},
		{name: "set a quota for a user named <default>", entity: entity("user", new("<default>")), key: "producer_byte_rate", value: 1500},
		{name: "a user named <default> is not the default user", describe: true, wantEntries: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.entity != nil {
				req := kmsg.NewPtrAlterClientQuotasRequest()
				entry := kmsg.NewAlterClientQuotasRequestEntry()
				entry.Entity = tc.entity
				op := kmsg.NewAlterClientQuotasRequestEntryOp()
				op.Key, op.Value = tc.key, tc.value
				entry.Ops = append(entry.Ops, op)
				req.Entries = append(req.Entries, entry)
				if tc.twice {
					entry.Ops = []kmsg.AlterClientQuotasRequestEntryOp{{Key: tc.key, Value: tc.value + 1}}
					req.Entries = append(req.Entries, entry)
				}
				resp, err := req.RequestWith(ctx, cl)
				if err != nil {
					t.Fatal(err)
				}
				var want int16
				if tc.wantAlter != nil {
					want = tc.wantAlter.Code
				}
				if got := resp.Entries[0].ErrorCode; got != want || len(resp.Entries) != 1 {
					t.Fatalf("alter: got error %d in %d entries, want %d in one", got, len(resp.Entries), want)
				}
				if tc.twice {
					var got float64
					c.admin(func() { got = c.quotas[makeQuotaEntity(tc.entity).key()].values[tc.key] })
					if got != tc.value {
						t.Errorf("alter twice stored %v, want the first entry's %v", got, tc.value)
					}
				}
			}
			if tc.describe {
				if tc.faulted {
					c.Fault(Fault{Keys: []kmsg.Key{kmsg.DescribeClientQuotas}, Resource: alice, Err: kerr.InvalidRequest})
				}
				req := kmsg.NewPtrDescribeClientQuotasRequest()
				req.Strict = tc.strict
				req.Components = tc.comps
				resp, err := req.RequestWith(ctx, cl)
				if err != nil {
					t.Fatal(err)
				}
				if tc.wantDescribe != nil {
					if resp.ErrorCode != tc.wantDescribe.Code || resp.Entries != nil {
						t.Errorf("describe: got error %d with %d entries, want %s and none", resp.ErrorCode, len(resp.Entries), tc.wantDescribe.Message)
					}
					return
				}
				if resp.Entries == nil {
					t.Fatal("describe answered null entries")
				}
				if len(resp.Entries) != tc.wantEntries {
					t.Errorf("describe: got %d entries, want %d", len(resp.Entries), tc.wantEntries)
				}
			}
		})
	}
}

// featureString renders a response's features one per line, "name min-max
// finalized", the same way the kversion table renders, so the two compare.
func featureString(supported []kmsg.ApiVersionsResponseSupportedFeature, finalized []kmsg.ApiVersionsResponseFinalizedFeature, epoch int64) string {
	fin := make(map[string]int16)
	if epoch >= 0 {
		for _, f := range finalized {
			if f.MinVersionLevel != f.MaxVersionLevel {
				return fmt.Sprintf("%s finalized min %d != max %d", f.Name, f.MinVersionLevel, f.MaxVersionLevel)
			}
			fin[f.Name] = f.MaxVersionLevel
		}
	}
	var sb strings.Builder
	for _, f := range supported {
		fmt.Fprintf(&sb, "%s %d-%d %d\n", f.Name, f.MinVersion, f.MaxVersion, fin[f.Name])
	}
	return sb.String()
}

func kversionFeatureString(vs *kversion.Versions) string {
	fin := make(map[string]int16)
	vs.EachFinalizedFeature(func(name string, level int16) { fin[name] = level })
	var sb strings.Builder
	vs.EachSupportedFeature(func(name string, min, max int16) {
		fmt.Fprintf(&sb, "%s %d-%d %d\n", name, min, max, fin[name])
	})
	return sb.String()
}

// TestApiVersionsFeatureTable pins that a cluster capped at a version answers
// that version's kversion feature table, that UpdateFeatures overrides show
// through, and that a level 0 feature is not listed as finalized.
func TestApiVersionsFeatureTable(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		version string
		epoch   int64 // -1 when the version finalizes nothing
	}{
		{"4.4", 1},
		{"4.1", 1},
		{"3.9", 1},
		{"3.2", -1},
	} {
		t.Run(test.version, func(t *testing.T) {
			t.Parallel()
			vs := kversion.FromString(test.version)
			c := newCluster(t, NumBrokers(1), MaxVersions(vs))
			cl := newPlainClient(t, c)
			ctx := context.Background()

			req := kmsg.NewPtrApiVersionsRequest()
			resp, err := req.RequestWith(ctx, cl)
			if err != nil {
				t.Fatal(err)
			}
			if resp.FinalizedFeaturesEpoch != test.epoch {
				t.Errorf("epoch: got %d, exp %d", resp.FinalizedFeaturesEpoch, test.epoch)
			}
			got := featureString(resp.SupportedFeatures, resp.FinalizedFeatures, resp.FinalizedFeaturesEpoch)
			if exp := kversionFeatureString(vs); got != exp {
				t.Errorf("got:\n%sexp:\n%s", got, exp)
			}
			if test.epoch < 0 {
				return
			}

			// updateFeatures sends the updates, each name=level with
			// one upgrade type, and returns the error code: the top
			// level answers a failure, and Results list a success
			// below v2.
			type fu struct {
				name  string
				level int16
			}
			updateFeatures := func(upgradeType int8, updates ...fu) int16 {
				ureq := kmsg.NewPtrUpdateFeaturesRequest()
				for _, u := range updates {
					f := kmsg.NewUpdateFeaturesRequestFeatureUpdate()
					f.Feature = u.name
					f.MaxVersionLevel = u.level
					f.UpgradeType = upgradeType
					ureq.FeatureUpdates = append(ureq.FeatureUpdates, f)
				}
				uresp, err := ureq.RequestWith(ctx, cl)
				if err != nil {
					t.Fatal(err)
				}
				if uresp.ErrorCode == 0 && uresp.Version < 2 && len(uresp.Results) != len(updates) {
					t.Fatalf("got %d results for %d updates", len(uresp.Results), len(updates))
				}
				return uresp.ErrorCode
			}
			const safeDowngrade = 2
			invalid := kerr.InvalidUpdateVersion.Code

			// metadata.version below the supported min is refused, as
			// are an unset upgrade type and an upgrade typed as a
			// downgrade.
			if code := updateFeatures(safeDowngrade, fu{"metadata.version", 0}); code != invalid {
				t.Errorf("metadata.version 0: got error %d, exp INVALID_UPDATE_VERSION", code)
			}
			if code := updateFeatures(0, fu{"metadata.version", 1}); code != invalid {
				t.Errorf("upgrade type 0: got error %d, exp INVALID_UPDATE_VERSION", code)
			}
			// A timed-out update keeps its answer, even when an update
			// is invalid.
			c.Fault(Fault{Keys: []kmsg.Key{kmsg.UpdateFeatures}, Err: kerr.RequestTimedOut})
			if code := updateFeatures(0, fu{"metadata.version", 1}); code != kerr.RequestTimedOut.Code {
				t.Errorf("timed-out invalid update: got error %d, exp REQUEST_TIMED_OUT", code)
			}

			// transaction.version downgraded to 0 drops out of the
			// finalized list; a version without the feature refuses.
			exp := kversionFeatureString(vs)
			hasTxn := strings.Contains(exp, "transaction.version ")
			code := updateFeatures(safeDowngrade, fu{"transaction.version", 0})
			if hasTxn && code != 0 {
				t.Errorf("transaction.version 0: got error %d, exp none", code)
			} else if !hasTxn && code != invalid {
				t.Errorf("transaction.version 0: got error %d, exp INVALID_UPDATE_VERSION", code)
			}
			if code := updateFeatures(safeDowngrade, fu{"transaction.version", 1}); hasTxn && code != invalid {
				t.Errorf("upgrade typed as a downgrade: got error %d, exp INVALID_UPDATE_VERSION", code)
			}
			// One invalid update in the request fails it whole: the
			// valid upgrade beside it does not apply.
			if hasTxn {
				if code := updateFeatures(1, fu{"transaction.version", 1}, fu{"nope", 1}); code != invalid {
					t.Errorf("one bad update: got error %d, exp INVALID_UPDATE_VERSION", code)
				}
			}

			resp, err = req.RequestWith(ctx, cl)
			if err != nil {
				t.Fatal(err)
			}
			// A change bumps the epoch, which is how a Java client
			// notices it.
			if wantEpoch := test.epoch + 1; hasTxn && resp.FinalizedFeaturesEpoch != wantEpoch {
				t.Errorf("epoch after the downgrade: got %d, exp %d", resp.FinalizedFeaturesEpoch, wantEpoch)
			}
			for _, f := range resp.FinalizedFeatures {
				if f.Name == "transaction.version" {
					t.Errorf("transaction.version still finalized at %d after downgrade to 0", f.MaxVersionLevel)
				}
			}
			got = featureString(resp.SupportedFeatures, resp.FinalizedFeatures, resp.FinalizedFeaturesEpoch)
			exp = strings.Replace(exp, "transaction.version 0-2 2", "transaction.version 0-2 0", 1)
			if got != exp {
				t.Errorf("after downgrade got:\n%sexp:\n%s", got, exp)
			}
		})
	}
}

// kadm sends UpgradeType 1, Kafka's default, when the caller leaves it unset:
// Kafka rejects 0.
func TestKadmUpdateFeaturesDefaultUpgradeType(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(1))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	adm := kadm.NewClient(newPlainClient(t, c))
	res, err := adm.UpdateFeatures(ctx, true, kadm.FeatureUpdate{Feature: "transaction.version", MaxVersionLevel: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := res["transaction.version"].Err; err != nil {
		t.Errorf("UpdateFeatures with an unset upgrade type: %v", err)
	}
}

// TestOffsetExpiration verifies that committed offsets for a simple group
// (no protocolType) expire after offsets.retention.minutes and that the
// empty group is auto-deleted (KIP-211). Nothing expires with a retention too
// long for a time.Duration.
func TestOffsetExpiration(t *testing.T) {
	t.Parallel()
	t.Run("50ms", func(t *testing.T) { testOffsetExpiration(t, "50", true) })
	t.Run("300y", func(t *testing.T) { testOffsetExpiration(t, "10000000000000", false) })
}

func testOffsetExpiration(t *testing.T, retentionMs string, expires bool) {
	t.Parallel()
	topic := "offset-expire"
	group := "offset-expire-group"

	// 50ms check interval for fast expiration.
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic),
		BrokerConfigs(map[string]string{
			"group.consumer.heartbeat.interval.ms": "100",
			"offset.retention.ms":                  retentionMs,
			"offsets.retention.check.interval.ms":  "50",
		}))

	cl := newPlainClient(t, c)
	adm := kadm.NewClient(cl)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Commit offsets to a simple group (no consumer group join).
	offsets := kadm.Offsets{}
	offsets.Add(kadm.Offset{Topic: topic, Partition: 0, At: 5})
	_, err := adm.CommitOffsets(ctx, group, offsets)
	if err != nil {
		t.Fatalf("commit failed: %v", err)
	}

	// Verify offsets exist immediately after commit.
	if _, ok := groupCommits(c, group)[topic][0]; !ok {
		t.Fatal("expected committed offset")
	}

	// Wait for expiration check to fire.
	time.Sleep(300 * time.Millisecond)

	// Group should be auto-deleted (offsets expired + empty group).
	if expired := c.GroupInfo(group) == nil; expired != expires {
		t.Fatalf("offsets expired and the group was deleted: %v, want %v", expired, expires)
	}
}

// TestOffsetExpirationActiveGroup verifies that offsets do NOT expire while
// a consumer group is active (Stable state), but do expire after the group
// becomes empty.
func TestOffsetExpirationActiveGroup(t *testing.T) {
	t.Parallel()
	topic := "offset-expire-active"
	group := "offset-expire-active-group"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic),
		BrokerConfigs(map[string]string{
			"group.consumer.heartbeat.interval.ms": "100",
			"offset.retention.ms":                  "50",
			"offsets.retention.check.interval.ms":  "50",
		}))

	producer := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
	produceNStrings(t, producer, topic, 10)

	// Join a consumer group and consume records.
	consumer := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.DisableAutoCommit(),
	)
	_ = consumeN(t, consumer, 10, 10*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Explicitly commit offsets while the group is active.
	if err := consumer.CommitUncommittedOffsets(ctx); err != nil {
		t.Fatalf("commit failed: %v", err)
	}

	// Wait for several expiration checks - offsets must NOT expire while active.
	time.Sleep(300 * time.Millisecond)

	if _, ok := groupCommits(c, group)[topic][0]; !ok {
		t.Fatal("offsets should NOT expire while group is active")
	}

	// Leave group - now the group becomes empty.
	consumer.Close()

	// Wait for expiration check after empty.
	time.Sleep(300 * time.Millisecond)

	// Group should be auto-deleted (offsets expired + empty group).
	if c.GroupInfo(group) != nil {
		t.Fatal("expected group to be auto-deleted")
	}
}

// TestOffsetCommitUnknownTopicID verifies that committing with an unknown
// TopicID returns UNKNOWN_TOPIC_ID.
func TestOffsetCommitUnknownTopicID(t *testing.T) {
	t.Parallel()
	topic := "commit-unknown-id"
	group := "commit-unknown-id-group"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	raw := newClient848(t, c)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Build a v10 OffsetCommit with a fabricated (unknown) TopicID.
	req := kmsg.NewOffsetCommitRequest()
	req.Version = 10
	req.Group = group
	req.Generation = -1
	rt := kmsg.NewOffsetCommitRequestTopic()
	rt.TopicID = [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	rp := kmsg.NewOffsetCommitRequestTopicPartition()
	rp.Partition = 0
	rp.Offset = 5
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)

	resp, err := req.RequestWith(ctx, raw)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}

	// The entire response should have UNKNOWN_TOPIC_ID errors.
	if len(resp.Topics) != 1 {
		t.Fatalf("expected 1 topic in response, got %d", len(resp.Topics))
	}
	for _, tp := range resp.Topics {
		for _, pp := range tp.Partitions {
			if pp.ErrorCode != kerr.UnknownTopicID.Code {
				t.Errorf("expected UNKNOWN_TOPIC_ID (%d), got error code %d",
					kerr.UnknownTopicID.Code, pp.ErrorCode)
			}
		}
	}
}

// waitShareGroupEmpty waits until the share group has no members. This is
// needed after cl.Close() because the leave heartbeat may not have been
// processed yet.
func waitShareGroupEmpty(t *testing.T, c *Cluster, group string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := c.WaitGroupInfo(ctx, group, func(g *GroupInfo) bool {
		return g == nil || len(g.Members) == 0
	})
	if err != nil {
		t.Fatalf("share group %s never emptied: %v", group, err)
	}
}

// TestShareGroupForgottenTopics verifies that when a share group reassignment
// removes all partitions from a source, the client still sends a ShareFetch
// with ForgottenTopicsData to that source so the broker can clean up its
// share session state.
func TestShareGroupForgottenTopics(t *testing.T) {
	t.Parallel()
	topic := "share-forgotten"
	group := "share-test-forgotten"

	c := newCluster(t, SeedTopics(1, topic), BrokerConfigs(map[string]string{
		"group.share.heartbeat.interval.ms": "100",
	}))

	admin := newPlainClient(t, c,
		kgo.DefaultProduceTopic(topic),
	)

	c.SetGroupConfigs(group, map[string]string{"share.auto.offset.reset": "earliest"})

	// Produce records.
	const total = 5
	for i := range total {
		admin.Produce(context.Background(), kgo.StringRecord(strconv.Itoa(i)), func(_ *kgo.Record, err error) {
			if err != nil {
				t.Errorf("produce: %v", err)
			}
		})
	}
	if err := admin.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// gotForgotten is closed when the ShareFetch observer sees
	// ForgottenTopicsData in a request.
	gotForgotten := make(chan struct{})
	var forgottenOnce sync.Once
	var shareFetchCount atomic.Int64

	// Observe ShareFetch (key 78) for ForgottenTopicsData.
	c.ControlKey(78, func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := kreq.(*kmsg.ShareFetchRequest)
		n := shareFetchCount.Add(1)
		t.Logf("ShareFetch #%d: epoch=%d topics=%d forgotten=%d", n, req.ShareSessionEpoch, len(req.Topics), len(req.ForgottenTopicsData))
		if len(req.ForgottenTopicsData) > 0 {
			forgottenOnce.Do(func() { close(gotForgotten) })
		}
		return nil, nil, false // pass through
	})

	// Share consumer with fast heartbeat.
	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ShareGroup(group),
	)

	// Consume all records.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var got int
	for got < total {
		fetches := cl.PollFetches(ctx)
		got += len(fetches.Records())
		if ctx.Err() != nil {
			break
		}
	}
	if got != total {
		t.Fatalf("expected %d records, got %d", total, got)
	}

	// Intercept the next heartbeat to return an empty assignment,
	// which removes all share cursors. With the fix, the source
	// is still visited on the next poll to send ForgottenTopicsData.
	var heartbeatCount atomic.Int64
	c.ControlKey(76, func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		n := heartbeatCount.Add(1)
		req := kreq.(*kmsg.ShareGroupHeartbeatRequest)
		t.Logf("heartbeat #%d: member=%s epoch=%d", n, req.MemberID, req.MemberEpoch)
		resp := req.ResponseKind().(*kmsg.ShareGroupHeartbeatResponse)
		resp.MemberID = &req.MemberID
		resp.MemberEpoch = req.MemberEpoch
		resp.HeartbeatIntervalMillis = 100
		resp.Assignment = &kmsg.ShareGroupHeartbeatResponseAssignment{}
		return resp, nil, true
	})

	// Poll until we observe ForgottenTopicsData in a ShareFetch.
	deadline := time.After(10 * time.Second)
	var pollCount int
	for {
		select {
		case <-gotForgotten:
			t.Logf("success after %d polls, %d ShareFetch reqs, %d heartbeats",
				pollCount, shareFetchCount.Load(), heartbeatCount.Load())
			return
		case <-deadline:
			t.Fatalf("timed out after %d polls, %d ShareFetch reqs, %d heartbeats",
				pollCount, shareFetchCount.Load(), heartbeatCount.Load())
		default:
		}
		pollCount++
		pollCtx, pollCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		fetches := cl.PollFetches(pollCtx)
		pollCancel()
		var nrecs int
		for _, e := range fetches.Errors() {
			if e.Err != context.DeadlineExceeded {
				t.Logf("poll %d: error: %v", pollCount, e.Err)
			}
		}
		nrecs = len(fetches.Records())
		if nrecs > 0 {
			t.Logf("poll %d: got %d records (unexpected after consume phase)", pollCount, nrecs)
		}
	}
}

// A ShareAcknowledge sent by itself that the broker answers with a retryable
// error is sent again after a backoff, until the acquisition lock deadline of
// its records. TestShareGroupAckRequeue covers acks that are sent again with
// the next ShareFetch; here the source sends no fetch, because the fetch it
// has buffered is not polled.
func TestShareGroupAckRequeueStandalone(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		failing int // how many ShareAcknowledge requests we answer COORDINATOR_NOT_AVAILABLE; -1 is all
		sends   [2]int
		wantErr string
	}{
		{"broker recovers", 2, [2]int{3, 3}, ""},
		{"broker never recovers", -1, [2]int{1, 6}, "acquisition lock deadline"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic, group := "share-ack-alone", "share-ack-alone-g"
			c := newCluster(t, SeedTopics(1, topic))
			cfgs := map[string]string{"share.auto.offset.reset": "earliest"}
			if tc.failing < 0 {
				cfgs["share.record.lock.duration.ms"] = "1000" // the retries end at this deadline
			}
			c.SetGroupConfigs(group, cfgs)
			admin := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
			produceNStrings(t, admin, topic, 1)

			sends := c.Fault(Fault{Keys: []kmsg.Key{kmsg.ShareAcknowledge}, Observe: true, Count: -1})
			// The partition selects the fault for the partition's answer, not for the request's top level.
			c.Fault(Fault{Keys: []kmsg.Key{kmsg.ShareAcknowledge}, TopicID: c.TopicInfo(topic).TopicID, Partitions: []int32{0}, Err: kerr.CoordinatorNotAvailable, Count: tc.failing})

			var ackErr atomic.Pointer[error]
			cl := newPlainClient(t, c, kgo.ConsumeTopics(topic), kgo.ShareGroup(group),
				kgo.ShareAckCallback(func(_ *kgo.Client, rs kgo.ShareAckResults) {
					for _, r := range rs {
						if r.Err != nil {
							ackErr.Store(&r.Err)
						}
					}
				}))
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			var first []*kgo.Record
			for len(first) == 0 && ctx.Err() == nil {
				first = cl.PollFetches(ctx).Records()
			}
			if len(first) != 1 {
				t.Fatalf("polled %d records, want 1", len(first))
			}
			// A second record stays buffered, so the source sends no fetch
			// that could take the ack along.
			produceNStrings(t, admin, topic, 1)
			waitFor(t, 15*time.Second, "the second record is buffered", func() bool { return cl.BufferedFetchRecords() == 1 })

			first[0].Ack(kgo.AckAccept)
			if err := cl.FlushAcks(ctx); err != nil {
				t.Fatalf("FlushAcks returned %v after %d ShareAcknowledge requests", err, sends.Hits())
			}
			if n := sends.Hits(); n < tc.sends[0] || n > tc.sends[1] {
				t.Errorf("got %d ShareAcknowledge requests, want %d to %d", n, tc.sends[0], tc.sends[1])
			}
			switch err := ackErr.Load(); {
			case tc.wantErr == "" && err != nil:
				t.Errorf("ack failed with %v", *err)
			case tc.wantErr != "" && (err == nil || !strings.Contains((*err).Error(), tc.wantErr) || !errors.Is(*err, kerr.CoordinatorNotAvailable)):
				t.Errorf("ack result is %v, want an error with %q that wraps COORDINATOR_NOT_AVAILABLE", err, tc.wantErr)
			}
		})
	}
}

// TestShareGroupAckRequeue verifies that when ShareAcknowledge returns a
// retryable per-partition error, the client re-queues the acks and delivers
// them on the next ShareFetch (piggybacked). This tests fix for the gap
// where piggybacked or standalone ack errors were silently dropped.
func TestShareGroupAckRequeue(t *testing.T) {
	t.Parallel()

	topic, group := "share-ack-requeue", "share-test-ack-requeue"
	c := newCluster(t, SeedTopics(1, topic))

	admin := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))

	c.SetGroupConfigs(group, map[string]string{"share.auto.offset.reset": "earliest"})
	produceNStrings(t, admin, topic, 10)

	cl1 := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ShareGroup(group),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Poll all records and mark them as accepted.
	var got1 int
	for got1 < 10 {
		fetches := cl1.PollFetches(ctx)
		for _, r := range fetches.Records() {
			r.Ack(kgo.AckAccept)
			got1++
		}
		if ctx.Err() != nil {
			break
		}
	}
	if got1 != 10 {
		t.Fatalf("consumer 1: expected 10 records, got %d", got1)
	}

	// Intercept the first request carrying ack batches (either
	// standalone ShareAcknowledge or piggybacked on ShareFetch --
	// kgo's source loop may piggyback before FlushAcks fires) and
	// return a retryable error. The client should re-queue the acks.
	var intercepted atomic.Bool

	injectRetryableAckErr := func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		if !intercepted.CompareAndSwap(false, true) {
			return nil, nil, false
		}
		switch req := kreq.(type) {
		case *kmsg.ShareAcknowledgeRequest:
			resp := req.ResponseKind().(*kmsg.ShareAcknowledgeResponse)
			for _, rt := range req.Topics {
				respTopic := kmsg.NewShareAcknowledgeResponseTopic()
				respTopic.TopicID = rt.TopicID
				for _, rp := range rt.Partitions {
					respPart := kmsg.NewShareAcknowledgeResponseTopicPartition()
					respPart.Partition = rp.Partition
					respPart.ErrorCode = kerr.RequestTimedOut.Code
					respTopic.Partitions = append(respTopic.Partitions, respPart)
				}
				resp.Topics = append(resp.Topics, respTopic)
			}
			return resp, nil, true
		case *kmsg.ShareFetchRequest:
			hasAcks := false
			for _, rt := range req.Topics {
				for _, rp := range rt.Partitions {
					if len(rp.AcknowledgementBatches) > 0 {
						hasAcks = true
						break
					}
				}
			}
			if !hasAcks {
				intercepted.Store(false) // not an ack request, retry
				return nil, nil, false
			}
			resp := req.ResponseKind().(*kmsg.ShareFetchResponse)
			for _, rt := range req.Topics {
				respTopic := kmsg.NewShareFetchResponseTopic()
				respTopic.TopicID = rt.TopicID
				for _, rp := range rt.Partitions {
					respPart := kmsg.NewShareFetchResponseTopicPartition()
					respPart.Partition = rp.Partition
					respPart.AcknowledgeErrorCode = kerr.RequestTimedOut.Code
					respTopic.Partitions = append(respTopic.Partitions, respPart)
				}
				resp.Topics = append(resp.Topics, respTopic)
			}
			return resp, nil, true
		}
		intercepted.Store(false)
		return nil, nil, false
	}
	c.ControlKey(int16(kmsg.ShareAcknowledge), injectRetryableAckErr)
	c.ControlKey(int16(kmsg.ShareFetch), injectRetryableAckErr)

	// FlushAcks triggers a standalone ShareAcknowledge or the acks
	// piggyback on the next ShareFetch -- either way the control
	// intercepts and returns a retryable error, causing requeue.
	if err := cl1.FlushAcks(ctx); err != nil {
		t.Fatalf("FlushAcks should return nil for retryable ack errors: %v", err)
	}
	if !intercepted.Load() {
		t.Fatal("no ack request was intercepted")
	}

	// FlushAcks already waited for the re-queued acks to be delivered
	// (the control was one-shot, so the second send succeeded). cl1
	// is fully drained at this point.

	// Consumer 2: should see 0 records since all acks were re-queued and
	// delivered via piggybacked ShareFetch. With FetchMaxWait(50ms), any
	// redelivery would arrive within a few cycles.
	cl2 := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ShareGroup(group),
		kgo.FetchMaxWait(50*time.Millisecond),
	)

	ctx2, cancel2 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel2()
	var got2 int
	for ctx2.Err() == nil {
		fetches := cl2.PollFetches(ctx2)
		got2 += len(fetches.Records())
	}
	if got2 > 0 {
		t.Errorf("consumer 2: expected 0 records after re-queued acks, got %d", got2)
	}
}

// TestShareGroupFencedLeaderEpochMove verifies that FENCED_LEADER_EPOCH
// with a CurrentLeader hint in a ShareFetch partition response triggers
// the same proactive cursor move as NOT_LEADER_FOR_PARTITION. A producer
// goroutine runs concurrently with the consumer so -race can catch data
// races in the move + ack + heartbeat paths.
func TestShareGroupFencedLeaderEpochMove(t *testing.T) {
	t.Parallel()
	topic := "share-fenced-epoch"
	c := newCluster(t,
		NumBrokers(2),
		SeedTopics(1, topic),
	)

	origLeader := c.LeaderFor(topic, 0)
	newLeader := int32(1)
	if origLeader == 1 {
		newLeader = 0
	}

	// Producer.
	pcl := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))

	// Share consumer.
	// MetadataMinAge delays only debounced metadata updates, such as the
	// one a share source's backoff asks for. Keep it short so that one of
	// those reaches the broker and the hook below counts it: after the
	// move, the count must stay at zero.
	var metas metadataCounter
	scl := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ShareGroup("share-fenced-epoch-test"),
		kgo.MetadataMinAge(10*time.Millisecond),
		kgo.WithHooks(&metas),
	)

	// Empty poll to establish the group (SPSO defaults to "latest").
	emptyCtx, emptyCancel := context.WithTimeout(context.Background(), time.Second)
	scl.PollFetches(emptyCtx)
	emptyCancel()

	// Produce initial records and consume them to establish a session.
	for i := range 5 {
		r := &kgo.Record{Value: []byte(strconv.Itoa(i))}
		if err := pcl.ProduceSync(context.Background(), r).FirstErr(); err != nil {
			t.Fatalf("produce: %v", err)
		}
	}
	ctx1, cancel1 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel1()
	// Consume every initial record: a source with buffered records sends
	// no fetch until they are polled, and the pause below needs one.
	var initial int
	for initial < 5 && ctx1.Err() == nil {
		recs := scl.PollFetches(ctx1).Records()
		for _, r := range recs {
			r.Ack(kgo.AckAccept)
		}
		initial += len(recs)
	}
	if initial < 5 {
		t.Fatal("timed out consuming initial records")
	}
	if err := scl.FlushAcks(ctx1); err != nil {
		t.Fatalf("commit acks: %v", err)
	}

	// Answer the old leader's first ShareFetch for the partition after the
	// move with FENCED_LEADER_EPOCH and a hint to the new leader. A fetch
	// parked at the old leader when the move happens gets kfake's own
	// NOT_LEADER hint instead, so pause the topic first: the client
	// forgets the partition from the old leader's session and parks
	// nothing there, and the first fetch after the resume re-adds it.
	metasBefore := metas.n.Load()
	ti := c.TopicInfo(topic)
	var forgot, injected atomic.Bool
	c.ControlKey(78, func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		if c.CurrentNode() != origLeader {
			return nil, nil, false
		}
		req := kreq.(*kmsg.ShareFetchRequest)
		for _, ft := range req.ForgottenTopicsData {
			if ft.TopicID == ti.TopicID && slices.Contains(ft.Partitions, 0) {
				forgot.Store(true)
			}
		}
		for _, rt := range req.Topics {
			if rt.TopicID != ti.TopicID {
				continue
			}
			for _, rp := range rt.Partitions {
				if rp.Partition != 0 || !injected.CompareAndSwap(false, true) {
					continue
				}
				// Apply the request to kfake's session as its handler
				// would have, so the client's next request here carries
				// the epoch kfake expects. Otherwise that request fails
				// with INVALID_SHARE_SESSION_EPOCH, and the metadata
				// count below would measure that failure's path too.
				key := shareSessionKey{group: *req.GroupID, memberID: *req.MemberID, broker: origLeader}
				if _, ec := c.shareGroups.updateSession(key, req.ShareSessionEpoch, req.Topics, req.ForgottenTopicsData); ec != 0 {
					t.Errorf("update share session: %v", kerr.ErrorForCode(ec))
				}
				resp := req.ResponseKind().(*kmsg.ShareFetchResponse)
				st := kmsg.NewShareFetchResponseTopic()
				st.TopicID = ti.TopicID
				sp := kmsg.NewShareFetchResponseTopicPartition()
				sp.Partition = 0
				sp.ErrorCode = kerr.FencedLeaderEpoch.Code
				sp.CurrentLeader.LeaderID = newLeader
				sp.CurrentLeader.LeaderEpoch = 1
				st.Partitions = append(st.Partitions, sp)
				resp.Topics = append(resp.Topics, st)
				// The client uses the hint only with the leader's endpoint.
				ne := kmsg.NewShareFetchResponseNodeEndpoint()
				ne.NodeID = newLeader
				ne.Host, ne.Port = c.bs[newLeader].hostport()
				ne.Rack = &brokerRack
				resp.NodeEndpoints = append(resp.NodeEndpoints, ne)
				return resp, nil, true
			}
		}
		return nil, nil, false
	})
	scl.PauseFetchTopics(topic)
	waitFor(t, 5*time.Second, "partition never forgotten after pause", forgot.Load)
	if err := c.MoveTopicPartition(topic, 0, newLeader); err != nil {
		t.Fatalf("move: %v", err)
	}
	scl.ResumeFetchTopics(topic)

	// Start a concurrent producer that feeds records while the
	// consumer is dealing with the fenced leader epoch and cursor
	// move. This exercises the move + heartbeat + ack paths under
	// -race (internal goroutines: per-source fetch workers, heartbeat
	// loop, metadata updater).
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	var produceDone sync.WaitGroup
	produceDone.Add(1)
	go func() {
		defer produceDone.Done()
		for i := range 20 {
			r := &kgo.Record{Value: []byte(strconv.Itoa(i + 100))}
			if err := pcl.ProduceSync(ctx2, r).FirstErr(); err != nil {
				return
			}
		}
	}()

	// Single consumer goroutine: poll, ack, commit in a loop until
	// we've consumed enough records from the new leader.
	var got int
	for got < 20 && ctx2.Err() == nil {
		fetches := scl.PollFetches(ctx2)
		recs := fetches.Records()
		if len(recs) == 0 {
			continue
		}
		for _, r := range recs {
			r.Ack(kgo.AckAccept)
		}
		got += len(recs)
		_ = scl.FlushAcks(ctx2)
	}
	produceDone.Wait()

	if got < 20 {
		t.Fatalf("expected at least 20 records after fenced leader epoch move, got %d", got)
	}
	if !injected.Load() {
		t.Fatal("FENCED_LEADER_EPOCH was never injected")
	}
	if n := metas.n.Load() - metasBefore; n > 0 {
		t.Errorf("the client sent %d metadata requests after the move; the hint alone should move the cursor", n)
	}
}

// TestShareGroupFetchCascade verifies that when a full-fetch slot fails
// (broker returns a transport error), the slot cascades to the next
// source rather than returning empty to the user. Subtests exercise
// different MaxConcurrentFetches values against 3 brokers.
func TestShareGroupFetchCascade(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name          string
		maxConcurrent int
		// failPartitions are partitions whose brokers always fail.
		// With 5 partitions on 5 brokers (1:1), failing a
		// partition fails exactly that broker.
		failPartitions []int32
	}{
		// 1 slot, 1 failing broker.
		{"one_slot", 1, []int32{0}},

		// 2 slots, 2 failing brokers. By pigeonhole (2 slots,
		// 3 healthy sources out of 5), at least one slot starts
		// on a failing broker and must cascade.
		{"two_slots", 2, []int32{0, 1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			testShareGroupFetchCascade(t, tt.maxConcurrent, tt.failPartitions)
		})
	}
}

func testShareGroupFetchCascade(t *testing.T, maxConcurrent int, failPartitions []int32) {
	topic := "share-cascade-" + strconv.Itoa(maxConcurrent)
	group := "share-test-cascade-" + strconv.Itoa(maxConcurrent)

	// 5 partitions on 5 brokers: 1 partition per broker, so each
	// broker is a source. Failing a partition fails exactly one broker.
	c := newCluster(t, NumBrokers(5), SeedTopics(5, topic), BrokerConfigs(map[string]string{
		"group.share.heartbeat.interval.ms": "100",
	}))

	admin := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))

	c.SetGroupConfigs(group, map[string]string{"share.auto.offset.reset": "earliest"})
	produceNStrings(t, admin, topic, 60)

	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ShareGroup(group),
		kgo.MaxConcurrentFetches(maxConcurrent),
		kgo.RetryBackoffFn(func(int) time.Duration { return 50 * time.Millisecond }),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Consume a few records first to ensure all partitions are
	// assigned and sessions established on all brokers.
	var warmup int
	for warmup < 3 && ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		for _, r := range fetches.Records() {
			r.Ack(kgo.AckAccept)
			warmup++
		}
	}
	if warmup < 3 {
		t.Fatalf("warmup: expected at least 3, got %d", warmup)
	}
	if err := cl.FlushAcks(ctx); err != nil {
		t.Fatalf("warmup commit: %v", err)
	}

	// Now inject failures. Sessions are already established so
	// the cascade can find healthy brokers.
	failSet := make(map[int32]bool)
	for _, p := range failPartitions {
		failSet[p] = true
	}

	var intercepted atomic.Int64
	c.ControlKey(78, func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := kreq.(*kmsg.ShareFetchRequest)

		hasFailing := false
		for _, rt := range req.Topics {
			for _, p := range rt.Partitions {
				if failSet[p.Partition] {
					hasFailing = true
				}
			}
		}
		if !hasFailing {
			return nil, nil, false
		}

		intercepted.Add(1)
		return nil, errors.New("injected broker failure"), true
	})

	// Produce fresh records after warmup so there's data to fetch.
	produceNStrings(t, admin, topic, 60)

	// We should get records from healthy partitions despite failing
	// brokers, because the cascade promotes the next source.
	var got int
	for got < 5 && ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		for _, r := range fetches.Records() {
			r.Ack(kgo.AckAccept)
			got++
		}
	}
	if got < 5 {
		t.Fatalf("expected at least 5 records via cascade (maxConcurrent=%d, failing=%v), got %d (intercepted %d)",
			maxConcurrent, failPartitions, got, intercepted.Load())
	}
	t.Logf("got %d records, intercepted %d fetches to failing partitions", got, intercepted.Load())
}

// TestUnreleasedInstanceIDCapFires verifies that kgo's KIP-848 manage loop
// caps consecutive UnreleasedInstanceID errors at 3 on initialJoin, then
// surfaces the error to the user as an *ErrGroupSession wrapping
// UnreleasedInstanceID.
func TestUnreleasedInstanceIDCapFires(t *testing.T) {
	t.Parallel()
	topic := "t848-unreleased-cap"
	group := "g848-unreleased-cap"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))

	initialJoinAttempts := c.Fault(Fault{
		Keys:  []kmsg.Key{kmsg.ConsumerGroupHeartbeat},
		Err:   kerr.UnreleasedInstanceID,
		Count: -1,
		When:  isInitialJoin,
	})

	consumer := newClient848(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.InstanceID("test-cap-instance"),
	)

	// Poll with a timeout long enough for the 3 retries + cap fire +
	// manageFailWait to inject the error. The default retry backoff is
	// ~250ms, ~500ms, ~1s for the 3 retries, plus the 4th attempt that
	// triggers the cap. 10s is generous.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var sawErr bool
	for !sawErr && ctx.Err() == nil {
		fs := consumer.PollFetches(ctx)
		fs.EachError(func(_ string, _ int32, err error) {
			if gs, ok := errors.AsType[*kgo.ErrGroupSession](err); ok && errors.Is(gs.Err, kerr.UnreleasedInstanceID) {
				sawErr = true
			}
		})
	}
	if !sawErr {
		t.Fatal("expected *ErrGroupSession wrapping UnreleasedInstanceID, but it was never surfaced")
	}

	attempts := initialJoinAttempts.Hits()
	if attempts < 4 {
		t.Fatalf("expected >= 4 initialJoin attempts (3 retries + cap fire), got %d", attempts)
	}
	t.Logf("initialJoin attempts seen by ControlKey: %d", attempts)
}

// TestUnreleasedInstanceIDRaceResolves verifies that when the
// UnreleasedInstanceID error resolves within the retry budget (< 3), the
// consumer successfully joins the group and consumes records with no error
// visible to the user.
func TestUnreleasedInstanceIDRaceResolves(t *testing.T) {
	t.Parallel()
	topic := "t848-unreleased-race"
	group := "g848-unreleased-race"
	nRecords := 10

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	producer := newClient848(t, c, kgo.DefaultProduceTopic(topic))
	produceNStrings(t, producer, topic, nRecords)

	// The first two joins fail; the third reaches the real handler.
	initialJoinAttempts := c.Fault(Fault{
		Keys:  []kmsg.Key{kmsg.ConsumerGroupHeartbeat},
		Err:   kerr.UnreleasedInstanceID,
		Count: 2,
		When:  isInitialJoin,
	})

	consumer := newClient848(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.InstanceID("test-race-instance"),
	)

	// The consumer should recover and consume all records. Use a generous
	// timeout to allow for the 2 backoff cycles before the successful join.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var records []*kgo.Record
	for len(records) < nRecords && ctx.Err() == nil {
		fs := consumer.PollFetches(ctx)
		fs.EachError(func(_ string, _ int32, err error) {
			if gs, ok := errors.AsType[*kgo.ErrGroupSession](err); ok && errors.Is(gs.Err, kerr.UnreleasedInstanceID) {
				t.Fatalf("UnreleasedInstanceID should NOT have been surfaced, but got: %v", err)
			}
		})
		fs.EachRecord(func(r *kgo.Record) {
			records = append(records, r)
		})
	}
	if len(records) != nRecords {
		t.Fatalf("expected %d records, got %d", nRecords, len(records))
	}
	t.Logf("consumed %d records after %d initialJoin attempts", len(records), initialJoinAttempts.Hits())
}

// TestConsumeRecordHeaders ensures that records with differing header counts
// in the same batch each round-trip with their own headers, and never with a
// neighboring record's.
func TestConsumeRecordHeaders(t *testing.T) {
	t.Parallel()
	topic := "t-record-headers"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	producer := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
	consumer := newPlainClient(t, c,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			topic: {0: kgo.NewOffset().At(0)},
		}),
	)

	// Mix 0-header and multi-header records. Tag each header with its
	// record index so cross-record aliasing surfaces as a content
	// mismatch, not a silent pass.
	const nRecords = 5
	recs := make([]*kgo.Record, nRecords)
	for i := range recs {
		hdrs := make([]kgo.RecordHeader, i)
		for j := range hdrs {
			hdrs[j] = kgo.RecordHeader{
				Key:   fmt.Sprintf("r%d-k%d", i, j),
				Value: []byte(fmt.Sprintf("r%d-v%d", i, j)),
			}
		}
		recs[i] = &kgo.Record{
			Value:   []byte(strconv.Itoa(i)),
			Headers: hdrs,
		}
	}
	produceSync(t, producer, recs...)

	got := consumeN(t, consumer, nRecords, 5*time.Second)

	for i, r := range got {
		if string(r.Value) != strconv.Itoa(i) {
			t.Fatalf("record %d: value %q != %q", i, r.Value, strconv.Itoa(i))
		}
		if len(r.Headers) != i {
			t.Fatalf("record %d: header count %d != %d", i, len(r.Headers), i)
		}
		for j, h := range r.Headers {
			wantK := fmt.Sprintf("r%d-k%d", i, j)
			wantV := fmt.Sprintf("r%d-v%d", i, j)
			if h.Key != wantK || string(h.Value) != wantV {
				t.Fatalf("record %d header %d: got (%q,%q) want (%q,%q)",
					i, j, h.Key, h.Value, wantK, wantV)
			}
		}
	}
}

// testRecordPool is a deterministically-reusing PoolRecords. The first
// slice we see is cached and handed back on every subsequent GetRecords
// whose size fits -- so the []Record memory for batch 1 becomes the
// same memory for batch 2. This reproduces the pool-reuse aliasing
// scenario that motivates the lastPolledSlabs identity check.
type testRecordPool struct {
	mu   sync.Mutex
	recs []kgo.Record
}

func (p *testRecordPool) GetRecords(n int) []kgo.Record {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cap(p.recs) >= n {
		r := p.recs[:n]
		p.recs = nil
		return r
	}
	return make([]kgo.Record, 0, n)
}

func (p *testRecordPool) PutRecords(r []kgo.Record) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cap(r) > cap(p.recs) {
		p.recs = r
	}
}

// TestShareGroupRecyclePoolAliasing guards against the pool-reuse
// aliasing bug where calling Record.Recycle without Ack, combined with
// a PoolRecords that hands the same []Record back on the next fetch,
// would cause finalizePreviousPoll to silently auto-accept the NEW
// batch's records via aliased *Record pointers -- overriding the
// user's subsequent explicit Ack. The fix materializes the minimum
// ack state (slab + state pointer + offset) in sc.lastPolled so
// finalize never dereferences the aliased *Record, eliminating both
// the logical aliasing AND the underlying r.Context read/write data
// race.
//
// Correct behavior observed on the wire:
//
//   - Batch 1 offsets: AckAccept (finalize auto-accepts records the
//     user neither Acked nor Rejected, per the next-poll contract).
//   - Batch 2 offsets: AckReject (user's explicit intent preserved).
//
// Buggy behavior would show AckAccept for batch 2 offsets.
func TestShareGroupRecyclePoolAliasing(t *testing.T) {
	t.Parallel()
	topic, group := "share-pool-reuse", "share-pool-reuse-g"
	c := newCluster(t, SeedTopics(1, topic))

	admin := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
	c.SetGroupConfigs(group, map[string]string{"share.auto.offset.reset": "earliest"})

	pool := &testRecordPool{}
	consumer := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ShareGroup(group),
		kgo.WithPools(pool),
		kgo.FetchMaxWait(100*time.Millisecond),
	)

	// Observe per-offset ack types on the wire (from both standalone
	// ShareAcknowledge and piggybacked ShareFetch ack batches). Pass
	// through so the cluster handles them normally.
	type ackObs struct {
		offset int64
		at     int8
	}
	var (
		ackMu    sync.Mutex
		observed []ackObs
	)
	captureBatches := func(bs []kmsg.ShareAcknowledgeRequestTopicPartitionAcknowledgementBatch) {
		ackMu.Lock()
		defer ackMu.Unlock()
		for _, b := range bs {
			if len(b.AcknowledgeTypes) == 1 {
				for off := b.FirstOffset; off <= b.LastOffset; off++ {
					observed = append(observed, ackObs{offset: off, at: b.AcknowledgeTypes[0]})
				}
			} else {
				for i, at := range b.AcknowledgeTypes {
					observed = append(observed, ackObs{offset: b.FirstOffset + int64(i), at: at})
				}
			}
		}
	}
	c.ControlKey(int16(kmsg.ShareAcknowledge), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		req := kreq.(*kmsg.ShareAcknowledgeRequest)
		for _, rt := range req.Topics {
			for _, rp := range rt.Partitions {
				captureBatches(rp.AcknowledgementBatches)
			}
		}
		c.KeepControl()
		return nil, nil, false
	})
	c.ControlKey(int16(kmsg.ShareFetch), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		req := kreq.(*kmsg.ShareFetchRequest)
		for _, rt := range req.Topics {
			for _, rp := range rt.Partitions {
				if len(rp.AcknowledgementBatches) > 0 {
					// ShareFetch and ShareAcknowledge share the same
					// AcknowledgementBatch wire shape; reinterpret.
					reshaped := make([]kmsg.ShareAcknowledgeRequestTopicPartitionAcknowledgementBatch, len(rp.AcknowledgementBatches))
					for i, b := range rp.AcknowledgementBatches {
						reshaped[i] = kmsg.ShareAcknowledgeRequestTopicPartitionAcknowledgementBatch{
							FirstOffset:      b.FirstOffset,
							LastOffset:       b.LastOffset,
							AcknowledgeTypes: b.AcknowledgeTypes,
						}
					}
					captureBatches(reshaped)
				}
			}
		}
		c.KeepControl()
		return nil, nil, false
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Batch 1 (offsets 0..2): produce, poll, Recycle all without Acking.
	produceNStrings(t, admin, topic, 3)
	var batch1 []*kgo.Record
	for len(batch1) < 3 {
		fs := consumer.PollFetches(ctx)
		fs.EachRecord(func(r *kgo.Record) { batch1 = append(batch1, r) })
	}
	batch1Addrs := []*kgo.Record{batch1[0], batch1[1], batch1[2]}
	for _, r := range batch1 {
		r.Recycle()
	}

	// Batch 2 (offsets 3..5): produce and let the source loop fetch
	// into the re-used pooled slice, aliasing batch 1's memory.
	produceNStrings(t, admin, topic, 3)
	time.Sleep(500 * time.Millisecond)

	var batch2 []*kgo.Record
	for len(batch2) < 3 {
		fs := consumer.PollFetches(ctx)
		fs.EachRecord(func(r *kgo.Record) { batch2 = append(batch2, r) })
	}

	// Sanity: confirm the pool reused the slice so batch 2's
	// *Record pointers coincide with batch 1's (proving we are
	// exercising the aliasing path).
	aliased := 0
	for _, r := range batch2 {
		for _, ba := range batch1Addrs {
			if r == ba {
				aliased++
				break
			}
		}
	}
	if aliased != 3 {
		t.Fatalf("pool did not reuse memory; aliased=%d want 3 (bug repro setup failed)", aliased)
	}

	// Explicit Reject of batch 2.
	for _, r := range batch2 {
		r.Ack(kgo.AckReject)
	}
	if err := consumer.FlushAcks(ctx); err != nil {
		t.Fatalf("FlushAcks: %v", err)
	}

	ackMu.Lock()
	defer ackMu.Unlock()
	byOffset := make(map[int64]kgo.AckStatus, len(observed))
	for _, o := range observed {
		byOffset[o.offset] = kgo.AckStatus(o.at)
	}
	// Batch 1 (offsets 0..2) must appear as Accept (auto-accepted
	// by finalizePreviousPoll per the documented contract).
	for _, off := range []int64{0, 1, 2} {
		if got := byOffset[off]; got != kgo.AckAccept {
			t.Errorf("batch 1 offset %d: got ack=%v, want AckAccept (finalize auto-accept)", off, got)
		}
	}
	// Batch 2 (offsets 3..5) must appear as Reject. The bug would
	// manifest here as AckAccept, meaning finalize silently
	// auto-accepted via the aliased pointer and the user's
	// explicit Ack(AckReject) was dropped.
	for _, off := range []int64{3, 4, 5} {
		if got := byOffset[off]; got != kgo.AckReject {
			t.Errorf("batch 2 offset %d: got ack=%v, want AckReject (pool-reuse aliasing regression?)", off, got)
		}
	}
}

// TestCommitFatalMemberErrorTriggersRejoin verifies that a classic
// (non-848) group member rejoins immediately when an OffsetCommit
// returns an error meaning the broker no longer recognizes the member.
// Without the fix, the consumer would zombie along (consuming but
// unable to commit) until the heartbeat loop noticed the dead session
// up to a heartbeat interval later.
//
// If the rejoin's JoinGroup also returns UNKNOWN_MEMBER_ID, the group
// removed the member, and the partitions it still owns must be lost
// rather than kept across a rejoin under a new member ID.
func TestCommitFatalMemberErrorTriggersRejoin(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		err     *kerr.Error
		joinErr *kerr.Error
	}{
		{"UnknownMemberID", kerr.UnknownMemberID, nil},
		{"IllegalGeneration", kerr.IllegalGeneration, nil},
		{"UnknownMemberIDJoin", kerr.UnknownMemberID, kerr.UnknownMemberID},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			topic := "t-commit-fatal-" + test.name
			group := "g-commit-fatal-" + test.name
			const nRecords = 10

			c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
			produceNStrings(t, newPlainClient(t, c), topic, nRecords)

			cl := newPlainClient(t, c,
				kgo.ConsumeTopics(topic),
				kgo.ConsumerGroup(group),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
				kgo.FetchMaxWait(250*time.Millisecond),
				kgo.DisableAutoCommit(),
			)
			consumeN(t, cl, nRecords, 10*time.Second)

			// Count JoinGroups to observe the rejoin; the group is
			// stable now, so any join from here on is the rejoin.
			joins := c.Fault(Fault{Keys: []kmsg.Key{kmsg.JoinGroup}, Observe: true, Count: -1})
			if test.joinErr != nil {
				c.Fault(Fault{Keys: []kmsg.Key{kmsg.JoinGroup}, Err: test.joinErr})
			}
			c.Fault(Fault{Keys: []kmsg.Key{kmsg.OffsetCommit}, Err: test.err})

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cl.CommitUncommittedOffsets(ctx) // fails with the injected error; the fix reacts to it

			if err := joins.Wait(ctx, 1); err != nil {
				t.Fatal("timed out waiting for a rejoin after a fatal commit error")
			}

			// Losing the partitions surfaces the join error once.
			for test.joinErr != nil {
				err := cl.PollFetches(ctx).Err()
				if gs, ok := errors.AsType[*kgo.ErrGroupSession](err); ok && errors.Is(gs.Err, test.joinErr) {
					break
				}
				if ctx.Err() != nil {
					t.Fatal("timed out waiting for the lost group session to surface")
				}
			}

			// The member must fully recover: new records are consumable
			// and committable after the rejoin. A lost partition
			// resumes from the committed offset, and nothing was
			// committed.
			produceNStrings(t, newPlainClient(t, c), topic, nRecords)
			want := nRecords
			if test.joinErr != nil {
				want = 2 * nRecords
			}
			if got := consumeN(t, cl, want, 15*time.Second); len(got) != want {
				t.Fatalf("expected %d records after recovery, got %d", want, len(got))
			}
			if err := cl.CommitUncommittedOffsets(context.Background()); err != nil {
				t.Fatalf("commit after recovery: %v", err)
			}
		})
	}
}

// compactRec is one produced record. An empty key produces a null key, and
// the tombstoneVal value produces a nil value, which is also how a surviving
// tombstone reads back in want.
type compactRec struct{ key, val string }

const tombstoneVal = "<tombstone>"

// TestCompact drives log compaction. Every batch is one ProduceSync, so a
// batch of several records lands on the wire as one record batch; the last
// batch is the active segment, which compaction never touches. Compaction
// never moves the log start offset.
func TestCompact(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		configs   map[string]string
		batches   [][]compactRec
		again     [][]compactRec // produced after the first Compact, then compacted again
		txn       [][]compactRec // produced in a transaction open across Compact, which aborts after it
		after     [][]compactRec // produced while txn is open
		keyless   bool           // the topic turns compacted after batches, so a batch can lack a key
		firstAge  time.Duration  // how old the first record of each batch is
		at        kgo.Offset
		want      map[string]string
		wantFirst string // key=value of the first record read, for a case that pins the order
	}{
		{
			// Superseded keys drop; the active segment stays.
			name:    "dedup",
			batches: [][]compactRec{{{"a", "1"}}, {{"b", "2"}}, {{"a", "3"}}, {{"c", "4"}}, {{"b", "5"}}},
			at:      kgo.NewOffset().AtStart(),
			want:    map[string]string{"a": "3", "b": "5", "c": "4"},
		},
		{
			// A record written before the topic turned compacted can
			// lack a key, and compaction drops it.
			name:    "null-key",
			keyless: true,
			batches: [][]compactRec{{{"a", "1"}}, {{"", "no-key"}}, {{"b", "2"}}},
			at:      kgo.NewOffset().AtStart(),
			want:    map[string]string{"a": "1", "b": "2"},
		},
		{
			// A topic of one batch is all active segment: compaction is a no-op.
			name:    "active-segment",
			batches: [][]compactRec{{{"only", "one"}}},
			at:      kgo.NewOffset().AtStart(),
			want:    map[string]string{"only": "one"},
		},
		{
			// delete.retention.ms 0 expires the tombstone, so both k records go.
			name:    "tombstone-expired",
			configs: map[string]string{"delete.retention.ms": "0"},
			batches: [][]compactRec{{{"k", "v"}}, {{"k", tombstoneVal}}, {{"other", "x"}}},
			at:      kgo.NewOffset().AtStart(),
			want:    map[string]string{"other": "x"},
		},
		{
			// The default delete.retention.ms is 24h, so the tombstone stays.
			name:    "tombstone-retained",
			batches: [][]compactRec{{{"k", "v"}}, {{"k", tombstoneVal}}, {{"other", "x"}}},
			at:      kgo.NewOffset().AtStart(),
			want:    map[string]string{"k": tombstoneVal, "other": "x"},
		},
		{
			// The tombstone is new, but its batch began 30 days ago, which
			// is past an int32 of milliseconds.
			name:     "tombstone-retained-long-batch",
			firstAge: 30 * 24 * time.Hour,
			batches:  [][]compactRec{{{"k", "v"}, {"k", tombstoneVal}}, {{"other", "x"}}},
			at:       kgo.NewOffset().AtStart(),
			want:     map[string]string{"k": tombstoneVal, "other": "x"},
		},
		{
			// Compaction leaves a hole at offset 0. A fetch of offset 0 has
			// to skip forward to the next batch it still has.
			name:      "offset-gaps",
			batches:   [][]compactRec{{{"a", "old"}}, {{"a", "new"}}, {{"b", "val"}}},
			at:        kgo.NewOffset().At(0),
			want:      map[string]string{"a": "new", "b": "val"},
			wantFirst: "a=new",
		},
		{
			// Only some records of a batch survive, so the batch is rebuilt:
			// re-encoded, re-CRCed, offset deltas redone.
			name:    "multi-record-batch",
			batches: [][]compactRec{{{"a", "old"}, {"b", "keep"}, {"c", "old"}}, {{"a", "new"}, {"c", "new"}}, {{"d", "active"}}},
			at:      kgo.NewOffset().AtStart(),
			want:    map[string]string{"a": "new", "b": "keep", "c": "new", "d": "active"},
		},
		{
			// The second pass has to decode the batches the first pass wrote.
			name:    "double-compaction",
			batches: [][]compactRec{{{"a", "v1"}}, {{"a", "v2"}}, {{"b", "v1"}}},
			again:   [][]compactRec{{{"a", "v3"}}, {{"c", "v1"}}},
			at:      kgo.NewOffset().AtStart(),
			want:    map[string]string{"a": "v3", "b": "v1", "c": "v1"},
		},
		{
			// Nothing at or past the LSO is cleaned: the open
			// transaction's record must not supersede the committed
			// one, which survives the abort.
			name:    "open-txn",
			batches: [][]compactRec{{{"a", "committed"}}},
			txn:     [][]compactRec{{{"a", "aborted"}}},
			after:   [][]compactRec{{{"b", "x"}}, {{"c", "active"}}},
			at:      kgo.NewOffset().AtStart(),
			want:    map[string]string{"a": "committed", "b": "x", "c": "active"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic := "compact-" + tc.name
			c := newCluster(t, NumBrokers(1))
			cl := newPlainClient(t, c, kgo.RecordPartitioner(kgo.ManualPartitioner()))

			configs := map[string]string{"cleanup.policy": "compact"}
			if tc.keyless {
				configs["cleanup.policy"] = "delete"
			}
			maps.Copy(configs, tc.configs)
			if err := c.CreateTopic(topic, 1, configs); err != nil {
				t.Fatal(err)
			}

			produce := func(cl *kgo.Client, batches [][]compactRec) {
				for _, batch := range batches {
					var rs []*kgo.Record
					for _, cr := range batch {
						r := &kgo.Record{Topic: topic, Partition: 0, Value: []byte(cr.val)}
						if cr.key != "" {
							r.Key = []byte(cr.key)
						}
						if cr.val == tombstoneVal {
							r.Value = nil
						}
						if len(rs) == 0 {
							r.Timestamp = time.Now().Add(-tc.firstAge)
						}
						rs = append(rs, r)
					}
					produceSync(t, cl, rs...)
				}
			}
			produce(cl, tc.batches)
			if tc.keyless {
				c.admin(func() { c.data.tcfgs[topic]["cleanup.policy"] = kmsg.StringPtr("compact") })
			}
			var txn *kgo.Client
			if tc.txn != nil {
				txn = newPlainClient(t, c, kgo.TransactionalID(topic), kgo.RecordPartitioner(kgo.ManualPartitioner()))
				if err := txn.BeginTransaction(); err != nil {
					t.Fatal(err)
				}
				produce(txn, tc.txn)
				produce(cl, tc.after)
			}
			c.Compact()
			if txn != nil {
				if err := txn.EndTransaction(context.Background(), kgo.TryAbort); err != nil {
					t.Fatal(err)
				}
			}
			if tc.again != nil {
				produce(cl, tc.again)
				c.Compact()
			}
			if start := c.PartitionInfo(topic, 0).LogStartOffset; start != 0 {
				t.Fatalf("log start offset %d after compaction, want 0", start)
			}

			consumer := newPlainClient(t, c,
				kgo.ConsumeTopics(topic),
				kgo.ConsumeResetOffset(tc.at),
				kgo.FetchIsolationLevel(kgo.ReadCommitted()),
			)
			records := consumeN(t, consumer, len(tc.want), 5*time.Second)
			got := make(map[string]string)
			for _, r := range records {
				v := string(r.Value)
				if r.Value == nil {
					v = tombstoneVal
				}
				got[string(r.Key)] = v
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got keys %v, want %v", got, tc.want)
			}
			for k, wv := range tc.want {
				if got[k] != wv {
					t.Fatalf("key %q: want %q, got %q (all: %v)", k, wv, got[k], got)
				}
			}
			if tc.wantFirst != "" {
				if first := string(records[0].Key) + "=" + string(records[0].Value); first != tc.wantFirst {
					t.Fatalf("first record %s, want %s", first, tc.wantFirst)
				}
			}
		})
	}
}

// TestRetention drives retention: log.cleaner.backoff.ms drives the ticker,
// and ApplyRetention forces a pass without waiting for it.
func TestRetention(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		brokerCfg    map[string]string
		alter        map[string]string // broker configs altered after the topic exists
		topicCfg     map[string]string
		first        []string
		sleep        time.Duration
		rest         []string // produced after the sleep, so retention leaves them
		apply        bool     // false leaves the pass to the cleaner ticker
		wantStart    int64    // minimum logStartOffset
		keepAll      bool     // retention must leave logStartOffset at 0
		wantSurvivor string   // "" skips the read back
	}{
		{
			name:         "time",
			topicCfg:     map[string]string{"retention.ms": "100"},
			first:        []string{"old1", "old2"},
			sleep:        150 * time.Millisecond,
			rest:         []string{"new"},
			apply:        true,
			wantStart:    2,
			wantSurvivor: "new",
		},
		{
			// A single record batch is about 70 bytes, so 100 leaves the last.
			name:         "bytes",
			topicCfg:     map[string]string{"retention.bytes": "100"},
			first:        []string{"a", "b", "c"},
			apply:        true,
			wantStart:    2,
			wantSurvivor: "c",
		},
		{
			name:      "ticker",
			brokerCfg: map[string]string{"log.cleaner.backoff.ms": "50"},
			topicCfg:  map[string]string{"retention.ms": "1"},
			first:     []string{"old", "keep"},
			wantStart: 1,
		},
		{
			// Like Kafka, retention deletes only when cleanup.policy
			// includes delete.
			name:     "compact-only",
			topicCfg: map[string]string{"cleanup.policy": "compact", "retention.ms": "1"},
			first:    []string{"a", "b"},
			sleep:    50 * time.Millisecond,
			apply:    true,
			keepAll:  true,
		},
		{
			// Kafka accepts 0, which runs the cleaner without waiting.
			name:      "ticker-backoff-zero",
			brokerCfg: map[string]string{"log.cleaner.backoff.ms": "0"},
			topicCfg:  map[string]string{"retention.ms": "1"},
			first:     []string{"old", "keep"},
			wantStart: 1,
		},
		{
			// log.cleaner.backoff.ms is dynamic: the running ticker
			// takes the new interval.
			name:      "ticker-altered",
			alter:     map[string]string{"log.cleaner.backoff.ms": "50"},
			topicCfg:  map[string]string{"retention.ms": "1"},
			first:     []string{"old", "keep"},
			wantStart: 1,
		},
		{
			// No topic config: the ticker still runs, for the broker's
			// log.retention.ms, as Kafka's does for its 7 day default.
			name:      "ticker-broker-default",
			brokerCfg: map[string]string{"log.cleaner.backoff.ms": "50", "log.retention.ms": "1"},
			first:     []string{"old", "keep"},
			wantStart: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic := "retention-" + tc.name
			var opts []Opt
			if tc.brokerCfg != nil {
				opts = append(opts, BrokerConfigs(tc.brokerCfg))
			}
			c := newCluster(t, append(opts, NumBrokers(1))...)
			cl := newPlainClient(t, c)
			if err := c.CreateTopic(topic, 1, tc.topicCfg); err != nil {
				t.Fatal(err)
			}
			for k, v := range tc.alter {
				rs, err := kadm.NewClient(cl).AlterBrokerConfigs(context.Background(), []kadm.AlterConfig{{Name: k, Value: &v}})
				if err == nil {
					err = rs[0].Err
				}
				if err != nil {
					t.Fatal(err)
				}
			}

			// A compacted topic rejects records without a key.
			for _, v := range tc.first {
				produceSync(t, cl, &kgo.Record{Topic: topic, Key: []byte(v), Value: []byte(v)})
			}
			time.Sleep(tc.sleep)
			for _, v := range tc.rest {
				produceSync(t, cl, &kgo.Record{Topic: topic, Key: []byte(v), Value: []byte(v)})
			}
			if tc.apply {
				c.ApplyRetention()
			}

			pi := c.PartitionInfo(topic, 0)
			for start := time.Now(); !tc.apply && pi.LogStartOffset < tc.wantStart && time.Since(start) < 5*time.Second; {
				time.Sleep(10 * time.Millisecond)
				pi = c.PartitionInfo(topic, 0)
			}
			if pi.LogStartOffset < tc.wantStart {
				t.Fatalf("expected logStartOffset >= %d after retention, got %d", tc.wantStart, pi.LogStartOffset)
			}
			if tc.keepAll && pi.LogStartOffset != 0 {
				t.Fatalf("expected retention to keep everything, logStartOffset is %d", pi.LogStartOffset)
			}
			if tc.wantSurvivor == "" {
				return
			}
			consumer := newPlainClient(t, c,
				kgo.ConsumeTopics(topic),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			)
			records := consumeN(t, consumer, 1, 5*time.Second)
			if string(records[0].Value) != tc.wantSurvivor {
				t.Fatalf("expected %q, got %q", tc.wantSurvivor, string(records[0].Value))
			}
		})
	}
}

// offsetCommitVersions crosses a cluster that speaks OffsetCommit and
// OffsetFetch v10, which identify a topic by ID, with one capped at v9,
// which identifies it by name. A third cluster caps OffsetFetch at v7,
// which answers one group in top-level fields instead of in Groups.
var offsetCommitVersions = []struct {
	name string
	opts []Opt
}{
	{"v10", nil},
	{"v9", func() []Opt {
		v := kversion.Stable()
		v.SetMaxKeyVersion(8, 9) // OffsetCommit
		v.SetMaxKeyVersion(9, 9) // OffsetFetch
		return []Opt{MaxVersions(v)}
	}()},
	{"v7", func() []Opt {
		v := kversion.Stable()
		v.SetMaxKeyVersion(9, 7) // OffsetFetch
		return []Opt{MaxVersions(v)}
	}()},
}

// TestOffsetCommitTopicID commits an offset and reads it back through each
// API that can do so, against each cluster in offsetCommitVersions.
func TestOffsetCommitTopicID(t *testing.T) {
	t.Parallel()
	for _, api := range []struct {
		name string
		run  func(t *testing.T, c *Cluster, producer *kgo.Client, topic, group string)
	}{
		{"kadm", func(t *testing.T, c *Cluster, producer *kgo.Client, topic, group string) {
			adm := kadm.NewClient(producer)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			// Commit, read back, then commit again over the top.
			for _, at := range []int64{5, 10} {
				offsets := kadm.Offsets{}
				offsets.Add(kadm.Offset{Topic: topic, Partition: 0, At: at, LeaderEpoch: -1})
				rs, err := adm.CommitOffsets(ctx, group, offsets)
				if err != nil {
					t.Fatalf("commit offsets at %d failed: %v", at, err)
				}
				if err := rs.Error(); err != nil {
					t.Fatalf("commit offsets at %d response error: %v", at, err)
				}
				fetched, err := adm.FetchOffsets(ctx, group)
				if err != nil {
					t.Fatalf("fetch offsets after %d failed: %v", at, err)
				}
				o, ok := fetched.Lookup(topic, 0)
				if !ok {
					t.Fatalf("no committed offset found after commit at %d", at)
				}
				if o.At != at {
					t.Errorf("expected committed offset %d, got %d", at, o.At)
				}
			}

			// A client without topic IDs (Metadata below v10) commits
			// and fetches by name.
			noIDs := kversion.Stable()
			noIDs.SetMaxKeyVersion(int16(kmsg.Metadata), 9)
			adm = kadm.NewClient(newClient848(t, c, kgo.MaxVersions(noIDs)))
			offsets := kadm.Offsets{}
			offsets.Add(kadm.Offset{Topic: topic, Partition: 0, At: 15, LeaderEpoch: -1})
			if rs, err := adm.CommitOffsets(ctx, group, offsets); err != nil || rs.Error() != nil {
				t.Errorf("without topic IDs, commit failed: %v, %v", err, rs.Error())
			}
			fetched, err := adm.FetchOffsets(ctx, group)
			if o, _ := fetched.Lookup(topic, 0); err != nil || o.At != 15 {
				t.Errorf("without topic IDs, fetched offset %d (err %v), want 15", o.At, err)
			}
		}},

		{"kadm-by-id", func(t *testing.T, c *Cluster, producer *kgo.Client, topic, group string) {
			adm := kadm.NewClient(producer)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			meta, err := adm.Metadata(ctx, topic)
			if err != nil {
				t.Fatalf("metadata failed: %v", err)
			}
			td, ok := meta.Topics[topic]
			if !ok {
				t.Fatalf("topic %q not in metadata", topic)
			}
			topicID := td.ID

			os := kadm.OffsetsByID{}
			os.Add(kadm.Offset{TopicID: topicID, Partition: 0, At: 7, LeaderEpoch: -1})
			rs, err := adm.CommitOffsetsByID(ctx, group, os)
			if err != nil {
				t.Fatalf("commit by ID failed: %v", err)
			}
			if err := rs.Error(); err != nil {
				t.Fatalf("commit by ID response error: %v", err)
			}
			ro, ok := rs.Lookup(topicID, 0)
			if !ok {
				t.Fatal("no response for committed topic ID")
			}
			if ro.Err != nil {
				t.Fatalf("commit by ID partition error: %v", ro.Err)
			}

			fetched, err := adm.FetchOffsetsByID(ctx, group)
			if err != nil {
				t.Fatalf("fetch by ID failed: %v", err)
			}
			fo, ok := fetched.Lookup(topicID, 0)
			if !ok {
				t.Fatal("no fetched offset for topic ID")
			}
			if fo.At != 7 {
				t.Errorf("expected offset 7, got %d", fo.At)
			}
			if fo.TopicID != topicID {
				t.Errorf("expected TopicID %v, got %v", topicID, fo.TopicID)
			}
		}},

		// Below v8, kgo splits a fetch of many groups per group.
		{"kadm-many", func(t *testing.T, c *Cluster, producer *kgo.Client, topic, group string) {
			adm := kadm.NewClient(producer)
			os := kadm.Offsets{}
			os.Add(kadm.Offset{Topic: topic, Partition: 0, At: 7, LeaderEpoch: -1})
			if _, err := adm.CommitOffsets(context.Background(), "other", os); err != nil {
				t.Fatalf("commit failed: %v", err)
			}
			c.Fault(Fault{Keys: []kmsg.Key{kmsg.OffsetFetch}, Group: group, Err: kerr.GroupAuthorizationFailed, Count: -1})
			fetched := adm.FetchManyOffsets(context.Background(), "other", group)
			if len(fetched) != 2 || fetched["other"].Err != nil || !errors.Is(fetched[group].Err, kerr.GroupAuthorizationFailed) {
				t.Fatalf("fetched %v, want other without an error and %s with GROUP_AUTHORIZATION_FAILED", fetched, group)
			}
			if o, ok := fetched["other"].Fetched.Lookup(topic, 0); !ok || o.TopicID == (kadm.TopicID{}) {
				t.Errorf("other's offset for %s is %v (found %v), want it with a topic ID", topic, o, ok)
			}
		}},

		{"848-consumer", func(t *testing.T, c *Cluster, producer *kgo.Client, topic, group string) {
			consumer := newClient848(t, c,
				kgo.ConsumeTopics(topic),
				kgo.ConsumerGroup(group),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
				kgo.DisableAutoCommit(),
			)
			records := consumeN(t, consumer, 10, 10*time.Second)
			if len(records) != 10 {
				t.Fatalf("expected 10 records, got %d", len(records))
			}

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := consumer.CommitUncommittedOffsets(ctx); err != nil {
				t.Fatalf("commit err: %v", err)
			}
			consumer.Close()

			adm := kadm.NewClient(newClient848(t, c))
			fetched, err := adm.FetchOffsets(ctx, group)
			if err != nil {
				t.Fatalf("fetch offsets failed: %v", err)
			}
			o, ok := fetched.Lookup(topic, 0)
			if !ok {
				t.Fatal("no committed offset found after 848 commit")
			}
			if o.At != 10 {
				t.Errorf("expected committed offset 10, got %d", o.At)
			}
		}},
	} {
		for _, v := range offsetCommitVersions {
			t.Run(api.name+"-"+v.name, func(t *testing.T) {
				t.Parallel()
				topic := "commit-topicid-" + api.name + "-" + v.name
				group := topic + "-group"
				c := newCluster(t, append([]Opt{NumBrokers(1), SeedTopics(1, topic)}, v.opts...)...)
				producer := newClient848(t, c, kgo.DefaultProduceTopic(topic))
				produceNStrings(t, producer, topic, 10)
				api.run(t, c, producer, topic, group)
			})
		}
	}
}

// TestShareGroupDescribe verifies that ShareGroupDescribe returns correct
// group state, epoch, and member information for an active share group.
func TestShareGroupDescribe(t *testing.T) {
	t.Parallel()
	topic := "sg-describe"
	group := "sg-describe-group"
	c, admin := shareAdminTopic(t, topic, group, 10)

	cl := newShareConsumer(t, c, topic, group)
	pollShareOnce(t, cl, 5*time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := kmsg.NewPtrShareGroupDescribeRequest()
	req.GroupIDs = []string{group}
	resp, err := req.RequestWith(ctx, admin)
	if err != nil {
		t.Fatalf("describe: %v", err)
	}
	if len(resp.Groups) != 1 {
		t.Fatalf("expected 1 group, got %d", len(resp.Groups))
	}
	g := resp.Groups[0]
	if err := kerr.ErrorForCode(g.ErrorCode); err != nil {
		t.Fatalf("describe error: %v", err)
	}
	if g.GroupState != "Stable" {
		t.Errorf("expected state Stable, got %q", g.GroupState)
	}
	if g.GroupEpoch <= 0 {
		t.Errorf("expected epoch > 0, got %d", g.GroupEpoch)
	}
	if len(g.Members) != 1 {
		t.Fatalf("expected 1 member, got %d", len(g.Members))
	}
	m := g.Members[0]
	if m.MemberID == "" {
		t.Error("member ID empty")
	}
	if !slices.Contains(m.SubscribedTopicNames, topic) {
		t.Errorf("topic %q not in subscribed %v", topic, m.SubscribedTopicNames)
	}
	if len(m.Assignment.TopicPartitions) == 0 {
		t.Error("no assignment")
	}
	if m.ClientHost != "/127.0.0.1" { // Kafka's format: no port
		t.Errorf("client host %q, want /127.0.0.1", m.ClientHost)
	}
}

// TestShareGroupDescribeEmpty verifies describe on a group with no active
// members returns "Empty" state, and on a nonexistent group returns
// GROUP_ID_NOT_FOUND.
func TestShareGroupDescribeEmpty(t *testing.T) {
	t.Parallel()
	topic := "sg-describe-empty"
	group := "sg-describe-empty-group"
	c, admin := shareAdminTopic(t, topic, group, 5)

	// Join, consume, leave: creates the group then empties it.
	cl := newShareConsumer(t, c, topic, group)
	pollShareOnce(t, cl, 10*time.Second)
	cl.Close()
	waitShareGroupEmpty(t, c, group)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req := kmsg.NewPtrShareGroupDescribeRequest()
	req.GroupIDs = []string{group, "nonexistent-sg"}
	resp, err := req.RequestWith(ctx, admin)
	if err != nil {
		t.Fatalf("describe: %v", err)
	}
	if len(resp.Groups) != 2 {
		t.Fatalf("expected 2 groups, got %d", len(resp.Groups))
	}

	// Look up groups by GroupID rather than relying on response order.
	groupsByID := make(map[string]kmsg.ShareGroupDescribeResponseGroup)
	for _, g := range resp.Groups {
		groupsByID[g.GroupID] = g
	}

	g0 := groupsByID[group]
	if err := kerr.ErrorForCode(g0.ErrorCode); err != nil {
		t.Fatalf("empty group error: %v", err)
	}
	if g0.GroupState != "Empty" {
		t.Errorf("expected Empty, got %q", g0.GroupState)
	}
	if len(g0.Members) != 0 {
		t.Errorf("expected 0 members, got %d", len(g0.Members))
	}

	g1 := groupsByID["nonexistent-sg"]
	if g1.ErrorCode != kerr.GroupIDNotFound.Code {
		t.Errorf("expected GROUP_ID_NOT_FOUND for nonexistent group, got %d", g1.ErrorCode)
	}
}

// TestDescribeShareGroupOffsetsNotFound verifies that describing offsets
// for a nonexistent group returns GROUP_ID_NOT_FOUND.
func TestDescribeShareGroupOffsetsNotFound(t *testing.T) {
	t.Parallel()
	c := newCluster(t)
	cl := newPlainClient(t, c)

	resp := describeShareOffsets(t, cl, "nonexistent-share-group", "t")
	// Java returns no group-level error for nonexistent groups --
	// the response simply has no partition data (absence, not error).
	if resp.Groups[0].ErrorCode != 0 {
		t.Errorf("expected no group-level error, got %d", resp.Groups[0].ErrorCode)
	}
}

// TestShareGroupOffsetsAdmin drives the share group offset admin RPCs. Every
// case consumes and accepts all 20 records first, so the SPSO sits at 20 and
// the group is empty when the RPC goes out.
func TestShareGroupOffsetsAdmin(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		waitEmpty bool
		act       func(t *testing.T, c *Cluster, admin *kgo.Client, topic, group string)
	}{
		{
			name: "describe",
			act: func(t *testing.T, c *Cluster, admin *kgo.Client, topic, group string) {
				resp := describeShareOffsets(t, admin, group, topic)
				if len(resp.Groups) != 1 {
					t.Fatalf("expected 1 group, got %d", len(resp.Groups))
				}
				g := resp.Groups[0]
				if err := kerr.ErrorForCode(g.ErrorCode); err != nil {
					t.Fatalf("describe offsets error: %v", err)
				}
				if len(g.Topics) != 1 || len(g.Topics[0].Partitions) != 1 {
					t.Fatal("unexpected response structure")
				}
				p := g.Topics[0].Partitions[0]
				if p.Partition != 0 {
					t.Errorf("expected partition 0, got %d", p.Partition)
				}
				// After accepting all 20 records, SPSO should be 20.
				if p.StartOffset != 20 {
					t.Errorf("expected StartOffset 20, got %d", p.StartOffset)
				}
				// Lag = HWM - SPSO = 20 - 20 = 0.
				if p.Lag != 0 {
					t.Errorf("expected Lag 0, got %d", p.Lag)
				}
			},
		},
		{
			name:      "alter",
			waitEmpty: true,
			act: func(t *testing.T, c *Cluster, admin *kgo.Client, topic, group string) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				// Alter SPSO to 10: the next consumer should get records 10-19.
				req := kmsg.NewPtrAlterShareGroupOffsetsRequest()
				req.GroupID = group
				rt := kmsg.NewAlterShareGroupOffsetsRequestTopic()
				rt.Topic = topic
				rp := kmsg.NewAlterShareGroupOffsetsRequestTopicPartition()
				rp.Partition = 0
				rp.StartOffset = 10
				rt.Partitions = append(rt.Partitions, rp)
				req.Topics = append(req.Topics, rt)

				resp, err := req.RequestWith(ctx, admin)
				if err != nil {
					t.Fatalf("alter offsets: %v", err)
				}
				if err := kerr.ErrorForCode(resp.ErrorCode); err != nil {
					t.Fatalf("alter error: %v", err)
				}
				if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
					t.Fatal("unexpected response structure")
				}
				if pp := resp.Topics[0].Partitions[0]; pp.ErrorCode != 0 {
					t.Fatalf("partition error: %v", kerr.ErrorForCode(pp.ErrorCode))
				}

				cl2 := newShareConsumer(t, c, topic, group)
				var got2 int
				var minOffset int64 = -1
				ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel2()
				for got2 < 10 {
					fs := cl2.PollFetches(ctx2)
					for _, r := range fs.Records() {
						if minOffset == -1 || r.Offset < minOffset {
							minOffset = r.Offset
						}
						r.Ack(kgo.AckAccept)
						got2++
					}
					if ctx2.Err() != nil {
						break
					}
				}
				if got2 < 10 {
					t.Fatalf("expected 10 records after alter, got %d", got2)
				}
				if minOffset != 10 {
					t.Errorf("expected min offset 10, got %d", minOffset)
				}
			},
		},
		{
			name:      "delete",
			waitEmpty: true,
			act: func(t *testing.T, c *Cluster, admin *kgo.Client, topic, group string) {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				dreq := kmsg.NewPtrDeleteShareGroupOffsetsRequest()
				dreq.GroupID = group
				dt := kmsg.NewDeleteShareGroupOffsetsRequestTopic()
				dt.Topic = topic
				dreq.Topics = append(dreq.Topics, dt)

				dresp, err := dreq.RequestWith(ctx, admin)
				if err != nil {
					t.Fatalf("delete offsets: %v", err)
				}
				if err := kerr.ErrorForCode(dresp.ErrorCode); err != nil {
					t.Fatalf("delete error: %v", err)
				}

				// Like Kafka, the group stays, and a second delete
				// finds nothing to delete.
				if c.GroupInfo(group) == nil {
					t.Error("deleting the group's offsets dropped the group")
				}
				if dresp, err = dreq.RequestWith(ctx, admin); err != nil {
					t.Fatalf("delete offsets again: %v", err)
				}
				if dresp.ErrorCode != 0 || len(dresp.Topics) != 1 || dresp.Topics[0].ErrorCode != kerr.UnknownTopicOrPartition.Code {
					t.Errorf("deleting again: got %+v, want the topic with UNKNOWN_TOPIC_OR_PARTITION", dresp)
				}

				p := describeShareOffsets(t, admin, group, topic).Groups[0].Topics[0].Partitions[0]
				if p.StartOffset != -1 {
					t.Errorf("expected StartOffset -1 after delete, got %d", p.StartOffset)
				}

				// The partition state is gone, so a new consumer
				// re-initializes from share.auto.offset.reset and sees all 20.
				cl2 := newShareConsumer(t, c, topic, group)
				var got2 int
				ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel2()
				for got2 < 20 {
					fs := cl2.PollFetches(ctx2)
					for _, r := range fs.Records() {
						r.Ack(kgo.AckAccept)
						got2++
					}
					if ctx2.Err() != nil {
						break
					}
				}
				if got2 < 20 {
					t.Fatalf("expected 20 records after delete+re-consume, got %d", got2)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic := "sg-" + tc.name + "-offsets"
			group := topic + "-group"
			c, admin := shareAdminTopic(t, topic, group, 20)

			cl := newShareConsumer(t, c, topic, group)
			drainShareAccept(t, cl, 20, 10*time.Second)
			cl.Close()
			if tc.waitEmpty {
				waitShareGroupEmpty(t, c, group)
			}
			tc.act(t, c, admin, topic, group)
		})
	}
}

// TestShareGroupOffsetsAdminNonEmpty verifies that the offset admin RPCs
// refuse a share group that still has a member.
func TestShareGroupOffsetsAdminNonEmpty(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		send func(t *testing.T, admin *kgo.Client, topic, group string) int16
	}{
		{"alter", func(t *testing.T, admin *kgo.Client, topic, group string) int16 {
			req := kmsg.NewPtrAlterShareGroupOffsetsRequest()
			req.GroupID = group
			rt := kmsg.NewAlterShareGroupOffsetsRequestTopic()
			rt.Topic = topic
			rp := kmsg.NewAlterShareGroupOffsetsRequestTopicPartition()
			rp.Partition = 0
			rp.StartOffset = 0
			rt.Partitions = append(rt.Partitions, rp)
			req.Topics = append(req.Topics, rt)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := req.RequestWith(ctx, admin)
			if err != nil {
				t.Fatalf("alter offsets: %v", err)
			}
			return resp.ErrorCode
		}},
		{"delete", func(t *testing.T, admin *kgo.Client, topic, group string) int16 {
			req := kmsg.NewPtrDeleteShareGroupOffsetsRequest()
			req.GroupID = group
			dt := kmsg.NewDeleteShareGroupOffsetsRequestTopic()
			dt.Topic = topic
			req.Topics = append(req.Topics, dt)

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resp, err := req.RequestWith(ctx, admin)
			if err != nil {
				t.Fatalf("delete offsets: %v", err)
			}
			return resp.ErrorCode
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic := "sg-" + tc.name + "-nonempty"
			group := topic + "-group"
			c, admin := shareAdminTopic(t, topic, group, 5)

			cl := newShareConsumer(t, c, topic, group)
			pollShareOnce(t, cl, 5*time.Second)

			if code := tc.send(t, admin, topic, group); code != kerr.NonEmptyGroup.Code {
				t.Errorf("expected NON_EMPTY_GROUP (%d), got %d", kerr.NonEmptyGroup.Code, code)
			}
		})
	}
}

// Test848TopicCreatedAfterJoin verifies that a regex subscribed consumer
// picks up a topic created after it already joined. The minute long
// MetadataMaxAge row keeps a periodic metadata refresh from racing the
// heartbeat: the heartbeat then always delivers the assignment before the
// client learns of the topic itself, so the server has to keep including
// the assignment until the client confirms it. In the auto-create row, the
// producer creates the topic with a Metadata request, which must tell the
// group about the topic as CreateTopics does.
func Test848TopicCreatedAfterJoin(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		metaMaxAge time.Duration
		autoCreate bool // the producer creates the topic through Metadata
	}{
		{"periodic-meta", 100 * time.Millisecond, false},
		{"no-periodic-meta", time.Minute, false},
		{"auto-create", time.Minute, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			prefix := "t848-" + tc.name + "-"
			existingTopic := prefix + "existing"
			newTopic := prefix + "new"
			group := "g848-" + tc.name
			nRecords := 10

			opts := []Opt{NumBrokers(1), SeedTopics(1, existingTopic)}
			var producerOpts []kgo.Opt
			if tc.autoCreate {
				opts = append(opts, AllowAutoTopicCreation())
				producerOpts = append(producerOpts, kgo.AllowAutoTopicCreation())
			}
			c := newCluster(t, opts...)
			producer := newClient848(t, c, producerOpts...)
			produceNStrings(t, producer, existingTopic, nRecords)

			consumer := newClient848(t, c,
				kgo.ConsumeRegex(),
				kgo.ConsumeTopics(prefix+".*"),
				kgo.ConsumerGroup(group),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
				kgo.MetadataMinAge(50*time.Millisecond),
				kgo.MetadataMaxAge(tc.metaMaxAge),
				kgo.FetchMaxWait(250*time.Millisecond),
			)

			records := consumeN(t, consumer, nRecords, 10*time.Second)
			if len(records) != nRecords {
				t.Fatalf("expected %d records from existing topic, got %d", nRecords, len(records))
			}

			if !tc.autoCreate {
				if err := c.CreateTopic(newTopic, 1, nil); err != nil {
					t.Fatalf("create topic failed: %v", err)
				}
			}
			for i := range nRecords {
				r := kgo.StringRecord("new-" + strconv.Itoa(i))
				r.Topic = newTopic
				produceSync(t, producer, r)
			}

			records = consumeN(t, consumer, nRecords, 15*time.Second)
			newTopicCount := 0
			for _, r := range records {
				if r.Topic == newTopic {
					newTopicCount++
				}
			}
			if newTopicCount != nRecords {
				t.Fatalf("expected %d records from new topic, got %d", nRecords, newTopicCount)
			}
		})
	}
}

// TestStaticMemberRecovery verifies that a static member reclaims its slot
// after it goes away: a classic member after its session times out, and an
// 848 member after both a static leave at epoch -2 and a session timeout.
func TestStaticMemberRecovery(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		use848         bool
		brokerCfg      map[string]string
		firstOpts      []kgo.Opt // extra options for the member that goes away
		gone           time.Duration
		wantInstanceID bool
		wantAssigned   int // 0 skips the check
	}{
		{
			name:      "classic-session-timeout",
			brokerCfg: map[string]string{"group.min.session.timeout.ms": "100"},
			firstOpts: []kgo.Opt{
				kgo.SessionTimeout(500 * time.Millisecond),
				kgo.HeartbeatInterval(100 * time.Millisecond), // must be < session timeout
			},
			gone:           700 * time.Millisecond,
			wantInstanceID: true,
		},
		{
			// Closing a client that carries an instanceID sends epoch -2.
			name:         "848-static-leave",
			use848:       true,
			gone:         500 * time.Millisecond,
			wantAssigned: 2,
		},
		{
			name:         "848-session-timeout",
			use848:       true,
			brokerCfg:    map[string]string{"group.consumer.session.timeout.ms": "500"},
			gone:         700 * time.Millisecond,
			wantAssigned: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic := "static-" + tc.name
			group := topic + "-group"
			instanceID := topic + "-inst"

			opts := []Opt{NumBrokers(1), SeedTopics(2, topic)}
			if tc.brokerCfg != nil {
				opts = append(opts, BrokerConfigs(tc.brokerCfg))
			}
			c := newCluster(t, opts...)

			newMember := func(extra ...kgo.Opt) *kgo.Client {
				base := []kgo.Opt{
					kgo.ConsumeTopics(topic),
					kgo.ConsumerGroup(group),
					kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
					kgo.FetchMaxWait(250 * time.Millisecond),
					kgo.InstanceID(instanceID),
				}
				if tc.use848 {
					return newClient848(t, c, append(base, extra...)...)
				}
				return newPlainClient(t, c, append(base, extra...)...)
			}

			producer := newPlainClient(t, c)
			produceNStrings(t, producer, topic, 20)

			cl1 := newMember(tc.firstOpts...)
			consumeN(t, cl1, 20, 10*time.Second)
			waitStable(t, c, group, 1)

			// Kafka rejects a static leave that has no instance ID.
			leaves := c.Fault(Fault{
				Keys:    []kmsg.Key{kmsg.ConsumerGroupHeartbeat},
				Observe: true,
				Count:   -1,
				When: func(kreq kmsg.Request) bool {
					req := kreq.(*kmsg.ConsumerGroupHeartbeatRequest)
					return req.MemberEpoch == -2 && req.InstanceID != nil && *req.InstanceID == instanceID
				},
			})

			// A static member does not send a leave on close, except
			// under 848 where it leaves at epoch -2.
			cl1.Close()
			if got := leaves.Hits(); tc.use848 && got != 1 {
				t.Fatalf("got %d static leaves carrying the instance ID, want 1", got)
			}
			time.Sleep(tc.gone)

			newMember()
			dg := waitStable(t, c, group, 1)

			if tc.wantInstanceID {
				found := false
				for _, m := range dg.Members {
					if m.InstanceID != nil && *m.InstanceID == instanceID {
						found = true
					}
				}
				if !found {
					t.Fatalf("instanceID %q not found in group members after rejoin", instanceID)
				}
			}
			if tc.wantAssigned > 0 && dg.NumAssigned() != tc.wantAssigned {
				t.Fatalf("expected %d partitions assigned after rejoin, got %d", tc.wantAssigned, dg.NumAssigned())
			}
		})
	}
}

// endTxnStep is one EndTxn request, or with init one KIP-360 InitProducerID,
// or with offsets one AddOffsetsToTxn, always sent at the epoch
// InitProducerID handed back, which is what a retry after a lost response
// looks like.
type endTxnStep struct {
	init     bool
	offsets  bool
	commit   bool
	wantCode int16
	// wantEpochUp asserts the response carries an epoch above the one we
	// sent; wantEpochSame asserts it matches the producer ID and epoch the
	// first step got back.
	wantEpochUp   bool
	wantEpochSame bool
}

// TestTxnEndTxnRetry walks EndTxn, and the KIP-360 InitProducerID a producer
// recovers with, through the retries a producer makes when it loses a
// response, at TV1 (v4, no epoch bump) and TV2 (v5, KIP-890, which bumps the
// epoch).
func TestTxnEndTxnRetry(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		tv1   bool // pin EndTxn to v4, on a cluster at transaction.version 1
		topic string
		// epoch, if nonzero, is the producer's epoch before the steps.
		epoch int16
		// timeoutMs, if nonzero, is the transaction timeout, and the
		// steps run after it aborts the transaction.
		timeoutMs int32
		// pending fails the markers of the timeout's abort, which
		// leaves the abort pending until the timer or a step
		// completes the abort.
		pending bool
		// reinit has another producer init the transactional ID
		// before the steps, which then come from a zombie.
		reinit bool
		steps  []endTxnStep
	}{
		{
			// TV1 is idempotent in the same direction and rejects the
			// other one.
			name:  "tv1-retry",
			tv1:   true,
			topic: "t-endtxn-retry",
			steps: []endTxnStep{
				{commit: true},
				{commit: true},
				{commit: false, wantCode: kerr.InvalidTxnState.Code},
			},
		},
		{
			// A commit at v5 bumps the epoch. A retry still carries the
			// old epoch, so the wrong direction has to be rejected and
			// the right one has to replay the bumped epoch.
			name:  "tv2-retry-mismatched-direction",
			topic: "t-endtxn-v5-mismatch",
			steps: []endTxnStep{
				{commit: true},
				{commit: false, wantCode: kerr.InvalidTxnState.Code},
				{commit: true, wantEpochSame: true},
			},
		},
		{
			// Aborting a transaction with no produce and no offsets is
			// allowed at v5, and bumps the epoch.
			name:  "tv2-empty-abort",
			steps: []endTxnStep{{commit: false, wantEpochUp: true}},
		},
		{
			// As is committing one.
			name:  "tv2-empty-commit",
			steps: []endTxnStep{{commit: true, wantEpochUp: true}},
		},
		{
			// TV1 has no transaction to end after InitProducerID.
			name:  "tv1-empty",
			tv1:   true,
			steps: []endTxnStep{{commit: false, wantCode: kerr.InvalidTxnState.Code}},
		},
		{
			// A commit at the epoch an abort ended did not happen.
			name:  "tv2-commit-after-abort",
			topic: "t-endtxn-v5-commit-after-abort",
			steps: []endTxnStep{
				{commit: false},
				{commit: true, wantCode: kerr.ProducerFenced.Code},
			},
		},
		{
			// The new producer's InitProducerID aborted the zombie's
			// transaction; the zombie's end is fenced, not a retry, and
			// so is its KIP-360 re-init.
			name:   "tv2-zombie-after-reinit",
			topic:  "t-endtxn-v5-zombie",
			reinit: true,
			steps: []endTxnStep{
				{commit: false, wantCode: kerr.ProducerFenced.Code},
				{init: true, wantCode: kerr.ProducerFenced.Code},
			},
		},
		{
			// A commit at the last epoch moves to a new producer ID,
			// and a retry from the old one replays it, as does a
			// KIP-360 re-init from the old one. The re-init clears
			// the old producer ID, which fences a second one.
			name:  "tv2-retry-after-overflow",
			topic: "t-endtxn-v5-overflow",
			epoch: math.MaxInt16 - 1,
			steps: []endTxnStep{
				{commit: true},
				{commit: true, wantEpochSame: true},
				{init: true, wantEpochSame: true},
				{init: true, wantCode: kerr.ProducerFenced.Code},
			},
		},
		{
			// A timeout at the last epoch aborts and moves to a new
			// producer ID, and a commit then did not happen. A KIP-360
			// re-init from the old producer ID gets the new one.
			name:      "tv2-timeout-at-overflow",
			topic:     "t-endtxn-v5-timeout-overflow",
			epoch:     math.MaxInt16 - 1,
			timeoutMs: 1,
			steps: []endTxnStep{
				{commit: false},
				{commit: true, wantCode: kerr.ProducerFenced.Code},
				{commit: false, wantEpochSame: true},
				{init: true, wantEpochSame: true},
			},
		},
		{
			// Below transaction version 2, the timeout's abort clears
			// the last epoch, so the producer's KIP-360 re-init is
			// fenced.
			name:      "tv1-timeout-reinit",
			tv1:       true,
			topic:     "t-endtxn-tv1-timeout",
			timeoutMs: 1,
			steps:     []endTxnStep{{init: true, wantCode: kerr.ProducerFenced.Code}},
		},
		{
			// As does the timeout's abort that completes after its
			// markers failed.
			name:      "tv1-pending-timeout-reinit",
			tv1:       true,
			topic:     "t-endtxn-tv1-pending-timeout",
			timeoutMs: 1,
			pending:   true,
			steps:     []endTxnStep{{init: true, wantCode: kerr.ProducerFenced.Code}},
		},
		{
			// The timeout's abort moved the epoch while its markers
			// are pending, which fences the producer's own abort.
			name:      "tv1-pending-timeout-end",
			tv1:       true,
			topic:     "t-endtxn-tv1-pending-timeout-end",
			timeoutMs: 1,
			pending:   true,
			steps:     []endTxnStep{{commit: false, wantCode: kerr.ProducerFenced.Code}},
		},
		{
			// As is the producer's AddOffsetsToTxn.
			name:      "tv1-pending-timeout-offsets",
			tv1:       true,
			topic:     "t-endtxn-tv1-pending-timeout-offsets",
			timeoutMs: 1,
			pending:   true,
			steps:     []endTxnStep{{offsets: true, wantCode: kerr.ProducerFenced.Code}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			txid := "txid-" + tc.name

			opts := []Opt{NumBrokers(1)}
			if tc.topic != "" {
				opts = append(opts, SeedTopics(1, tc.topic))
			}
			if tc.pending {
				opts = append(opts, SyncWrites())
			}
			c := newCluster(t, opts...)

			// kgo overrides req.Version with the negotiated max, so
			// pinning TV1 takes MaxVersions rather than req.Version.
			var clOpts []kgo.Opt
			if tc.tv1 {
				v := kversion.Stable()
				v.SetMaxKeyVersion(26, 4) // EndTxn key = 26
				clOpts = append(clOpts, kgo.MaxVersions(v))
				c.admin(func() { c.features["transaction.version"] = 1 })
			}
			cl := newPlainClient(t, c, clOpts...)
			ctx := context.Background()

			timeoutMs := int32(60000)
			if tc.timeoutMs != 0 {
				timeoutMs = tc.timeoutMs
			}
			initResp := initProducerID(t, cl, txid, -1, -1, timeoutMs)
			if initResp.ErrorCode != 0 {
				t.Fatalf("init: %v", kerr.ErrorForCode(initResp.ErrorCode))
			}
			pid, epoch := initResp.ProducerID, initResp.ProducerEpoch
			if tc.epoch != 0 {
				epoch = tc.epoch
				c.admin(func() { c.pids.byTxid[txid].epoch = epoch })
			}

			if tc.topic != "" {
				addReq := kmsg.NewAddPartitionsToTxnRequest()
				addReq.TransactionalID = txid
				addReq.ProducerID = pid
				addReq.ProducerEpoch = epoch
				addT := kmsg.NewAddPartitionsToTxnRequestTopic()
				addT.Topic = tc.topic
				addT.Partitions = []int32{0}
				addReq.Topics = append(addReq.Topics, addT)
				if _, err := addReq.RequestWith(ctx, cl); err != nil {
					t.Fatalf("add partitions: %v", err)
				}
			}
			if tc.reinit {
				initProducerID(t, cl, txid, -1, -1, 60000)
			}
			mfs := c.fs.(*memFS)
			if tc.pending {
				c.admin(func() {
					pd, _ := c.data.tps.getp(tc.topic, 0)
					dir := c.partDir(pd)
					mfs.failPath = func(op, path string) error {
						if op == "sync" && strings.HasPrefix(path, dir) {
							return &testError{"injected sync"}
						}
						return nil
					}
				})
			}
			for start := time.Now(); tc.timeoutMs != 0; {
				if time.Since(start) > 5*time.Second {
					t.Fatal("the transaction timeout never aborted the transaction")
				}
				// The request fails rather than hangs if the abort
				// wedges the cluster.
				descCtx, descCancel := context.WithTimeout(ctx, 5*time.Second)
				desc := kmsg.NewPtrDescribeTransactionsRequest()
				desc.TransactionalIDs = []string{txid}
				resp, err := desc.RequestWith(descCtx, cl)
				descCancel()
				if err != nil {
					t.Fatalf("describe while waiting for the timeout: %v", err)
				}
				if resp.TransactionStates[0].State != "Ongoing" {
					break
				}
			}
			c.admin(func() { mfs.failPath = nil })

			var firstPID int64
			var firstEpoch int16
			for i, step := range tc.steps {
				resp := kmsg.NewPtrEndTxnResponse()
				switch {
				case step.init:
					ir := initProducerID(t, cl, txid, pid, epoch, 60000)
					resp.ErrorCode, resp.ProducerID, resp.ProducerEpoch = ir.ErrorCode, ir.ProducerID, ir.ProducerEpoch
				case step.offsets:
					req := &kmsg.AddOffsetsToTxnRequest{TransactionalID: txid, ProducerID: pid, ProducerEpoch: epoch, Group: "g"}
					resp.ErrorCode = faultReq(t, cl, 0, req).(*kmsg.AddOffsetsToTxnResponse).ErrorCode
				default:
					endReq := kmsg.NewEndTxnRequest()
					endReq.TransactionalID = txid
					endReq.ProducerID = pid
					endReq.ProducerEpoch = epoch
					endReq.Commit = step.commit
					var err error
					if resp, err = endReq.RequestWith(ctx, cl); err != nil {
						t.Fatalf("step %d (commit=%v): %v", i, step.commit, err)
					}
				}
				if resp.ErrorCode != step.wantCode {
					t.Fatalf("step %d (init=%v commit=%v): want %v, got %v", i, step.init, step.commit,
						kerr.ErrorForCode(step.wantCode), kerr.ErrorForCode(resp.ErrorCode))
				}
				if i == 0 {
					firstPID, firstEpoch = resp.ProducerID, resp.ProducerEpoch
				}
				if step.wantEpochUp && resp.ProducerEpoch <= epoch {
					t.Fatalf("step %d: expected epoch > %d, got %d", i, epoch, resp.ProducerEpoch)
				}
				if step.wantEpochSame && (resp.ProducerID != firstPID || resp.ProducerEpoch != firstEpoch) {
					t.Fatalf("step %d: expected producer ID %d epoch %d, got %d %d", i, firstPID, firstEpoch, resp.ProducerID, resp.ProducerEpoch)
				}
			}
		})
	}
}
