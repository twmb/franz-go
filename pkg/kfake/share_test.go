package kfake

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestShareGroupAckAndRedelivery(t *testing.T) {
	t.Parallel()

	c := newCluster(t, SeedTopics(1, "share-ack"))
	group := "share-test-ack"

	admin := newPlainClient(t, c, kgo.DefaultProduceTopic("share-ack"))

	c.SetGroupConfigs(group, map[string]string{"share.auto.offset.reset": "earliest"})

	// Produce 10 records with numeric keys.
	const total = 10
	for i := range total {
		r := &kgo.Record{
			Topic: "share-ack",
			Key:   []byte(strconv.Itoa(i)),
			Value: []byte(strconv.Itoa(i)),
		}
		admin.Produce(context.Background(), r, func(_ *kgo.Record, err error) {
			if err != nil {
				t.Errorf("produce %d: %v", i, err)
			}
		})
	}
	if err := admin.Flush(context.Background()); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// Consumer 1: poll all records, release half, accept half.
	cl1 := newShareConsumer(t, c, "share-ack", group)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var released int
	var got1 int
	for got1 < total {
		fetches := cl1.PollFetches(ctx)
		for _, r := range fetches.Records() {
			got1++
			keyNum, _ := strconv.Atoi(string(r.Key))
			if keyNum%2 == 0 {
				r.Ack(kgo.AckRelease)
				released++
			} else {
				r.Ack(kgo.AckAccept)
			}
		}
		if ctx.Err() != nil {
			break
		}
	}
	if got1 < total {
		t.Fatalf("consumer 1: expected %d records, got %d", total, got1)
	}

	// Commit acks and close.
	commitCtx, commitCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := cl1.FlushAcks(commitCtx); err != nil {
		t.Fatalf("commit acks: %v", err)
	}
	commitCancel()
	cl1.Close()

	t.Logf("consumer 1: got %d, released %d", got1, released)

	// Consumer 2: should see released records redelivered.
	cl2 := newShareConsumer(t, c, "share-ack", group)

	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()

	var got2 int
	for {
		fetches := cl2.PollFetches(ctx2)
		records := fetches.Records()
		got2 += len(records)
		for _, r := range records {
			r.Ack(kgo.AckAccept)
		}
		if got2 >= released {
			break
		}
		if ctx2.Err() != nil {
			break
		}
	}

	if got2 < released {
		t.Errorf("consumer 2: expected at least %d redelivered records, got %d", released, got2)
	}
	t.Logf("consumer 2: got %d redelivered records", got2)
}

// TestShareGroupReject verifies that rejected records are archived and not
// redelivered to subsequent consumers.
func TestShareGroupReject(t *testing.T) {
	t.Parallel()

	c := newCluster(t, SeedTopics(1, "share-reject"))
	group := "share-test-reject"

	const total = 20
	produceShareN(t, c, "share-reject", group, total)

	// Consumer 1: reject all records.
	cl1 := newShareConsumer(t, c, "share-reject", group)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var rejected int
	for rejected < total {
		fetches := cl1.PollFetches(ctx)
		for _, r := range fetches.Records() {
			r.Ack(kgo.AckReject)
			rejected++
		}
		commitCtx, commitCancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := cl1.FlushAcks(commitCtx); err != nil {
			t.Fatal(err)
		}
		commitCancel()
		if ctx.Err() != nil {
			break
		}
	}
	want := c.PartitionInfo("share-reject", 0)
	if leader, epoch, err := cl1.PartitionLeader("share-reject", 0); leader != want.Leader || epoch != want.Epoch || err != nil {
		t.Errorf("PartitionLeader: got %d, %d, %v; want %d, %d", leader, epoch, err, want.Leader, want.Epoch)
	}
	cl1.Close()
	t.Logf("consumer 1: rejected %d records", rejected)

	// Consumer 2: should see no records since all were rejected.
	cl2 := newShareConsumer(t, c, "share-reject", group)
	verifyZeroRecords(t, cl2, 500*time.Millisecond)

	// Producing to a consumed topic must not hide its leader while the
	// producer waits for metadata.
	release := make(chan struct{})
	defer close(release)
	c.ControlKey(int16(kmsg.Metadata), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.SleepControl(func() { <-release })
		return nil, nil, false
	})
	cl2.Produce(ctx, &kgo.Record{Topic: "share-reject"}, nil)
	if leader, epoch, err := cl2.PartitionLeader("share-reject", 0); leader != want.Leader || epoch != want.Epoch || err != nil {
		t.Errorf("PartitionLeader after producing: got %d, %d, %v; want %d, %d", leader, epoch, err, want.Leader, want.Epoch)
	}
}

// TestShareGroupMaxDeliveryCount verifies that records are archived after
// reaching the max delivery attempt count. Java broker semantics: any member
// can re-acquire records it just released (there is no member-ownership gate
// in acquire, see SharePartition.java:924 / :1942). With kgo's background
// prefetch, a single consumer that keeps polling will naturally re-acquire
// and re-release its own records until they hit the delivery count limit.
// We exploit that here: drain a single consumer until no more records
// arrive, and verify that each record was delivered exactly maxDelivery
// times before archival.
func TestShareGroupMaxDeliveryCount(t *testing.T) {
	t.Parallel()

	const maxDelivery = 2
	c := newCluster(t,
		SeedTopics(1, "share-maxdlv"),
		BrokerConfigs(map[string]string{
			"group.share.delivery.count.limit": strconv.Itoa(maxDelivery),
		}),
	)
	group := "share-test-maxdlv"

	const total = 5
	produceShareN(t, c, "share-maxdlv", group, total)

	cl := newShareConsumer(t, c, "share-maxdlv", group)

	// Drain until idle: each record can be delivered up to maxDelivery
	// times before archival. We stop when a poll returns nothing for
	// longer than a quiet period.
	perOffsetCount := make(map[int64]int32)
	deadline := time.Now().Add(10 * time.Second)
	quietDeadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		fetches := cl.PollFetches(ctx)
		cancel()
		recs := fetches.Records()
		if len(recs) == 0 {
			if time.Now().After(quietDeadline) {
				break
			}
			continue
		}
		quietDeadline = time.Now().Add(time.Second)
		for _, r := range recs {
			perOffsetCount[r.Offset]++
			if r.DeliveryCount() > maxDelivery {
				t.Errorf("offset %d delivery count %d exceeds max %d",
					r.Offset, r.DeliveryCount(), maxDelivery)
			}
			r.Ack(kgo.AckRelease)
		}
	}

	if len(perOffsetCount) != total {
		t.Errorf("expected %d unique offsets, got %d", total, len(perOffsetCount))
	}
	for off, n := range perOffsetCount {
		if n != maxDelivery {
			t.Errorf("offset %d delivered %d times, want %d", off, n, maxDelivery)
		}
	}

	cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := cl.FlushAcks(cCtx); err != nil {
		t.Fatal(err)
	}
	cCancel()
	cl.Close()

	// A fresh consumer should see nothing: all records are archived.
	cl2 := newShareConsumer(t, c, "share-maxdlv", group)
	verifyZeroRecords(t, cl2, 500*time.Millisecond)
}

// TestShareGroupAutoAckOnPoll verifies that records not explicitly acked
// before the next PollFetches are auto-accepted.
func TestShareGroupAutoAckOnPoll(t *testing.T) {
	t.Parallel()

	c := newCluster(t, SeedTopics(1, "share-autoack"))
	group := "share-test-autoack"

	const total = 10
	produceShareN(t, c, "share-autoack", group, total)

	// Consumer 1: poll all records but do NOT ack them. The next poll
	// (which will return nothing new) should auto-accept them.
	cl1 := newShareConsumer(t, c, "share-autoack", group)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var got1 int
	for got1 < total {
		fetches := cl1.PollFetches(ctx)
		got1 += len(fetches.Records())
		// Intentionally NOT calling r.Ack() on any record.
		if ctx.Err() != nil {
			break
		}
	}
	if got1 < total {
		t.Fatalf("consumer 1: expected %d records, got %d", total, got1)
	}

	// Poll again to trigger auto-accept of the previous batch.
	trigCtx, trigCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	cl1.PollFetches(trigCtx)
	trigCancel()

	// CommitAcks sends any pending acks -- including auto-accepted ones
	// that were routed to sources during finalizePreviousPoll.
	// But CommitAcks only sends records finalized by finalizeMarkedRecords,
	// NOT those already in source pending acks. The pending acks from
	// auto-accept will be piggybacked on the next ShareFetch or sent
	// on close. Force another poll + commit cycle to send them.
	cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := cl1.FlushAcks(cCtx); err != nil {
		t.Fatalf("commit acks: %v", err)
	}
	cCancel()
	cl1.Close()

	// Consumer 2: should see no records since all were auto-accepted.
	cl2 := newShareConsumer(t, c, "share-autoack", group)
	verifyZeroRecords(t, cl2, 500*time.Millisecond)
}

// TestShareGroupAcquisitionLockExpiry verifies that records whose acquisition
// lock expires are released by the sweep timer and redelivered to another
// consumer, without the first consumer explicitly releasing or leaving.
func TestShareGroupAcquisitionLockExpiry(t *testing.T) {
	t.Parallel()

	// Short lock duration and sweep interval so the test runs quickly.
	// Single broker so raw ShareFetch goes to the partition leader.
	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, "share-lockexp"),
		BrokerConfigs(map[string]string{
			"group.share.record.lock.duration.ms": "100",
			"share.record.lock.sweep.interval.ms": "100",
		}),
	)
	group := "share-test-lockexp"

	const total = 5
	produceShareN(t, c, "share-lockexp", group, total)

	// Member 1: join and acquire via raw ShareFetch, then do NOT ack
	// and do NOT leave. The acquisition lock should expire and the
	// sweep timer should release the records.
	cl1 := newPlainClient(t, c)
	memberID1, topicID := joinShareGroupRaw(t, cl1, group, "share-lockexp")

	_, acquired := rawShareFetch(t, cl1, group, memberID1, topicID, 0)
	if acquired < total {
		t.Fatalf("expected to acquire %d records, got %d", total, acquired)
	}

	// Do NOT ack, do NOT leave. Wait for lock expiry + sweep.
	time.Sleep(300 * time.Millisecond)

	// Member 2 (via kgo share consumer): should see the records that were
	// released by the expired acquisition lock sweep.
	cl2 := newShareConsumer(t, c, "share-lockexp", group)

	ctx2, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel2()

	var got2 int
	for got2 < total {
		fetches := cl2.PollFetches(ctx2)
		for _, r := range fetches.Records() {
			got2++
			r.Ack(kgo.AckAccept)
		}
		if ctx2.Err() != nil {
			break
		}
	}
	if got2 < total {
		t.Fatalf("consumer 2: expected %d redelivered records after lock expiry, got %d", total, got2)
	}

	// Clean up member 1.
	leaveShareGroupRaw(t, cl1, group, memberID1)
}

// TestShareGroupSessionEpoch verifies that share session epoch tracking works:
// invalid epoch returns INVALID_SHARE_SESSION_EPOCH, and unknown session
// returns SHARE_SESSION_NOT_FOUND.
func TestShareGroupSessionEpoch(t *testing.T) {
	t.Parallel()

	c := newCluster(t, NumBrokers(1), SeedTopics(1, "share-epoch"))
	group := "share-test-epoch"

	cl := newPlainClient(t, c, kgo.RetryTimeout(0))

	c.SetGroupConfigs(group, map[string]string{"share.auto.offset.reset": "earliest"})

	// Join the share group.
	memberID, topicID := joinShareGroupRaw(t, cl, group, "share-epoch")

	mkFetch := func(epoch int32) *kmsg.ShareFetchRequest {
		req := kmsg.NewPtrShareFetchRequest()
		req.GroupID = &group
		req.MemberID = &memberID
		req.ShareSessionEpoch = epoch
		req.MaxRecords = 10
		st := kmsg.NewShareFetchRequestTopic()
		st.TopicID = topicID
		sp := kmsg.NewShareFetchRequestTopicPartition()
		sp.Partition = 0
		st.Partitions = append(st.Partitions, sp)
		req.Topics = append(req.Topics, st)
		return req
	}

	// Use MaxVersions to disable retries for ShareFetch -- we want
	// exactly the error codes we send.
	doFetch := func(epoch int32) *kmsg.ShareFetchResponse {
		t.Helper()
		req := mkFetch(epoch)
		// Bypass kgo retry by sending directly.
		resp, err := req.RequestWith(context.Background(), cl)
		if err != nil {
			t.Fatalf("fetch epoch %d request error: %v", epoch, err)
		}
		return resp
	}

	// Epoch 0: new session -- should succeed. Server sets session epoch to 1.
	resp := doFetch(0)
	if resp.ErrorCode != 0 {
		t.Fatalf("fetch epoch 0 error: %v", kerr.ErrorForCode(resp.ErrorCode))
	}

	// Epoch 1: matches server's epoch (1) -- should succeed. Server advances to 2.
	resp = doFetch(1)
	if resp.ErrorCode != 0 {
		t.Fatalf("fetch epoch 1 error: %v", kerr.ErrorForCode(resp.ErrorCode))
	}

	// Epoch 2: matches server's epoch (2) -- should succeed. Server advances to 3.
	resp = doFetch(2)
	if resp.ErrorCode != 0 {
		t.Fatalf("fetch epoch 2 error: %v", kerr.ErrorForCode(resp.ErrorCode))
	}

	// Epoch 2 again: stale (server is at 3) -- should fail.
	resp = doFetch(2)
	if resp.ErrorCode != kerr.InvalidShareSessionEpoch.Code {
		t.Fatalf("expected INVALID_SHARE_SESSION_EPOCH for stale epoch, got %v", kerr.ErrorForCode(resp.ErrorCode))
	}

	// Close session with epoch -1.
	resp = doFetch(-1)
	if resp.ErrorCode != 0 {
		t.Fatalf("fetch epoch -1 error: %v", kerr.ErrorForCode(resp.ErrorCode))
	}

	// Any non-zero epoch after close: session not found.
	resp = doFetch(3)
	if resp.ErrorCode != kerr.ShareSessionNotFound.Code {
		t.Fatalf("expected SHARE_SESSION_NOT_FOUND, got %v", kerr.ErrorForCode(resp.ErrorCode))
	}

	// Clean up: leave.
	leaveShareGroupRaw(t, cl, group, memberID)
}

// TestShareGroupSessionTimeout verifies that a member that stops heartbeating
// is fenced. Like Kafka, fencing keeps the member's acquired records; they
// are released when its connection drops.
func TestShareGroupSessionTimeout(t *testing.T) {
	t.Parallel()

	// Short session timeout so the test doesn't take long.
	// Single broker so raw ShareFetch goes to the partition leader.
	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, "share-sessexp"),
		BrokerConfigs(map[string]string{
			"group.share.session.timeout.ms": "500",
		}),
	)
	group := "share-test-sessexp"

	const total = 5
	produceShareN(t, c, "share-sessexp", group, total)

	// Member 1: join, fetch records, then stop heartbeating.
	cl1 := newPlainClient(t, c)
	memberID1, topicID := joinShareGroupRaw(t, cl1, group, "share-sessexp")

	// Fetch via raw ShareFetch to acquire without auto-acking.
	_, acquired := rawShareFetch(t, cl1, group, memberID1, topicID, 0)
	if acquired < total {
		t.Fatalf("expected to acquire %d, got %d", total, acquired)
	}

	// Stop heartbeating. Wait for session timeout (500ms) + some margin
	// for the fencing to happen.
	time.Sleep(800 * time.Millisecond)

	// Verify the member was fenced by trying a regular heartbeat.
	hbReq2 := kmsg.NewPtrShareGroupHeartbeatRequest()
	hbReq2.GroupID = group
	hbReq2.MemberID = memberID1
	hbReq2.MemberEpoch = 1
	hbResp2, err := hbReq2.RequestWith(context.Background(), cl1)
	if err != nil {
		t.Fatalf("heartbeat after timeout: %v", err)
	}
	if hbResp2.ErrorCode != kerr.UnknownMemberID.Code {
		t.Fatalf("expected UNKNOWN_MEMBER_ID after session timeout, got %v", kerr.ErrorForCode(hbResp2.ErrorCode))
	}

	// Dropping the connection releases the records.
	cl1.Close()
	cl2 := newShareConsumer(t, c, "share-sessexp", group)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var got2 int
	for got2 < total {
		fetches := cl2.PollFetches(ctx)
		for _, r := range fetches.Records() {
			got2++
			r.Ack(kgo.AckAccept)
		}
		if ctx.Err() != nil {
			break
		}
	}
	if got2 < total {
		t.Fatalf("consumer 2: expected %d records after session timeout, got %d", total, got2)
	}
}

// TestShareGroupStandaloneAcknowledge verifies that the standalone
// ShareAcknowledge API (not piggybacked on ShareFetch) works correctly.
func TestShareGroupStandaloneAcknowledge(t *testing.T) {
	t.Parallel()

	c := newCluster(t, NumBrokers(1), SeedTopics(1, "share-standalone-ack"))
	group := "share-test-standalone-ack"

	const total = 10
	produceShareN(t, c, "share-standalone-ack", group, total)

	// Join share group.
	cl := newPlainClient(t, c)
	memberID, topicID := joinShareGroupRaw(t, cl, group, "share-standalone-ack")

	// ShareFetch to acquire records.
	_, acquired := rawShareFetch(t, cl, group, memberID, topicID, 0)
	if acquired != total {
		t.Fatalf("expected %d acquired records, got %d", total, acquired)
	}

	// Build standalone ShareAcknowledge: accept first half, release second half.
	// ShareFetch above used epoch 0 (new session), advancing to 1.
	ackReq := kmsg.NewPtrShareAcknowledgeRequest()
	ackReq.GroupID = &group
	ackReq.MemberID = &memberID
	ackReq.ShareSessionEpoch = 1
	at := kmsg.NewShareAcknowledgeRequestTopic()
	at.TopicID = topicID
	ap := kmsg.NewShareAcknowledgeRequestTopicPartition()
	ap.Partition = 0
	// Accept offsets 0-4.
	ab1 := kmsg.NewShareAcknowledgeRequestTopicPartitionAcknowledgementBatch()
	ab1.FirstOffset = 0
	ab1.LastOffset = int64(total/2 - 1)
	ab1.AcknowledgeTypes = []int8{1} // Accept
	ap.AcknowledgementBatches = append(ap.AcknowledgementBatches, ab1)
	// Release offsets 5-9.
	ab2 := kmsg.NewShareAcknowledgeRequestTopicPartitionAcknowledgementBatch()
	ab2.FirstOffset = int64(total / 2)
	ab2.LastOffset = int64(total - 1)
	ab2.AcknowledgeTypes = []int8{2} // Release
	ap.AcknowledgementBatches = append(ap.AcknowledgementBatches, ab2)
	at.Partitions = append(at.Partitions, ap)
	ackReq.Topics = append(ackReq.Topics, at)

	ackResp, err := ackReq.RequestWith(context.Background(), cl)
	if err != nil {
		t.Fatalf("share acknowledge: %v", err)
	}
	if ackResp.ErrorCode != 0 {
		t.Fatalf("share acknowledge error: %v", kerr.ErrorForCode(ackResp.ErrorCode))
	}

	// Leave.
	leaveShareGroupRaw(t, cl, group, memberID)

	// Verify: second consumer should see only the released half (5 records).
	cl2 := newShareConsumer(t, c, "share-standalone-ack", group)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var got int
	for got < total/2 {
		fetches := cl2.PollFetches(ctx)
		for _, r := range fetches.Records() {
			got++
			if r.Offset < int64(total/2) {
				t.Errorf("got record at offset %d, expected only offsets >= %d (released half)", r.Offset, total/2)
			}
			r.Ack(kgo.AckAccept)
		}
		if ctx.Err() != nil {
			break
		}
	}
	if got < total/2 {
		t.Fatalf("expected %d released records, got %d", total/2, got)
	}

	// After accepting the released half, a third consumer should see nothing.
	cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := cl2.FlushAcks(cCtx); err != nil {
		t.Fatal(err)
	}
	cCancel()
	cl2.Close()

	cl3 := newShareConsumer(t, c, "share-standalone-ack", group)
	verifyZeroRecords(t, cl3, 500*time.Millisecond)
}

// TestShareGroupCloseReleasesRecords verifies that closing a share session
// (ShareFetch epoch -1) without acking releases acquired records for
// redelivery. Uses raw protocol for consumer 1 to bypass the kgo client's
// auto-accept-on-close behavior and test pure server-side release.
func TestShareGroupCloseReleasesRecords(t *testing.T) {
	t.Parallel()

	c := newCluster(t, NumBrokers(1), SeedTopics(1, "share-closerel"))
	group := "share-test-closerel"

	const total = 10
	produceShareN(t, c, "share-closerel", group, total)

	// Consumer 1 (raw): join, acquire records, then close session
	// WITHOUT acking. The server should release them.
	cl1 := newPlainClient(t, c)
	memberID, topicID := joinShareGroupRaw(t, cl1, group, "share-closerel")

	// ShareFetch epoch 0: acquire all records. Session epoch -> 1.
	_, acquired := rawShareFetch(t, cl1, group, memberID, topicID, 0)
	if acquired < total {
		t.Fatalf("consumer 1: expected to acquire %d, got %d", total, acquired)
	}

	// Close session (epoch -1) without sending any acks.
	closeReq := kmsg.NewPtrShareFetchRequest()
	closeReq.GroupID = &group
	closeReq.MemberID = &memberID
	closeReq.ShareSessionEpoch = -1
	closeTopic := kmsg.NewShareFetchRequestTopic()
	closeTopic.TopicID = topicID
	closeReq.Topics = append(closeReq.Topics, closeTopic)
	_, err := closeReq.RequestWith(context.Background(), cl1)
	if err != nil {
		t.Fatalf("session close: %v", err)
	}

	// Consumer 2: should see all records redelivered.
	cl2 := newShareConsumer(t, c, "share-closerel", group)

	ctx2, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel2()

	var got2 int
	for got2 < total {
		fetches := cl2.PollFetches(ctx2)
		for _, r := range fetches.Records() {
			got2++
			r.Ack(kgo.AckAccept)
		}
		if ctx2.Err() != nil {
			break
		}
	}
	if got2 < total {
		t.Fatalf("consumer 2: expected %d redelivered records, got %d", total, got2)
	}
}

// TestShareGroupRenewAck verifies that AckRenew (type 4) with isRenewAck=true
// correctly extends the acquisition lock, and that mixed ack types (Accept +
// Renew) work in the same request.
func TestShareGroupRenewAck(t *testing.T) {
	t.Parallel()

	// Short lock duration so we can verify renew extends it.
	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, "share-renew"),
		BrokerConfigs(map[string]string{
			"group.share.record.lock.duration.ms": "500",
			"share.record.lock.sweep.interval.ms": "50",
		}),
	)
	group := "share-test-renew"

	const total = 10
	produceShareN(t, c, "share-renew", group, total)

	cl := newPlainClient(t, c)

	// Join share group.
	memberID, topicID := joinShareGroupRaw(t, cl, group, "share-renew")

	// ShareFetch epoch 0: acquire all records. Session epoch -> 1.
	_, acquired := rawShareFetch(t, cl, group, memberID, topicID, 0)
	if acquired < total {
		t.Fatalf("expected to acquire %d records, got %d", total, acquired)
	}

	// Wait 300ms -- 60% of the 500ms lock duration.
	time.Sleep(300 * time.Millisecond)

	// Send mixed acks via isRenewAck ShareFetch: Renew offsets 0-4,
	// Accept offsets 5-9. This verifies that mixed ack types work in
	// the same isRenewAck request. Session epoch 1 -> 2.
	renewReq := kmsg.NewPtrShareFetchRequest()
	renewReq.GroupID = &group
	renewReq.MemberID = &memberID
	renewReq.ShareSessionEpoch = 1
	renewReq.IsRenewAck = true
	// All fetch params must be 0 when isRenewAck is set.
	renewReq.MaxBytes = 0
	renewTopic := kmsg.NewShareFetchRequestTopic()
	renewTopic.TopicID = topicID
	renewPart := kmsg.NewShareFetchRequestTopicPartition()
	renewPart.Partition = 0
	rb := kmsg.NewShareFetchRequestTopicPartitionAcknowledgementBatch()
	rb.FirstOffset = 0
	rb.LastOffset = 4
	rb.AcknowledgeTypes = []int8{4} // Renew
	renewPart.AcknowledgementBatches = append(renewPart.AcknowledgementBatches, rb)
	ab := kmsg.NewShareFetchRequestTopicPartitionAcknowledgementBatch()
	ab.FirstOffset = 5
	ab.LastOffset = 9
	ab.AcknowledgeTypes = []int8{1} // Accept
	renewPart.AcknowledgementBatches = append(renewPart.AcknowledgementBatches, ab)
	renewTopic.Partitions = append(renewTopic.Partitions, renewPart)
	renewReq.Topics = append(renewReq.Topics, renewTopic)

	renewResp, err := renewReq.RequestWith(context.Background(), cl)
	if err != nil {
		t.Fatalf("renew fetch: %v", err)
	}
	if renewResp.ErrorCode != 0 {
		t.Fatalf("renew fetch error: %v", kerr.ErrorForCode(renewResp.ErrorCode))
	}
	// isRenewAck should not return any acquired records.
	for _, rt := range renewResp.Topics {
		for _, rp := range rt.Partitions {
			if len(rp.AcquiredRecords) > 0 {
				t.Fatalf("expected 0 acquired records in renew response, got %d", len(rp.AcquiredRecords))
			}
			if rp.AcknowledgeErrorCode != 0 {
				t.Fatalf("unexpected ack error: %v", kerr.ErrorForCode(rp.AcknowledgeErrorCode))
			}
		}
	}

	// Wait 300ms more. Total elapsed since acquire: ~600ms.
	// Without renew, locks on 0-4 would have expired at ~500ms.
	// With renew at ~300ms, their new expiry is ~300+500 = ~800ms.
	time.Sleep(300 * time.Millisecond)

	// Accept the renewed offsets 0-4 via piggybacked ack. If renew
	// failed to extend the lock, the sweep would have released these
	// records and this accept would be a no-op.
	// Session epoch 2 -> 3.
	acceptReq := kmsg.NewPtrShareFetchRequest()
	acceptReq.GroupID = &group
	acceptReq.MemberID = &memberID
	acceptReq.ShareSessionEpoch = 2
	acceptReq.MaxRecords = 100
	acceptTopic := kmsg.NewShareFetchRequestTopic()
	acceptTopic.TopicID = topicID
	acceptPart := kmsg.NewShareFetchRequestTopicPartition()
	acceptPart.Partition = 0
	acceptBatch := kmsg.NewShareFetchRequestTopicPartitionAcknowledgementBatch()
	acceptBatch.FirstOffset = 0
	acceptBatch.LastOffset = 4
	acceptBatch.AcknowledgeTypes = []int8{1} // Accept
	acceptPart.AcknowledgementBatches = append(acceptPart.AcknowledgementBatches, acceptBatch)
	acceptTopic.Partitions = append(acceptTopic.Partitions, acceptPart)
	acceptReq.Topics = append(acceptReq.Topics, acceptTopic)

	acceptResp, err := acceptReq.RequestWith(context.Background(), cl)
	if err != nil {
		t.Fatalf("accept fetch: %v", err)
	}
	if acceptResp.ErrorCode != 0 {
		t.Fatalf("accept fetch error: %v", kerr.ErrorForCode(acceptResp.ErrorCode))
	}

	// Leave group.
	leaveShareGroupRaw(t, cl, group, memberID)

	// Verify: a second consumer should see 0 records. All 10 records
	// were accepted -- 5-9 in the mixed ack, 0-4 after the renewed
	// lock held through the original expiry. If renew had failed, the
	// sweep would have released 0-4 and they'd be redelivered here.
	cl2 := newShareConsumer(t, c, "share-renew", group)
	verifyZeroRecords(t, cl2, 500*time.Millisecond)
}

// TestShareGroupConcurrentFetchAndAck verifies that multiple consumers can
// concurrently fetch and ack records without data loss or duplication in
// the final accepted set.
func TestShareGroupConcurrentFetchAndAck(t *testing.T) {
	t.Parallel()

	c := newCluster(t, SeedTopics(1, "share-concurrent"))
	group := "share-test-concurrent"

	const total = 100
	produceShareN(t, c, "share-concurrent", group, total)

	// Run 5 concurrent consumers, each accepting records.
	// A shared context is cancelled once all records are consumed
	// so idle consumers wake up promptly.
	var totalAccepted atomic.Int64
	sharedCtx, sharedCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer sharedCancel()

	consume := func(name string) {
		cl, err := kgo.NewClient(
			kgo.SeedBrokers(c.ListenAddrs()...),
			kgo.ConsumeTopics("share-concurrent"),
			kgo.ShareGroup(group),
		)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			return
		}
		defer cl.Close()

		for {
			fetches := cl.PollFetches(sharedCtx)
			records := fetches.Records()
			if len(records) == 0 && sharedCtx.Err() != nil {
				break
			}
			for _, r := range records {
				r.Ack(kgo.AckAccept)
			}
			totalAccepted.Add(int64(len(records)))
			cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := cl.FlushAcks(cCtx); err != nil {
				t.Errorf("commit acks: %v", err)
			}
			cCancel()

			if totalAccepted.Load() >= total {
				sharedCancel()
				break
			}
		}
	}

	const numConsumers = 5
	done := make(chan struct{}, numConsumers)
	for i := range numConsumers {
		go func() {
			consume("c" + strconv.Itoa(i))
			done <- struct{}{}
		}()
	}
	for range numConsumers {
		<-done
	}

	got := totalAccepted.Load()
	if got < total {
		t.Fatalf("expected at least %d total accepted records across all consumers, got %d", total, got)
	}
	t.Logf("total records accepted across %d consumers: %d", numConsumers, got)
}

// TestShareGroupPollRecordsBuffering verifies that PollRecords with a limit
// smaller than the number of acquired records buffers excess records and
// returns them on subsequent polls without re-fetching from the broker.
func TestShareGroupPollRecordsBuffering(t *testing.T) {
	t.Parallel()

	c := newCluster(t, SeedTopics(1, "share-pollbuf"))
	group := "share-test-pollbuf"

	const total = 50
	produceShareN(t, c, "share-pollbuf", group, total)

	cl := newShareConsumer(t, c, "share-pollbuf", group)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	canceled, cancelNow := context.WithCancel(ctx)
	cancelNow()

	// Poll 10 records at a time. The first PollRecords should fetch
	// from the broker and buffer the rest; subsequent calls should
	// return from the buffer without new ShareFetch requests.
	var got int
	var polls int
	for got < total {
		fetches := cl.PollRecords(ctx, 10)
		for _, e := range fetches.Errors() {
			if e.Err == context.DeadlineExceeded || e.Err == context.Canceled {
				continue
			}
			t.Errorf("fetch error: %v", e)
		}
		records := fetches.Records()
		if len(records) > 10 {
			t.Fatalf("PollRecords(10) returned %d records", len(records))
		}
		got += len(records)
		polls++

		// A poll with a canceled context returns only the context's
		// error, and leaves what is buffered for the next poll.
		if fs := cl.PollRecords(canceled, 10); fs.NumRecords() != 0 || !errors.Is(fs.Err0(), context.Canceled) {
			t.Fatalf("poll %d with a canceled context: got %d records and err %v, want 0 and %v", polls, fs.NumRecords(), fs.Err0(), context.Canceled)
		}
		if ctx.Err() != nil {
			break
		}
	}

	if got != total {
		t.Fatalf("expected %d records, got %d", total, got)
	}
	t.Logf("consumed %d records in %d polls of 10", got, polls)
}

// TestShareGroupAsyncEarlyReturn verifies that when multiple sources
// exist and one returns records quickly, the poll returns immediately
// without waiting for the other sources' MaxWait to expire. Records
// from the slower sources are collected on the next poll.
func TestShareGroupAsyncEarlyReturn(t *testing.T) {
	t.Parallel()

	// 3 brokers, 3 partitions -- one partition per broker, so
	// each broker is a separate source.
	c := newCluster(t,
		NumBrokers(3),
		SeedTopics(3, "share-async-early"),
	)
	group := "share-test-async-early"

	admin := newPlainClient(t, c,
		kgo.DefaultProduceTopic("share-async-early"),
		kgo.RecordPartitioner(kgo.RoundRobinPartitioner()),
	)
	c.SetGroupConfigs(group, map[string]string{"share.auto.offset.reset": "earliest"})

	// Produce 30 records spread across all 3 partitions via
	// round-robin so each broker has data.
	for i := range 30 {
		r := kgo.StringRecord(strconv.Itoa(i))
		if err := admin.ProduceSync(context.Background(), r).FirstErr(); err != nil {
			t.Fatalf("produce %d: %v", i, err)
		}
	}

	// Use a long MaxWait (2s) so the early return is clearly
	// visible in timing: if we waited for all sources, the poll
	// would take 2s. With early return, the first source to have
	// records returns immediately.
	cl := newPlainClient(t, c,
		kgo.ConsumeTopics("share-async-early"),
		kgo.ShareGroup(group),
		kgo.FetchMaxWait(2*time.Second),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var (
		got       int
		fastPolls int
	)
	for got < 30 && ctx.Err() == nil {
		start := time.Now()
		fetches := cl.PollFetches(ctx)
		elapsed := time.Since(start)
		recs := fetches.Records()
		got += len(recs)
		for _, r := range recs {
			r.Ack(kgo.AckAccept)
		}
		// A poll that returns records in under 1s (well below
		// the 2s MaxWait) demonstrates early return.
		if len(recs) > 0 && elapsed < time.Second {
			fastPolls++
		}
	}
	if got < 30 {
		t.Fatalf("expected 30 records, got %d", got)
	}
	if fastPolls == 0 {
		t.Fatal("no fast polls observed -- early return may not be working")
	}
	t.Logf("consumed %d records, %d fast polls (< 1s with 2s MaxWait)", got, fastPolls)
}

// TestShareGroupAsyncNoSpin verifies that when all sources have
// goroutines still running from a previous poll round, the poll
// blocks on the results channel rather than spin-returning empty.
// Measured by counting empty polls: a tight spin would produce
// thousands, while correct blocking produces very few.
func TestShareGroupAsyncNoSpin(t *testing.T) {
	t.Parallel()

	c := newCluster(t, SeedTopics(1, "share-nospin"))
	group := "share-test-nospin"

	produceShareN(t, c, "share-nospin", group, 10)

	cl := newShareConsumer(t, c, "share-nospin", group)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var (
		got        int
		emptyPolls int
	)
	for got < 10 && ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		recs := fetches.Records()
		if len(recs) == 0 {
			emptyPolls++
		} else {
			got += len(recs)
			for _, r := range recs {
				r.Ack(kgo.AckAccept)
			}
		}
	}
	if got < 10 {
		t.Fatalf("expected 10 records, got %d", got)
	}
	// With 500ms MaxWait and 5s timeout, blocking behavior gives
	// at most ~10 empty polls. A spin loop would give thousands.
	if emptyPolls > 50 {
		t.Fatalf("too many empty polls (%d) -- possible spin loop", emptyPolls)
	}
	t.Logf("consumed %d records, %d empty polls", got, emptyPolls)
}

// TestShareGroupAsyncShutdownNoHang verifies that closing a share
// consumer does not hang even when fetch goroutines are in-flight.
// This is the deadlock regression test: if goroutines block on a
// full fetchResults channel during shutdown, fetchWg.Wait hangs.
func TestShareGroupAsyncShutdownNoHang(t *testing.T) {
	t.Parallel()

	// 3 brokers to maximize concurrent goroutines.
	c := newCluster(t,
		NumBrokers(3),
		SeedTopics(3, "share-shutdown"),
	)
	group := "share-test-shutdown"

	produceShareN(t, c, "share-shutdown", group, 50)

	cl := newPlainClient(t, c,
		kgo.ConsumeTopics("share-shutdown"),
		kgo.ShareGroup(group),
	)

	// Poll once to establish sessions and start goroutines.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	cl.PollFetches(ctx)
	cancel()

	// Start a poll with a long timeout. Goroutines are now
	// in-flight waiting for broker MaxWait.
	go func() {
		longCtx, longCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer longCancel()
		cl.PollFetches(longCtx)
	}()
	time.Sleep(100 * time.Millisecond)

	// Close should complete within a few seconds, not hang.
	done := make(chan struct{})
	go func() {
		cl.Close()
		close(done)
	}()

	select {
	case <-done:
		// Success: Close returned promptly.
	case <-time.After(10 * time.Second):
		t.Fatal("cl.Close() hung for 10s -- probable deadlock in fetchWg.Wait")
	}
}

// TestShareGroupAsyncMultiSourceRecordIntegrity verifies that with
// multiple brokers, ALL partitions' records are eventually consumed
// even with the async early-return model. This catches regressions
// where early return starves slower sources.
func TestShareGroupAsyncMultiSourceRecordIntegrity(t *testing.T) {
	t.Parallel()

	// 3 brokers, 3 partitions, 1 per broker.
	c := newCluster(t,
		NumBrokers(3),
		SeedTopics(3, "share-integrity"),
	)
	group := "share-test-integrity"

	admin := newPlainClient(t, c,
		kgo.DefaultProduceTopic("share-integrity"),
		kgo.RecordPartitioner(kgo.RoundRobinPartitioner()),
	)

	c.SetGroupConfigs(group, map[string]string{"share.auto.offset.reset": "earliest"})

	const total = 90
	for i := range total {
		admin.Produce(
			context.Background(),
			kgo.StringRecord(strconv.Itoa(i)),
			func(_ *kgo.Record, err error) {
				if err != nil {
					t.Errorf("produce %d: %v", i, err)
				}
			},
		)
	}
	if err := admin.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	cl := newShareConsumer(t, c, "share-integrity", group)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	partitions := make(map[int32]int)
	var got int
	for got < total && ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		for _, r := range fetches.Records() {
			got++
			partitions[r.Partition]++
			r.Ack(kgo.AckAccept)
		}
	}
	if got != total {
		t.Fatalf("expected %d records, got %d (by partition: %v)", total, got, partitions)
	}
	// With round-robin across 3 partitions, each should have ~30.
	if len(partitions) < 3 {
		t.Errorf("expected records from 3 partitions, got %d: %v", len(partitions), partitions)
	}
	t.Logf("records by partition: %v", partitions)
}

// TestShareGroupMaxConcurrentFetches verifies that share consumers work
// correctly under each fetch-concurrency mode:
//   - MaxConcurrentFetches 0: strict pull (fetch only on poll)
//   - MaxConcurrentFetches 1: single buffered fetch
//   - MaxConcurrentFetches 2: two concurrent fetches
//   - ShareMaxRecordsStrict: convenience option that implicitly sets
//     MaxConcurrentFetches=0 and caps records-per-poll at ShareMaxRecords
//
// The "strict" subtest additionally asserts that no PollFetches returns
// more than ShareMaxRecords records -- the contract the option exists
// to provide.
func TestShareGroupMaxConcurrentFetches(t *testing.T) {
	t.Parallel()
	const maxPerStrictPoll int32 = 50
	cases := []struct {
		name       string
		opts       []kgo.Opt
		maxPerPoll int32 // >0 asserts each poll returns <= this
	}{
		{"0", []kgo.Opt{kgo.MaxConcurrentFetches(0)}, 0},
		{"1", []kgo.Opt{kgo.MaxConcurrentFetches(1)}, 0},
		{"2", []kgo.Opt{kgo.MaxConcurrentFetches(2)}, 0},
		{"strict", []kgo.Opt{kgo.ShareMaxRecords(maxPerStrictPoll), kgo.ShareMaxRecordsStrict()}, maxPerStrictPoll},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testShareGroupFetchLimits(t, tc.name, tc.opts, tc.maxPerPoll)
		})
	}
}

func testShareGroupFetchLimits(t *testing.T, name string, opts []kgo.Opt, maxPerPoll int32) {
	topic := "share-fetchlim-" + name
	group := "share-test-fetchlim-" + name
	const total = 1000

	c := newCluster(t, NumBrokers(2), SeedTopics(1, topic))
	produceShareN(t, c, topic, group, total)

	cl := newShareConsumer(t, c, topic, group, opts...)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var got int
	var maxObservedPoll int32
	for got < total && ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		recs := fetches.Records()
		if n := int32(len(recs)); n > maxObservedPoll {
			maxObservedPoll = n
		}
		if maxPerPoll > 0 && int32(len(recs)) > maxPerPoll {
			t.Errorf("poll returned %d records, expected at most %d", len(recs), maxPerPoll)
		}
		got += len(recs)
		for _, r := range recs {
			r.Ack(kgo.AckAccept)
		}
	}
	if got != total {
		t.Fatalf("expected %d records, got %d (max-per-poll observed=%d)", total, got, maxObservedPoll)
	}
	if maxPerPoll > 0 && maxObservedPoll == 0 {
		t.Fatalf("no records observed in any poll")
	}
	flushCtx, flushCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := cl.FlushAcks(flushCtx); err != nil {
		t.Fatalf("FlushAcks: %v", err)
	}
	flushCancel()
}

// TestShareGroupAckRenew verifies that AckRenew extends the broker's
// acquisition lock past its normal timeout. The lock duration is set
// to 200ms; the test holds a record for ~600ms (3x the lock window)
// while renewing every 80ms, then accepts. A second consumer must not
// see the record redelivered -- without the renews, the broker would
// release the record after the 200ms lock expires and the sweep fires.
func TestShareGroupAckRenew(t *testing.T) {
	t.Parallel()

	c := newCluster(t,
		SeedTopics(1, "share-renew-ext"),
		BrokerConfigs(map[string]string{
			// Larger lock + self-paced renews (not ticker-paced) so
			// slow FlushAcks round-trips under parallel -race load
			// cannot cause two consecutive renews to straddle a lock
			// expiry.
			"group.share.record.lock.duration.ms": "500",
			"share.record.lock.sweep.interval.ms": "100",
		}),
	)
	group := "share-test-renew-ext"
	produceShareN(t, c, "share-renew-ext", group, 1)

	cl1 := newShareConsumer(t, c, "share-renew-ext", group)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Acquire the record.
	var acquired *kgo.Record
	for acquired == nil && ctx.Err() == nil {
		fetches := cl1.PollFetches(ctx)
		if recs := fetches.Records(); len(recs) > 0 {
			acquired = recs[0]
		}
	}
	if acquired == nil {
		t.Fatal("never acquired the record")
	}

	// Self-paced renew: after each FlushAcks returns, sleep 100ms
	// (well below the 500ms lock) then renew again. Runs for ~900ms
	// total so the held record crosses nearly two lock windows.
	// Sleeping after the round-trip (rather than ticker-paced) makes
	// the gap between renews bounded by sleep + FlushAcks latency,
	// not by ticker drift when FlushAcks stalls.
	renewCount := 0
	firstDeadline := acquired.AcquisitionDeadline()
	deadline := time.Now().Add(900 * time.Millisecond)
	for time.Now().Before(deadline) {
		acquired.Ack(kgo.AckRenew)
		renewCount++
		flushCtx, flushCancel := context.WithTimeout(ctx, 1*time.Second)
		if err := cl1.FlushAcks(flushCtx); err != nil {
			flushCancel()
			t.Fatalf("FlushAcks renew: %v", err)
		}
		flushCancel()
		if !time.Now().Before(deadline) {
			break
		}
		select {
		case <-time.After(100 * time.Millisecond):
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	// At least one renew must have fired: without it, the test isn't
	// exercising the renew path and the post-test no-redelivery check
	// is meaningless. The exact count is timing-dependent under -race
	// + parallel test load (each FlushAcks round-trip can take
	// hundreds of ms), so we don't assert a larger lower bound. The
	// true correctness check is the "no redelivery on cl2" below.
	if renewCount < 1 {
		t.Fatalf("expected >=1 renew, got %d", renewCount)
	}
	if d := acquired.AcquisitionDeadline(); !d.After(firstDeadline) {
		t.Errorf("AcquisitionDeadline is %v after %d renews, want later than the first deadline %v", d, renewCount, firstDeadline)
	}

	acquired.Ack(kgo.AckAccept)
	flushCtx, flushCancel := context.WithTimeout(ctx, 1*time.Second)
	if err := cl1.FlushAcks(flushCtx); err != nil {
		flushCancel()
		t.Fatalf("FlushAcks accept: %v", err)
	}
	flushCancel()
	cl1.Close()

	// Consumer 2 must not see the record redelivered.
	cl2 := newShareConsumer(t, c, "share-renew-ext", group)
	verifyCtx, verifyCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer verifyCancel()
	var redelivered int
	for verifyCtx.Err() == nil {
		fetches := cl2.PollFetches(verifyCtx)
		redelivered += len(fetches.Records())
		for _, r := range fetches.Records() {
			r.Ack(kgo.AckAccept)
		}
	}
	if redelivered > 0 {
		t.Errorf("renewed-then-accepted record was redelivered %d time(s); renew likely failed", redelivered)
	}
}

// TestShareGroupClientRejoinAfterFence verifies the kgo share consumer
// transparently recovers from a broker-side fence. The session timeout
// (500ms) is shorter than the kgo client's 1s heartbeat-interval floor
// (consumer_share.go), so the broker fences the member between
// heartbeats; the next heartbeat returns UNKNOWN_MEMBER_ID and the
// client must reset to epoch 0 and rejoin without losing records.
//
// We consume half the records, wait for the fence and the rejoin with
// the other half still outstanding, then consume the rest. A share
// group's epoch bumps only when a member joins, so an epoch past the
// first join, with the member back, is the rejoin. The remaining
// records must arrive after it.
func TestShareGroupClientRejoinAfterFence(t *testing.T) {
	t.Parallel()

	const topic = "share-rejoin"
	const group = "share-test-rejoin"
	const total = 100

	c := newCluster(t,
		SeedTopics(1, topic),
		BrokerConfigs(map[string]string{
			// Broker suggests heartbeat every 100ms. The kgo share
			// client floors the heartbeat interval at 1s
			// (consumer_share.go), so it heartbeats every 1s in
			// practice. Session timeout 500ms is below that floor,
			// so the broker fences the member between heartbeats;
			// the next heartbeat returns UNKNOWN_MEMBER_ID and the
			// client must reset epoch and rejoin.
			"group.share.heartbeat.interval.ms": "100",
			"group.share.session.timeout.ms":    "500",
		}),
	)
	produceShareN(t, c, topic, group, total)

	cl := newShareConsumer(t, c, topic, group)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// produceShareN sets Value (not Key), so identify records by Value.
	seen := make(map[string]bool, total)
	var deliveries int
	consume := func(want int) {
		t.Helper()
		for len(seen) < want && ctx.Err() == nil {
			fetches := cl.PollFetches(ctx)
			for _, r := range fetches.Records() {
				deliveries++
				seen[string(r.Value)] = true
				r.Ack(kgo.AckAccept)
			}
		}
		if len(seen) < want {
			t.Fatalf("expected %d unique records, got %d (deliveries=%d)", want, len(seen), deliveries)
		}
	}

	consume(total / 2)

	g, err := c.WaitGroupInfo(ctx, group, func(g *GroupInfo) bool {
		return g != nil && g.Epoch > 1 && len(g.Members) == 1
	})
	if err != nil {
		t.Fatalf("waiting for the member to be fenced and rejoin: %v", err)
	}

	consume(total)
	t.Logf("deliveries=%d, unique=%d, group epoch=%d", deliveries, len(seen), g.Epoch)
}

// TestShareGroupRebalanceOccurs verifies that the broker actually
// rebalances when membership changes AND that records flow correctly
// across each rebalance. Asserts both:
//
//  1. ShareGroupDescribe's GroupEpoch bumps when consumer 2 joins and
//     again when it leaves -- without this, a bug that silently broke
//     rebalance computation could pass "looks like it's working" tests.
//  2. Every produced record is consumed across the whole test, even
//     though rebalances fire mid-flow. A rebalance that drops acquired
//     records, double-counts acks, or strands a cursor on the old
//     leader would manifest as missing or extra records here.
//
// Consumer 1 processes slowly (per-record sleep) so consumer 2 has
// work to do when it joins, and so both consumers are actively
// consuming when the rebalance fires. A multi-partition topic is
// required so the broker can redistribute partitions between members.
func TestShareGroupRebalanceOccurs(t *testing.T) {
	t.Parallel()

	const topic = "share-rebal"
	const group = "share-test-rebal"
	const total = 150
	const partitions = 4
	// perRecordDelay stretches consumption so the rebalance fires
	// while records are still in flight. Each consumer processes at
	// this rate; with 150 records and two consumers for a portion of
	// the run, total wall-clock is ~1s under -race.
	const perRecordDelay = 2 * time.Millisecond

	c := newCluster(t, SeedTopics(int32(partitions), topic))
	produceShareN(t, c, topic, group, total)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// waitForMembers waits for the group to carry want members and
	// returns the epoch it settled on.
	waitForMembers := func(want int) int32 {
		t.Helper()
		g, err := c.WaitGroupInfo(ctx, group, func(g *GroupInfo) bool {
			return g != nil && len(g.Members) == want
		})
		if err != nil {
			t.Fatalf("waiting for %d members: %v", want, err)
		}
		return g.Epoch
	}

	// seen is shared between both consumers; a record acquired twice
	// (e.g. released on one member's leave) appears in `deliveries`
	// but not in `seen`.
	var seenMu sync.Mutex
	seen := make(map[string]bool, total)
	var deliveries atomic.Int64

	// runConsumer polls + acks with a per-record delay so rebalances
	// happen while records are in flight. Runs until ctx expires OR
	// the shared `seen` covers all `total` keys.
	runConsumer := func(name string, cl *kgo.Client, perRecordDelay time.Duration) {
		for {
			seenMu.Lock()
			done := len(seen) >= total
			seenMu.Unlock()
			if done || ctx.Err() != nil {
				return
			}
			fetches := cl.PollFetches(ctx)
			for _, r := range fetches.Records() {
				deliveries.Add(1)
				seenMu.Lock()
				seen[string(r.Value)] = true
				seenMu.Unlock()
				time.Sleep(perRecordDelay)
				r.Ack(kgo.AckAccept)
			}
			_ = name
		}
	}

	// Consumer 1 starts alone.
	cl1 := newShareConsumer(t, c, topic, group)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); runConsumer("cl1", cl1, perRecordDelay) }()
	e1 := waitForMembers(1)

	// Give consumer 1 time to consume some records so the rebalance
	// fires mid-flow rather than before any records are processed.
	for deliveries.Load() < int64(total/5) && ctx.Err() == nil {
		time.Sleep(20 * time.Millisecond)
	}
	if ctx.Err() != nil {
		t.Fatal("consumer 1 never consumed any records")
	}

	// Consumer 2 joins while consumer 1 is actively processing.
	cl2 := newShareConsumer(t, c, topic, group)
	wg.Add(1)
	go func() { defer wg.Done(); runConsumer("cl2", cl2, perRecordDelay) }()
	e2 := waitForMembers(2)
	if e2 <= e1 {
		t.Fatalf("expected epoch bump after consumer 2 joined (e1=%d, e2=%d)", e1, e2)
	}

	// Let the two-member phase run long enough that each consumer
	// processes a non-trivial share of the remaining records before
	// consumer 2 leaves. The rebalance on leave will release records
	// consumer 2 had acquired back to consumer 1.
	targetAfterJoin := deliveries.Load() + int64(total/5)
	for deliveries.Load() < targetAfterJoin && ctx.Err() == nil {
		time.Sleep(20 * time.Millisecond)
	}

	// Consumer 2 leaves mid-flow -- the rebalance that follows must
	// redistribute partitions so consumer 1 can drain the rest.
	cl2.Close()
	e3 := waitForMembers(1)
	if e3 <= e2 {
		t.Fatalf("expected epoch bump after consumer 2 left (e2=%d, e3=%d)", e2, e3)
	}

	// Consumer 1 drains the remaining records. Wait for runConsumer
	// goroutines to exit so we can read `seen` without racing.
	wg.Wait()
	seenMu.Lock()
	uniqueSeen := len(seen)
	seenMu.Unlock()
	if uniqueSeen != total {
		t.Fatalf("expected %d unique records across the rebalance, got %d (deliveries=%d, final epoch=%d)",
			total, uniqueSeen, deliveries.Load(), e3)
	}
	t.Logf("epochs: join=%d, +c2=%d, -c2=%d; unique=%d, deliveries=%d",
		e1, e2, e3, uniqueSeen, deliveries.Load())
}

// TestShareGroupInvalidShareSessionReset verifies the client transparently
// recovers when the broker reports InvalidShareSessionEpoch at the top
// level of a ShareFetch response -- the signal that the broker's session
// state has diverged from the client's (e.g., after a broker-side
// session eviction). The client must call resetShareSession and rebuild
// the session at epoch 0 without losing records.
//
// ControlKey hooks are one-shot by default (dropped after returning
// true), so the post-reset fetches would bypass the hook entirely if
// we let that happen. KeepControl keeps the hook alive for every
// ShareFetch so we can observe the full epoch sequence across the
// injection and recovery.
func TestShareGroupInvalidShareSessionReset(t *testing.T) {
	t.Parallel()

	const topic = "share-invalidsess"
	const group = "share-test-invalidsess"
	const total = 50

	c := newCluster(t, SeedTopics(1, topic))
	produceShareN(t, c, topic, group, total)

	var injected atomic.Bool
	var postResetEpoch0Seen atomic.Bool
	var allEpochs []int32
	var epochsMu sync.Mutex
	c.ControlKey(int16(kmsg.ShareFetch), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		// Keep the hook for every ShareFetch -- otherwise it drops as
		// soon as we return true to inject the error, and the
		// post-reset epoch=0 fetch goes unobserved.
		c.KeepControl()
		req := kreq.(*kmsg.ShareFetchRequest)
		epochsMu.Lock()
		allEpochs = append(allEpochs, req.ShareSessionEpoch)
		epochsMu.Unlock()
		if injected.Load() && req.ShareSessionEpoch == 0 {
			postResetEpoch0Seen.Store(true)
			return nil, nil, false
		}
		if req.ShareSessionEpoch > 0 && injected.CompareAndSwap(false, true) {
			resp := req.ResponseKind().(*kmsg.ShareFetchResponse)
			resp.ErrorCode = kerr.InvalidShareSessionEpoch.Code
			return resp, nil, true
		}
		return nil, nil, false
	})

	cl := newShareConsumer(t, c, topic, group)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Poll until every record has been consumed AND the post-reset
	// epoch=0 fetch has been observed. The client's source loop issues
	// empty fetches between polls, which is what drives the post-error
	// reset cycle the hook is watching for.
	seen := make(map[string]bool, total)
	deadline := time.Now().Add(5 * time.Second)
	for ctx.Err() == nil && (len(seen) < total || !postResetEpoch0Seen.Load()) {
		if time.Now().After(deadline) {
			break
		}
		pollCtx, pollCancel := context.WithTimeout(ctx, 300*time.Millisecond)
		fetches := cl.PollFetches(pollCtx)
		pollCancel()
		for _, r := range fetches.Records() {
			seen[string(r.Value)] = true
			r.Ack(kgo.AckAccept)
		}
	}
	if len(seen) < total {
		t.Fatalf("expected %d unique records, got %d", total, len(seen))
	}
	if !injected.Load() {
		t.Fatal("never injected InvalidShareSessionEpoch -- no post-initial fetch occurred")
	}
	if !postResetEpoch0Seen.Load() {
		epochsMu.Lock()
		seq := append([]int32(nil), allEpochs...)
		epochsMu.Unlock()
		t.Fatalf("client never sent ShareSessionEpoch=0 after the reset -- observed epoch sequence: %v", seq)
	}
}

// TestShareGroupSubscriptionPurge exercises two intertwined paths:
//
//  1. Subscription change mid-consume: when PurgeTopicsFromConsuming
//     removes a topic, the next ShareGroupHeartbeat must carry the
//     updated SubscribedTopicNames and the broker must rebalance the
//     group so the removed topic is no longer assigned.
//  2. Purge state cleanup: records from the purged topic stop arriving
//     and any pending acks queued for the purged topic are reported
//     via the ShareAckCallback as errShareConsumerLeft (purgeTopics'
//     drainAndClose path). No stale cursor or ack state should
//     survive the purge.
//
// Combining these into one test catches regressions in either path
// in a single run and also verifies they compose correctly (purge
// should drive the subscription change, not just locally drop state).
func TestShareGroupSubscriptionPurge(t *testing.T) {
	t.Parallel()
	// Each subtest takes the fetch buffered at the purge through a
	// different strip.
	t.Run("PollFetches", func(t *testing.T) {
		t.Parallel()
		testShareGroupSubscriptionPurge(t, func(cl *kgo.Client, ctx context.Context) kgo.Fetches { return cl.PollFetches(ctx) })
	})
	t.Run("PollRecords", func(t *testing.T) {
		t.Parallel()
		testShareGroupSubscriptionPurge(t, func(cl *kgo.Client, ctx context.Context) kgo.Fetches { return cl.PollRecords(ctx, 5) })
	})
}

func testShareGroupSubscriptionPurge(t *testing.T, poll func(*kgo.Client, context.Context) kgo.Fetches) {
	const topicA = "share-purge-a"
	const topicB = "share-purge-b"
	const group = "share-test-purge"
	const perTopic = 25

	c := newCluster(t,
		SeedTopics(1, topicA),
		SeedTopics(1, topicB),
		BrokerConfigs(map[string]string{
			// kfake's default heartbeat interval is 5s; the kgo share
			// client floors at 1s. Without this override the test
			// waits up to 5s for the next heartbeat to carry the
			// updated SubscribedTopicNames after the purge.
			"group.share.heartbeat.interval.ms": "100",
		}),
	)

	// Produce records to both topics before the consumer joins so that
	// share.auto.offset.reset=earliest picks them up.
	prodCl := newPlainClient(t, c)
	c.SetGroupConfigs(group, map[string]string{"share.auto.offset.reset": "earliest"})
	for i := range perTopic {
		v := []byte(strconv.Itoa(i))
		prodCl.Produce(context.Background(), &kgo.Record{Topic: topicA, Value: v}, nil)
		prodCl.Produce(context.Background(), &kgo.Record{Topic: topicB, Value: v}, nil)
	}
	if err := prodCl.Flush(context.Background()); err != nil {
		t.Fatalf("produce flush: %v", err)
	}

	// Collect ShareAckCallback invocations so we can verify
	// errShareConsumerLeft fires for A's queued acks at purge time.
	var acks shareAckCollector

	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(topicA, topicB),
		kgo.ShareGroup(group),
		kgo.FetchMaxWait(200*time.Millisecond),
		acks.opt(),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Phase 1: poll until we grab at least one topicA record, holding
	// up to 3 A records un-acked from the poll that first produced
	// them; ack every non-held record normally. We stop polling the
	// moment we have held records: finalizePreviousPoll on a
	// subsequent poll would auto-accept records whose status is 0,
	// sending the "held" acks to the broker and defeating the
	// closed-cursor ack test below. Polls before we see an A record
	// are safe because all their records get acked (status=Accept),
	// so finalizePreviousPoll on those records is a no-op.
	aBeforePurge := make(map[string]bool)
	bBeforePurge := make(map[string]bool)
	var heldA []*kgo.Record
	deadline := time.Now().Add(10 * time.Second)
	for len(heldA) == 0 && time.Now().Before(deadline) && ctx.Err() == nil {
		// Taking 5 records leaves the rest of a fetch buffered when
		// we purge.
		pollCtx, pollCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		fetches := cl.PollRecords(pollCtx, 5)
		pollCancel()
		for _, r := range fetches.Records() {
			if r.Topic == topicA {
				aBeforePurge[string(r.Value)] = true
				if len(heldA) < 3 {
					heldA = append(heldA, r)
				} else {
					r.Ack(kgo.AckAccept)
				}
			} else {
				bBeforePurge[string(r.Value)] = true
				r.Ack(kgo.AckAccept)
			}
		}
	}
	if len(heldA) == 0 {
		t.Fatalf("never polled any topicA records within deadline (aBeforePurge=%d, bBeforePurge=%d)", len(aBeforePurge), len(bBeforePurge))
	}

	// Phase 2: purge topicA. This should (a) close the topicA cursors
	// so subsequent r.Ack calls fail with errShareConsumerLeft via
	// the callback, and (b) trigger a heartbeat with the reduced
	// SubscribedTopicNames.
	cl.PurgeTopicsFromConsuming(topicA)

	// Immediately ack the held A records. With the cursor closed,
	// appendAck enqueues an errShareConsumerLeft ShareAckResult per
	// record via the callback ring.
	for _, r := range heldA {
		r.Ack(kgo.AckAccept)
	}

	// Phase 3: verify the broker sees the updated subscription, which
	// the next heartbeat carries.
	g, err := c.WaitGroupInfo(ctx, group, func(g *GroupInfo) bool {
		return g != nil && len(g.Members) == 1 && slices.Equal(g.Members[0].SubscribedTopics, []string{topicB})
	})
	if err != nil {
		t.Fatalf("broker never saw the subscription change: group %+v", g)
	}

	// Phase 4: continue consuming. Verify only B records arrive and
	// that all B records are eventually seen.
	produceExtraStart := perTopic
	for i := range perTopic {
		v := []byte(strconv.Itoa(produceExtraStart + i))
		prodCl.Produce(context.Background(), &kgo.Record{Topic: topicA, Value: v}, nil)
		prodCl.Produce(context.Background(), &kgo.Record{Topic: topicB, Value: v}, nil)
	}
	if err := prodCl.Flush(context.Background()); err != nil {
		t.Fatalf("produce flush 2: %v", err)
	}

	bAllSeen := make(map[string]bool)
	for k := range bBeforePurge {
		bAllSeen[k] = true
	}
	var postPurgeAFromFetch int
	deadline = time.Now().Add(10 * time.Second)
	for len(bAllSeen) < perTopic*2 && time.Now().Before(deadline) && ctx.Err() == nil {
		pollCtx, pollCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		fetches := poll(cl, pollCtx)
		pollCancel()
		for _, r := range fetches.Records() {
			if r.Topic == topicA {
				postPurgeAFromFetch++
			} else {
				bAllSeen[string(r.Value)] = true
				r.Ack(kgo.AckAccept)
			}
		}
	}
	if postPurgeAFromFetch != 0 {
		t.Errorf("received %d topicA records after purge; purge did not stop topicA delivery", postPurgeAFromFetch)
	}
	if len(bAllSeen) < perTopic*2 {
		t.Fatalf("expected %d topicB records across the run, got %d", perTopic*2, len(bAllSeen))
	}

	// Phase 5: verify the callback reported errShareConsumerLeft for
	// A partitions. The sentinel is unexported on purpose (the
	// condition is non-actionable, kgo does not want users writing
	// errors.Is retry patterns against it), so we match on the
	// stable leading substring of its message.
	cbResults := acks.snapshot()
	var leftErrsForA int
	for _, r := range cbResults {
		if r.Topic == topicA && r.Err != nil && strings.Contains(r.Err.Error(), "share consumer has left") {
			leftErrsForA++
		}
	}
	if leftErrsForA == 0 {
		t.Errorf("ShareAckCallback never fired with errShareConsumerLeft for topicA after purge; results=%+v", cbResults)
	}
}

// TestShareGroupInvalidShareSessionResetOnAck mirrors
// TestShareGroupInvalidShareSessionReset for the ShareAcknowledge
// path: the client sends a standalone ShareAcknowledge (triggered by
// FlushAcks or piggybacked on ShareFetch), the broker returns a
// top-level InvalidShareSessionEpoch, and the client must
// resetShareSession, surface the failed acks via ShareAckCallback,
// and continue consuming. Without this, a session-reset fired by the
// ack path (shareAck at consumer_share.go:1742) is untested -- same
// risk class as the fetch path but a different code site.
func TestShareGroupInvalidShareSessionResetOnAck(t *testing.T) {
	t.Parallel()

	const topic = "share-invalidack"
	const group = "share-test-invalidack"
	const total = 30

	c := newCluster(t,
		SeedTopics(1, topic),
		BrokerConfigs(map[string]string{
			"group.share.heartbeat.interval.ms": "100",
		}),
	)
	produceShareN(t, c, topic, group, total)

	// Intercept the first ack-carrying request once and return a
	// top-level InvalidShareSessionEpoch. The client may send acks
	// either as a standalone ShareAcknowledge (FlushAcks with no
	// pending fetch to piggyback on) OR piggybacked on ShareFetch;
	// handle both cases. KeepControl lets us continue observing
	// post-reset traffic so a regression that stops issuing fetches
	// after the reset would surface here.
	var injected atomic.Bool
	var postResetFetchEpoch0 atomic.Bool
	injectTopLevel := func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		switch req := kreq.(type) {
		case *kmsg.ShareAcknowledgeRequest:
			// Only intercept a request that actually carries acks.
			hasAcks := false
			for _, rt := range req.Topics {
				for _, rp := range rt.Partitions {
					if len(rp.AcknowledgementBatches) > 0 {
						hasAcks = true
						break
					}
				}
			}
			if !hasAcks || !injected.CompareAndSwap(false, true) {
				return nil, nil, false
			}
			resp := req.ResponseKind().(*kmsg.ShareAcknowledgeResponse)
			resp.ErrorCode = kerr.InvalidShareSessionEpoch.Code
			return resp, nil, true
		case *kmsg.ShareFetchRequest:
			if injected.Load() && req.ShareSessionEpoch == 0 {
				postResetFetchEpoch0.Store(true)
				return nil, nil, false
			}
			// Inject only on a ShareFetch that carries piggybacked acks.
			hasAcks := false
			for _, rt := range req.Topics {
				for _, rp := range rt.Partitions {
					if len(rp.AcknowledgementBatches) > 0 {
						hasAcks = true
						break
					}
				}
			}
			if !hasAcks || !injected.CompareAndSwap(false, true) {
				return nil, nil, false
			}
			resp := req.ResponseKind().(*kmsg.ShareFetchResponse)
			resp.ErrorCode = kerr.InvalidShareSessionEpoch.Code
			return resp, nil, true
		}
		return nil, nil, false
	}
	c.ControlKey(int16(kmsg.ShareAcknowledge), injectTopLevel)
	c.ControlKey(int16(kmsg.ShareFetch), injectTopLevel)

	// Capture ShareAckCallback invocations so we can verify the
	// failed acks surfaced to the user with InvalidShareSessionEpoch.
	var acks shareAckCollector

	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ShareGroup(group),
		kgo.FetchMaxWait(200*time.Millisecond),
		acks.opt(),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Consume every record. Records whose acks hit the injected error
	// get released on the broker side (the broker never recorded the
	// ack because the session was "invalid"); after the client resets
	// and re-fetches with epoch=0, those records are re-delivered.
	seen := make(map[string]int, total) // key -> delivery count
	deadline := time.Now().Add(5 * time.Second)
	for ctx.Err() == nil && (len(seen) < total || !injected.Load() || !postResetFetchEpoch0.Load()) {
		if time.Now().After(deadline) {
			break
		}
		pollCtx, pollCancel := context.WithTimeout(ctx, 300*time.Millisecond)
		fetches := cl.PollFetches(pollCtx)
		pollCancel()
		for _, r := range fetches.Records() {
			seen[string(r.Value)]++
			r.Ack(kgo.AckAccept)
		}
	}
	if len(seen) < total {
		t.Fatalf("expected %d unique records, got %d (injected=%v, postResetFetchEpoch0=%v)",
			total, len(seen), injected.Load(), postResetFetchEpoch0.Load())
	}
	if !injected.Load() {
		t.Fatal("never injected top-level ack error -- no ack-carrying request reached the broker")
	}
	if !postResetFetchEpoch0.Load() {
		t.Fatal("client never issued a post-reset ShareSessionEpoch=0 fetch")
	}

	// Callback must have reported at least one partition result with
	// InvalidShareSessionEpoch -- the failed batch that triggered the
	// reset.
	cbResults := acks.snapshot()
	var gotInvalidSess int
	for _, r := range cbResults {
		if errors.Is(r.Err, kerr.InvalidShareSessionEpoch) {
			gotInvalidSess++
		}
	}
	if gotInvalidSess == 0 {
		t.Errorf("ShareAckCallback never surfaced InvalidShareSessionEpoch; results=%+v", cbResults)
	}
}

// TestShareGroupAckCallbackSuccessPath verifies the ShareAckCallback
// happy path: acked records produce a callback invocation with nil
// Err for every partition the acks covered. Previously only the
// failure branches of the callback (errShareConsumerLeft,
// non-retryable ack errors) had any coverage; a regression that
// dropped the callback on success would have shipped invisibly.
func TestShareGroupAckCallbackSuccessPath(t *testing.T) {
	t.Parallel()

	const topic = "share-cbsuccess"
	const group = "share-test-cbsuccess"
	const partitions = 3
	const total = 60 // spread across partitions to assert multi-partition callback coverage

	c := newCluster(t, SeedTopics(partitions, topic))

	admin := newPlainClient(t, c)
	c.SetGroupConfigs(group, map[string]string{"share.auto.offset.reset": "earliest"})

	for i := range total {
		admin.Produce(context.Background(), &kgo.Record{
			Topic: topic,
			// Spread across partitions by including i in the key; the
			// default hash partitioner will distribute.
			Key:   []byte(strconv.Itoa(i)),
			Value: []byte(strconv.Itoa(i)),
		}, nil)
	}
	if err := admin.Flush(context.Background()); err != nil {
		t.Fatalf("produce flush: %v", err)
	}

	var acks shareAckCollector

	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ShareGroup(group),
		kgo.FetchMaxWait(200*time.Millisecond),
		acks.opt(),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	touchedParts := make(map[int32]bool)
	seen := make(map[string]bool)
	for len(seen) < total && ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		for _, r := range fetches.Records() {
			seen[string(r.Value)] = true
			touchedParts[r.Partition] = true
			r.Ack(kgo.AckAccept)
		}
	}
	if len(seen) < total {
		t.Fatalf("expected %d records, got %d", total, len(seen))
	}

	// Force any remaining queued acks to flush so the callback
	// invocations are deterministic before we read cbResults.
	flushCtx, flushCancel := context.WithTimeout(ctx, 5*time.Second)
	if err := cl.FlushAcks(flushCtx); err != nil {
		t.Fatalf("FlushAcks: %v", err)
	}
	flushCancel()

	cbResults := acks.snapshot()
	if len(cbResults) == 0 {
		t.Fatal("ShareAckCallback never fired on success path")
	}
	// Every callback result must be for our topic with a nil error;
	// any non-nil error here would indicate a silent ack failure.
	partsWithNilErr := make(map[int32]bool)
	for _, r := range cbResults {
		if r.Topic != topic {
			t.Errorf("callback reported unexpected topic %q", r.Topic)
			continue
		}
		if r.Err != nil {
			t.Errorf("callback reported error on happy path for partition %d: %v", r.Partition, r.Err)
			continue
		}
		partsWithNilErr[r.Partition] = true
	}
	// Every partition we actually saw records from must have been
	// reported by the callback at least once.
	for p := range touchedParts {
		if !partsWithNilErr[p] {
			t.Errorf("partition %d had records consumed but no success callback result", p)
		}
	}
}

// TestShareGroupNonRetryableAckError verifies that a non-retryable
// per-partition ack error (UnknownTopicID in this case) reaches the
// user via ShareAckCallback and that the acks are NOT requeued --
// isShareAckRetryable excludes NotLeader/FencedLeader/UnknownTopic*
// specifically because requeuing would loop forever against an error
// the broker will never recover from. The retryable path has its own
// test (TestShareGroupAckRequeue); this is its required counterpart.
func TestShareGroupNonRetryableAckError(t *testing.T) {
	t.Parallel()

	const topic = "share-nonretryack"
	const group = "share-test-nonretryack"
	// Single record keeps the ack flow deterministic: one record
	// produces one ack, which reaches the broker in exactly one
	// request. This lets us unambiguously assert that no ack-carrying
	// request follows the intercepted one -- any such request means
	// the client retried a non-retryable error.
	const total = 1

	c := newCluster(t,
		SeedTopics(1, topic),
		BrokerConfigs(map[string]string{
			"group.share.heartbeat.interval.ms": "100",
		}),
	)
	produceShareN(t, c, topic, group, total)

	// Intercept the first ack-carrying request once (either standalone
	// ShareAcknowledge or piggybacked ShareFetch) and return a
	// per-partition non-retryable error. KeepControl lets us observe
	// that the client does NOT re-send those same offsets on later
	// requests (if it did, that'd indicate an accidental requeue).
	var injected atomic.Bool
	var ackReqAfterInject atomic.Int32
	inject := func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		switch req := kreq.(type) {
		case *kmsg.ShareAcknowledgeRequest:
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
				return nil, nil, false
			}
			if !injected.CompareAndSwap(false, true) {
				ackReqAfterInject.Add(1)
				return nil, nil, false
			}
			resp := req.ResponseKind().(*kmsg.ShareAcknowledgeResponse)
			for _, rt := range req.Topics {
				respTopic := kmsg.NewShareAcknowledgeResponseTopic()
				respTopic.TopicID = rt.TopicID
				for _, rp := range rt.Partitions {
					respPart := kmsg.NewShareAcknowledgeResponseTopicPartition()
					respPart.Partition = rp.Partition
					respPart.ErrorCode = kerr.UnknownTopicID.Code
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
				return nil, nil, false
			}
			if !injected.CompareAndSwap(false, true) {
				ackReqAfterInject.Add(1)
				return nil, nil, false
			}
			resp := req.ResponseKind().(*kmsg.ShareFetchResponse)
			for _, rt := range req.Topics {
				respTopic := kmsg.NewShareFetchResponseTopic()
				respTopic.TopicID = rt.TopicID
				for _, rp := range rt.Partitions {
					respPart := kmsg.NewShareFetchResponseTopicPartition()
					respPart.Partition = rp.Partition
					respPart.AcknowledgeErrorCode = kerr.UnknownTopicID.Code
					respTopic.Partitions = append(respTopic.Partitions, respPart)
				}
				resp.Topics = append(resp.Topics, respTopic)
			}
			return resp, nil, true
		}
		return nil, nil, false
	}
	c.ControlKey(int16(kmsg.ShareAcknowledge), inject)
	c.ControlKey(int16(kmsg.ShareFetch), inject)

	var acks shareAckCollector

	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ShareGroup(group),
		kgo.FetchMaxWait(200*time.Millisecond),
		acks.opt(),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	seen := make(map[string]bool, total)
	for len(seen) < total && ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		for _, r := range fetches.Records() {
			seen[string(r.Value)] = true
			r.Ack(kgo.AckAccept)
		}
	}
	// Force any queued acks out through the broker (FlushAcks will
	// return whether the acks succeeded or failed -- the callback
	// carries the per-partition outcomes).
	flushCtx, flushCancel := context.WithTimeout(ctx, 5*time.Second)
	if err := cl.FlushAcks(flushCtx); err != nil {
		t.Fatalf("FlushAcks: %v", err)
	}
	flushCancel()

	if !injected.Load() {
		t.Fatal("never injected non-retryable ack error")
	}

	cbResults := acks.snapshot()
	var gotUnknownTopicID int
	for _, r := range cbResults {
		if errors.Is(r.Err, kerr.UnknownTopicID) {
			gotUnknownTopicID++
		}
	}
	if gotUnknownTopicID == 0 {
		t.Errorf("ShareAckCallback never surfaced UnknownTopicID; results=%+v", cbResults)
	}
	// isShareAckRetryable excludes UnknownTopicID specifically so the
	// client does NOT requeue -- a requeue would loop forever against
	// an error the broker will never recover from. Zero post-inject
	// ack-carrying requests proves the acks were not requeued; any
	// value > 0 means the client is treating this error as retryable.
	if n := ackReqAfterInject.Load(); n != 0 {
		t.Errorf("expected 0 post-inject ack-carrying requests, got %d -- client appears to have requeued a non-retryable ack error", n)
	}
}

// TestShareGroupAckDedupRenewThenTerminal is a regression test for PR
// review finding #1: calling r.Ack(AckRenew) and then r.Ack(AckAccept)
// on the same record before the broker confirms the renew leaves two
// entries in cursor.pendingAcks for the same offset. buildAckRanges
// must dedupe these into ONE wire-format AcknowledgementBatch;
// otherwise the request carries two adjacent [X,X] batches for the
// same offset and the real broker rejects with INVALID_RECORD_STATE.
//
// Without the dedup loop in buildAckRanges, this test would observe
// two batches and fail.
func TestShareGroupAckDedupRenewThenTerminal(t *testing.T) {
	t.Parallel()

	const topic = "share-dedup"
	const group = "share-test-dedup"

	c := newCluster(t,
		SeedTopics(1, topic),
		BrokerConfigs(map[string]string{
			"group.share.heartbeat.interval.ms": "100",
		}),
	)
	produceShareN(t, c, topic, group, 1)

	// Capture the batch count on the first ack-carrying request.
	// Acks can land either on a standalone ShareAcknowledge (hasRenew
	// path triggers a pre-flight) or piggybacked on a ShareFetch,
	// depending on whether the second Ack's CAS flips status away
	// from AckRenew before the source loop builds the request. We
	// observe both and assert on whichever carries the acks.
	var batchCount atomic.Int32
	record := func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		var total int32
		switch req := kreq.(type) {
		case *kmsg.ShareAcknowledgeRequest:
			for _, rt := range req.Topics {
				for _, rp := range rt.Partitions {
					total += int32(len(rp.AcknowledgementBatches))
				}
			}
		case *kmsg.ShareFetchRequest:
			for _, rt := range req.Topics {
				for _, rp := range rt.Partitions {
					total += int32(len(rp.AcknowledgementBatches))
				}
			}
		}
		if total > 0 {
			// Record the FIRST ack-carrying request only, so a later
			// request retrying or piggybacking doesn't overwrite our
			// observation.
			batchCount.CompareAndSwap(0, total)
		}
		return nil, nil, false
	}
	c.ControlKey(int16(kmsg.ShareAcknowledge), record)
	c.ControlKey(int16(kmsg.ShareFetch), record)

	cl := newShareConsumer(t, c, topic, group)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var acked bool
	for !acked && ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		for _, r := range fetches.Records() {
			// Tight back-to-back: r.Ack has no Go scheduling point
			// between these two calls (appendAck uses a non-blocking
			// channel send). Both entries land in cursor.pendingAcks
			// before the source loop's ack timer fires.
			r.Ack(kgo.AckRenew)
			r.Ack(kgo.AckAccept)
			acked = true
		}
	}
	if !acked {
		t.Fatal("never consumed the single record")
	}

	// FlushAcks forces the source loop to drain cursor.pendingAcks
	// now (rather than waiting for the 1s ack timer). At drain time,
	// both entries are present and buildAckRanges must dedupe.
	flushCtx, flushCancel := context.WithTimeout(ctx, 5*time.Second)
	if err := cl.FlushAcks(flushCtx); err != nil {
		t.Fatalf("FlushAcks: %v", err)
	}
	flushCancel()

	got := batchCount.Load()
	if got == 0 {
		t.Fatal("no ack-carrying request was observed")
	}
	if got != 1 {
		t.Fatalf("expected exactly 1 AcknowledgementBatch (dedup of renew+terminal entries for the same offset), got %d -- buildAckRanges dedup regressed", got)
	}
}

// TestShareFetchAckedPartitionAnsweredOnce fails a ShareFetch that carries a
// piggybacked ack for the partition it also fetches. Kafka answers that
// partition once, with the ack error and the fetch error in one entry. The
// client keeps the first entry it sees for a partition, so a second entry
// loses the fetch error, or the records, that it carries.
func TestShareFetchAckedPartitionAnsweredOnce(t *testing.T) {
	t.Parallel()

	const topic, group = "share-ack-fetch-once", "share-ack-fetch-once-g"
	c := newCluster(t,
		SeedTopics(1, topic),
		BrokerConfigs(map[string]string{
			"group.share.heartbeat.interval.ms": "100",
		}),
	)
	produceShareN(t, c, topic, group, 1)

	injected := c.Fault(Fault{
		Keys:       []kmsg.Key{kmsg.ShareFetch},
		TopicID:    c.TopicInfo(topic).TopicID,
		Partitions: []int32{0},
		Err:        kerr.TopicAuthorizationFailed,
		When: func(kreq kmsg.Request) bool {
			for _, rt := range kreq.(*kmsg.ShareFetchRequest).Topics {
				for _, rp := range rt.Partitions {
					if len(rp.AcknowledgementBatches) > 0 {
						return true
					}
				}
			}
			return false
		},
	})

	cl := newShareConsumer(t, c, topic, group)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var sawErr bool
	for !sawErr && ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		for _, r := range fetches.Records() {
			r.Ack(kgo.AckAccept)
		}
		for _, fe := range fetches.Errors() {
			sawErr = sawErr || errors.Is(fe.Err, kerr.TopicAuthorizationFailed)
		}
	}
	if injected.Hits() == 0 {
		t.Fatal("no ShareFetch carried an ack")
	}
	if !sawErr {
		t.Error("the fetch error for a partition we also acked never reached PollFetches")
	}
}

// TestShareFetchWait verifies what a waiting ShareFetch does:
//   - at MaxWait, the fetch takes the records there are, even if they are
//     short of MinBytes, and answers its failed piggybacked acks
//   - a wake that frees nothing leaves the fetch waiting
//   - if another request uses the session, the fetch answers an error and its
//     failed acks, and acquires nothing
//   - if the connection drops, the member's records are released without
//     waiting for the fetch, but only after the requests sent before the drop
//   - if the session is replaced, the fetch acquires nothing
//   - if a control sleeps the fetch, the fetch still acquires
//   - if the topic is deleted, the fetch waits out MaxWait and answers
//     nothing for the topic
func TestShareFetchWait(t *testing.T) {
	t.Parallel()

	const topic, added, group = "share-wait-ack-err", "share-wait-added", "share-wait-ack-err-g"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic, added))
	produceShareN(t, c, topic, group, 1)
	cl := newPlainClient(t, c)
	memberID, topicID := joinShareGroupRaw(t, cl, group, topic)

	// Like Kafka, a MinBytes above MaxBytes waits only for MaxBytes.
	// Closing the session releases the record.
	capped := kmsg.NewPtrShareFetchRequest()
	capped.GroupID, capped.MemberID, capped.MaxRecords = kmsg.StringPtr(group), kmsg.StringPtr("capped"), 500
	capped.MinBytes, capped.MaxBytes, capped.MaxWaitMillis = 1<<20, 1, 5000
	capped.Topics = []kmsg.ShareFetchRequestTopic{{TopicID: topicID, Partitions: []kmsg.ShareFetchRequestTopicPartition{{PartitionMaxBytes: 1 << 20}}}}
	begin := time.Now()
	if cresp, err := capped.RequestWith(context.Background(), cl); err != nil || time.Since(begin) > time.Second || len(cresp.Topics) != 1 || len(cresp.Topics[0].Partitions[0].AcquiredRecords) != 1 {
		t.Fatalf("fetch with MinBytes above MaxBytes: took %v, err %v; want the record immediately", time.Since(begin), err)
	}
	capped.ShareSessionEpoch, capped.Topics = -1, nil
	if _, err := capped.RequestWith(context.Background(), cl); err != nil {
		t.Fatal(err)
	}

	first := kmsg.NewPtrShareFetchRequest()
	first.GroupID, first.MemberID, first.MaxRecords = kmsg.StringPtr(group), &memberID, 500
	first.MinBytes, first.MaxWaitMillis = 1<<20, 100
	first.Topics = []kmsg.ShareFetchRequestTopic{{TopicID: topicID, Partitions: []kmsg.ShareFetchRequestTopicPartition{{PartitionMaxBytes: 1 << 20}}}}
	begin = time.Now()
	fresp, err := first.RequestWith(context.Background(), cl)
	if err != nil {
		t.Fatal(err)
	}
	if took := time.Since(begin); took < 100*time.Millisecond || len(fresp.Topics) != 1 || len(fresp.Topics[0].Partitions[0].AcquiredRecords) != 1 {
		t.Fatalf("fetch short of MinBytes: took %v, got %+v; want the one record after MaxWait", took, fresp.Topics)
	}

	// Another member acks the record we hold. The ack fails, and with
	// nothing to acquire, the fetch waits MaxWait.
	other := "other-member"
	rawShareFetch(t, cl, group, other, topicID, 0)
	req := kmsg.NewPtrShareFetchRequest()
	req.GroupID = kmsg.StringPtr(group)
	req.MemberID = &other
	req.ShareSessionEpoch = 1
	req.MaxWaitMillis = 100
	req.MaxRecords = 500
	rt := kmsg.NewShareFetchRequestTopic()
	rt.TopicID = topicID
	rp := kmsg.NewShareFetchRequestTopicPartition()
	rp.PartitionMaxBytes = 1 << 20
	ab := kmsg.NewShareFetchRequestTopicPartitionAcknowledgementBatch()
	ab.AcknowledgeTypes = []int8{1} // Accept offset 0
	rp.AcknowledgementBatches = append(rp.AcknowledgementBatches, ab)
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)

	start := time.Now()
	resp, err := req.RequestWith(context.Background(), cl)
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(start) < 100*time.Millisecond {
		t.Fatal("the ShareFetch answered without waiting")
	}
	var answered bool
	for _, rt := range resp.Topics {
		for _, rp := range rt.Partitions {
			answered = true
			if rp.AcknowledgeErrorCode != kerr.InvalidRecordState.Code {
				t.Errorf("ack error %v, wanted INVALID_RECORD_STATE", kerr.ErrorForCode(rp.AcknowledgeErrorCode))
			}
		}
	}
	if !answered {
		t.Error("the ShareFetch did not answer the acked partition")
	}

	// fetch sends a member's next fetch from a goroutine and returns once
	// we have the request, which we park before we handle any later
	// request. The channel gets the response, or nil once ctx is done.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	fetches := c.Fault(Fault{Keys: []kmsg.Key{kmsg.ShareFetch}, Observe: true, Count: -1})
	fetch := func(cl *kgo.Client, member string, epoch, wait int32, topics ...kmsg.ShareFetchRequestTopic) <-chan *kmsg.ShareFetchResponse {
		req := kmsg.NewPtrShareFetchRequest()
		req.GroupID = kmsg.StringPtr(group)
		req.MemberID = &member
		req.ShareSessionEpoch = epoch
		req.MaxWaitMillis = wait
		req.MaxRecords = 500
		req.Topics = topics
		hits := fetches.Hits()
		ch := make(chan *kmsg.ShareFetchResponse, 1)
		go func() {
			resp, _ := req.RequestWith(ctx, cl)
			ch <- resp
		}()
		if err := fetches.Wait(ctx, hits+1); err != nil {
			t.Fatal("the fetch never reached us")
		}
		return ch
	}
	cl2 := newPlainClient(t, c)
	// sleep adds a control that sleeps the member's fetch until fn returns,
	// once the fetch next arrives or wakes.
	sleep := func(member string, fn func()) {
		c.ControlKey(int16(kmsg.ShareFetch), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
			if *kreq.(*kmsg.ShareFetchRequest).MemberID == member {
				c.DropControl()
				c.SleepControl(fn)
			}
			return nil, nil, false
		})
	}

	// We accept the record while the other member waits: the accept wakes
	// its fetch, which still has nothing to acquire.
	start = time.Now()
	waiting := fetch(cl, other, 2, 300)
	if code := rawShareAck(t, cl2, group, memberID, topicID, 1, 0, 0, 1); code != 0 {
		t.Fatalf("accept: %v", kerr.ErrorForCode(code))
	}
	<-waiting
	if took := time.Since(start); took < 300*time.Millisecond {
		t.Errorf("a wake that freed nothing ended the wait after %v", took)
	}

	// A member's fetch fails to ack a record that the member never acquired,
	// and waits. A fetch on another connection moves the session's epoch
	// from 4 to 5 and adds a topic. We produce a record to each topic, and
	// the record in the first topic wakes the waiting fetch.
	bad := &rt.Partitions[0].AcknowledgementBatches[0]
	bad.FirstOffset, bad.LastOffset = 1, 1
	waiting = fetch(cl, other, 3, 5000, rt)
	addedID := c.TopicInfo(added).TopicID
	rawShareFetch(t, cl2, group, other, addedID, 4)
	produceSync(t, cl2, &kgo.Record{Topic: added, Value: []byte("v")}, &kgo.Record{Topic: topic, Value: []byte("v")})
	if resp = <-waiting; resp == nil || resp.ErrorCode != kerr.InvalidShareSessionEpoch.Code || len(resp.Topics) != 1 || resp.Topics[0].Partitions[0].AcknowledgeErrorCode != kerr.InvalidRecordState.Code {
		t.Errorf("after another request used the session: got %+v, want INVALID_SHARE_SESSION_EPOCH and the ack's INVALID_RECORD_STATE", resp)
	}
	for _, id := range [][16]byte{topicID, addedID} {
		if _, n := rawShareFetch(t, cl2, group, "after", id, 0); n != 1 {
			t.Errorf("acquired %d records after the failed fetch, want 1: the failed fetch acquires nothing", n)
		}
	}

	// A fetch opens a session and waits, and a fetch on another connection
	// uses the session. Kafka does not check the epoch of the first fetch.
	waiting = fetch(cl, "opens", 0, 5000, first.Topics[0])
	rawShareFetch(t, cl2, group, "opens", addedID, 1)
	last := &kgo.Record{Topic: topic, Value: []byte("v")}
	produceSync(t, cl2, last)
	if resp = <-waiting; resp == nil || resp.ErrorCode != 0 || len(resp.Topics) != 0 {
		t.Errorf("after another request used the session that the fetch opened: got %+v, want no error and no records", resp)
	}
	if _, n := rawShareFetch(t, cl2, group, "after opens", topicID, 0); n != 1 {
		t.Errorf("acquired %d records after the fetch that opened the session, want 1: that fetch acquires nothing", n)
	}

	// A member's connection drops while the member's fetch waits, and we
	// release the record that the member acquired. If a control instead
	// sleeps the member's first fetch past the drop, the fetch acquires
	// nothing.
	for deliveryCount, member := range map[int16]string{1: "sleeps", 2: "waits"} {
		produceSync(t, cl2, &kgo.Record{Topic: topic, Value: []byte("v")})
		dropped := newPlainClient(t, c)
		if member == "waits" {
			if _, n := rawShareFetch(t, dropped, group, member, topicID, 0); n != 1 {
				t.Fatalf("acquired %d records, want 1", n)
			}
			fetch(dropped, member, 1, 60000)
			dropped.Close()
		} else {
			sleep(member, func() {
				dropped.Close()
				time.Sleep(100 * time.Millisecond)
			})
			fetch(dropped, member, 0, 0, first.Topics[0])
		}
		resp, n := rawShareFetch(t, cl2, group, "next", topicID, 0)
		if n == 0 { // not released yet
			resp = <-fetch(cl2, "next", 1, 60000) // past ctx: only the release can wake it
		}
		if resp == nil || len(resp.Topics) != 1 || len(resp.Topics[0].Partitions[0].AcquiredRecords) != 1 || resp.Topics[0].Partitions[0].AcquiredRecords[0].DeliveryCount != deliveryCount {
			t.Errorf("connection dropped while the fetch %s: got %+v, want the record at delivery count %d", member, resp, deliveryCount)
		}
	}

	// A member acquires a record, sends a fetch that accepts the record,
	// and drops its connection. We are busy until the fetch and the drop
	// are both queued, and still handle the fetch first.
	last = &kgo.Record{Topic: topic, Value: []byte("v")}
	produceSync(t, cl2, last)
	queued := newPlainClient(t, c, kgo.DisableClientMetrics()) // metrics open a second connection
	rawShareFetch(t, queued, group, "queued", topicID, 0)
	req.MemberID, req.MaxWaitMillis = kmsg.StringPtr("queued"), 0
	bad.FirstOffset, bad.LastOffset = last.Offset, last.Offset
	c.admin(func() {
		go req.RequestWith(ctx, queued)
		for _, n := range []int{1, 2} { // the fetch, then the drop
			for len(c.reqCh) < n && ctx.Err() == nil {
				time.Sleep(time.Millisecond)
			}
			queued.Close()
		}
	})
	if _, n := rawShareFetch(t, cl2, group, "next", topicID, 0); n != 0 || ctx.Err() != nil {
		t.Errorf("acquired %d records after the accept and the drop, want none (ctx error %v)", n, ctx.Err())
	}

	// While a member's fetch waits, a new connection replaces the member's
	// session. The record goes to the new session.
	rawShareFetch(t, cl2, group, "next", topicID, 0)
	waiting = fetch(cl2, "next", 1, 5000)
	rawShareFetch(t, cl, group, "next", topicID, 0)
	produceSync(t, cl, &kgo.Record{Topic: topic, Value: []byte("v")})
	if resp = <-waiting; resp == nil || resp.ErrorCode != 0 || len(resp.Topics) != 0 {
		t.Errorf("after a new session replaced the fetch's session: got %+v, want no error and no records", resp)
	}
	if _, n := rawShareFetch(t, cl, group, "next", topicID, 1); n != 1 {
		t.Errorf("the new session acquired %d records, want 1", n)
	}

	// A control sleeps the member's next fetch once the fetch wakes.
	waiting = fetch(cl, "next", 2, 5000)
	sleep("next", func() {})
	produceSync(t, cl, &kgo.Record{Topic: topic, Value: []byte("v")})
	if resp = <-waiting; resp == nil || resp.ErrorCode != 0 || len(resp.Topics) != 1 || len(resp.Topics[0].Partitions[0].AcquiredRecords) != 1 {
		t.Errorf("after a control slept the fetch: got %+v, want the record", resp)
	}

	// Deleting the topic leaves the fetch waiting out MaxWait, and it
	// answers nothing for the deleted partition.
	start = time.Now()
	waiting = fetch(cl, other, 5, 300)
	del := kmsg.NewPtrDeleteTopicsRequest()
	dt := kmsg.NewDeleteTopicsRequestTopic()
	dt.Topic = kmsg.StringPtr(topic)
	del.Topics = append(del.Topics, dt)
	if resp, err := del.RequestWith(ctx, cl2); err != nil || resp.Topics[0].ErrorCode != 0 {
		t.Fatalf("delete topic: %v %+v", err, resp)
	}
	resp = <-waiting
	if resp == nil {
		t.Fatal("the fetch never ended")
	}
	if took := time.Since(start); took < 300*time.Millisecond || len(resp.Topics) != 0 {
		t.Errorf("after the delete: took %v and got %+v, want the 300ms MaxWait and no partitions", took, resp.Topics)
	}
}

// TestShareGroupLeaderMoveInFlightAcks is the TestShareGroupCurrentLeaderMove
// complement: records are consumed from the original leader and acked
// AFTER the move (not before). This exercises the PR review finding
// #2 signal path -- whether the acks complete via the old source
// (drained before the migration) or via the new source (drained
// after, potentially reported as stale), they must eventually flow
// through the callback so FlushAcks unblocks. A broken
// addShareCursor pendingAcks check would leave the acks rotting on
// the migrated cursor and FlushAcks would time out.
func TestShareGroupLeaderMoveInFlightAcks(t *testing.T) {
	t.Parallel()

	const topic = "share-inflight-move"
	const group = "share-test-inflight-move"
	const total = 5

	c := newCluster(t,
		NumBrokers(2),
		SeedTopics(1, topic),
		BrokerConfigs(map[string]string{
			"group.share.heartbeat.interval.ms": "100",
		}),
	)

	origLeader := c.LeaderFor(topic, 0)
	newLeader := int32(1)
	if origLeader == 1 {
		newLeader = 0
	}

	prodCl := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
	c.SetGroupConfigs(group, map[string]string{"share.auto.offset.reset": "earliest"})
	for i := range total {
		if err := prodCl.ProduceSync(context.Background(), &kgo.Record{Value: []byte(strconv.Itoa(i))}).FirstErr(); err != nil {
			t.Fatalf("produce: %v", err)
		}
	}

	var acks shareAckCollector

	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ShareGroup(group),
		kgo.FetchMaxWait(200*time.Millisecond),
		acks.opt(),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Phase 1: poll every record and hold them WITHOUT acking.
	var held []*kgo.Record
	for len(held) < total && ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		held = append(held, fetches.Records()...)
	}
	if len(held) < total {
		t.Fatalf("phase 1: expected %d records, got %d", total, len(held))
	}

	// Phase 2: move the partition BEFORE acking. The client's next
	// ShareFetch will get NOT_LEADER from the old leader and migrate
	// the cursor through kip951move and migrateShareCursorTo.
	if err := c.MoveTopicPartition(topic, 0, newLeader); err != nil {
		t.Fatalf("move: %v", err)
	}

	// Phase 3: ack the held records AFTER the move. Depending on
	// timing, these land on the cursor either before the migration
	// (drained via old source, acks reach broker normally) or after
	// (drained via new source, filterStaleEntries drops them with a
	// stale-ack error via the callback). Either path must complete
	// for FlushAcks to return -- which is exactly the addShareCursor
	// pending-signal invariant.
	for _, r := range held {
		r.Ack(kgo.AckAccept)
	}

	// Phase 4: FlushAcks must return within its context. A broken
	// addShareCursor pending-signal would leave the migrated cursor's
	// acks undrained forever, making FlushAcks block.
	flushCtx, flushCancel := context.WithTimeout(ctx, 5*time.Second)
	if err := cl.FlushAcks(flushCtx); err != nil {
		t.Fatalf("FlushAcks after in-flight leader move hung or errored: %v (this is the addShareCursor pending-signal invariant -- a broken signal path strands the acks on the migrated cursor)", err)
	}
	flushCancel()

	// Phase 5: the callback must have reported per-partition results
	// for partition 0 (whether Err=nil via old-source drain or
	// Err!=nil via stale-ack drain on the new source). Zero results
	// means the acks never reached any drain, which is the
	// stranded-on-migration failure mode.
	cbResults := acks.snapshot()
	var p0 int
	for _, r := range cbResults {
		if r.Topic == topic && r.Partition == 0 {
			p0++
		}
	}
	if p0 == 0 {
		t.Errorf("callback never fired for partition 0 after in-flight ack+move; acks may have stranded on the migrated cursor. Results: %+v", cbResults)
	}
}

// TestShareGroupPerGroupConfig verifies that a share config set on the group
// overrides the broker's group.share.* default.
func TestShareGroupPerGroupConfig(t *testing.T) {
	t.Parallel()

	const topic = "share-group-cfg"
	const group = "share-group-cfg-g"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	produceShareN(t, c, topic, group, 1)
	c.SetGroupConfigs(group, map[string]string{"share.record.lock.duration.ms": "12345"})

	cl := newPlainClient(t, c)
	memberID, topicID := joinShareGroupRaw(t, cl, group, topic)
	resp, _ := rawShareFetch(t, cl, group, memberID, topicID, 0)
	if resp.AcquisitionLockTimeoutMillis != 12345 {
		t.Errorf("AcquisitionLockTimeoutMillis = %d, want 12345", resp.AcquisitionLockTimeoutMillis)
	}
}

// TestShareGroupBatchOptimizedAcquiresWholeBatch verifies that in
// batch-optimized mode, acquisition reaching MaxRecords continues to the end
// of the log batch, as Kafka does.
func TestShareGroupBatchOptimizedAcquiresWholeBatch(t *testing.T) {
	t.Parallel()

	const topic = "share-batch-opt"
	const group = "share-batch-opt-g"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	c.SetGroupConfigs(group, map[string]string{"share.auto.offset.reset": "earliest"})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	producer := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
	var rs []*kgo.Record
	for i := range 10 {
		rs = append(rs, kgo.StringRecord(strconv.Itoa(i)))
	}
	if err := producer.ProduceSync(ctx, rs...).FirstErr(); err != nil { // one produce, one batch
		t.Fatal(err)
	}

	cl := newShareConsumer(t, c, topic, group, kgo.ShareMaxRecords(3))
	var got []*kgo.Record
	for len(got) == 0 && ctx.Err() == nil {
		got = cl.PollFetches(ctx).Records()
	}
	if len(got) != 10 {
		t.Errorf("first poll got %d records, want the whole 10-record batch", len(got))
	}
}

// TestShareFetchAcquiredRanges verifies which records one ShareFetch
// acquires from three log batches, 0-2, 3-5, and 6-8, as Kafka does.
func TestShareFetchAcquiredRanges(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		limit    string // share.delivery.count.limit, if set
		releases int    // fetch and release every record this many times first
		req      func(*kmsg.ShareFetchRequest)
		wantErr  int16
		want     [][2]int64
	}{
		// The first split point at least 4 past 0 is the batch at 6.
		{name: "batch size splits on batch boundaries", req: func(r *kmsg.ShareFetchRequest) { r.BatchSize = 4 }, want: [][2]int64{{0, 5}, {6, 8}}},
		{name: "zero records", req: func(r *kmsg.ShareFetchRequest) { r.MaxRecords = 0 }},
		{name: "negative records", req: func(r *kmsg.ShareFetchRequest) { r.MaxRecords = -1 }, wantErr: kerr.InvalidRequest.Code},
		{name: "zero bytes", req: func(r *kmsg.ShareFetchRequest) { r.MaxBytes = 0 }},
		// The first batch goes out even though it alone is larger.
		{name: "bytes stop at a batch", req: func(r *kmsg.ShareFetchRequest) { r.MaxBytes = 1 }, want: [][2]int64{{0, 2}}},
		{name: "last try goes alone", limit: "3", releases: 2, want: [][2]int64{{0, 0}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const topic = "share-ranges"
			const group = "share-ranges-g"
			c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
			configs := map[string]string{"share.auto.offset.reset": "earliest"}
			if tc.limit != "" {
				configs["share.delivery.count.limit"] = tc.limit
			}
			c.SetGroupConfigs(group, configs)

			cl := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
			for range 3 {
				if err := cl.ProduceSync(context.Background(), kgo.StringRecord("a"), kgo.StringRecord("b"), kgo.StringRecord("c")).FirstErr(); err != nil {
					t.Fatal(err)
				}
			}

			memberID, topicID := joinShareGroupRaw(t, cl, group, topic)
			var epoch int32
			for range tc.releases {
				if _, n := rawShareFetch(t, cl, group, memberID, topicID, epoch); n != 9 {
					t.Fatalf("acquired %d, want 9", n)
				}
				if code := rawShareAck(t, cl, group, memberID, topicID, epoch+1, 0, 8, int8(kgo.AckRelease)); code != 0 {
					t.Fatalf("release: %v", kerr.ErrorForCode(code))
				}
				epoch += 2
			}

			req := kmsg.NewPtrShareFetchRequest()
			req.GroupID = kmsg.StringPtr(group)
			req.MemberID = &memberID
			req.ShareSessionEpoch = epoch
			req.MaxRecords = 9
			rt := kmsg.NewShareFetchRequestTopic()
			rt.TopicID = topicID
			rp := kmsg.NewShareFetchRequestTopicPartition()
			rp.PartitionMaxBytes = 1 << 20
			rt.Partitions = append(rt.Partitions, rp)
			req.Topics = append(req.Topics, rt)
			if tc.req != nil {
				tc.req(req)
			}
			resp, err := req.RequestWith(context.Background(), cl)
			if err != nil {
				t.Fatal(err)
			}
			if resp.ErrorCode != tc.wantErr {
				t.Fatalf("error %v, want %v", kerr.ErrorForCode(resp.ErrorCode), kerr.ErrorForCode(tc.wantErr))
			}
			var got [][2]int64
			for _, rt := range resp.Topics {
				for _, rp := range rt.Partitions {
					for _, ar := range rp.AcquiredRecords {
						got = append(got, [2]int64{ar.FirstOffset, ar.LastOffset})
					}
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("acquired ranges %v, want %v", got, tc.want)
			}
		})
	}
}

// TestShareGroupStartOffset verifies where a share partition starts, as in
// Kafka. The group's member joins after two records are produced, and
// share.auto.offset.reset is latest. Describing every offset right after the
// join lists the partition with the start offset it has so far, -1 for none.
// A row can also acknowledge offsets below the start offset after its fetch.
func TestShareGroupStartOffset(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		deleteTo  int64 // DeleteRecords up to this offset first, if positive
		alter     *int64
		addPart   bool // add partition 1 after the join, produce one record to it, and fetch it
		described int64
		want      [][2]int64
		ackTo     int64 // after the fetch, acknowledge offsets 0 through ackTo, if positive
	}{
		// Altering to -1 leaves the partition without a start offset.
		{name: "altered to -1", alter: new(int64(-1)), described: -1},
		// A start offset below the log start moves up to it at the
		// first fetch.
		{name: "altered below log start", deleteTo: 1, alter: new(int64(0)), described: 0, want: [][2]int64{{1, 1}}},
		{name: "never set", described: -1},
		// A new partition of a topic the group knows starts at 0, so
		// a record produced to it before its first fetch is kept.
		{name: "new partition of a known topic", addPart: true, described: -1, want: [][2]int64{{0, 0}}},
		// An ack loop that stepped over every offset below the start
		// offset would spin run() here for decades.
		{name: "ack below a far start offset", alter: new(int64(1 << 62)), described: 1 << 62, ackTo: 1<<62 - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const topic = "share-start"
			const group = "share-start-g"
			c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			producer := newPlainClient(t, c, kgo.DefaultProduceTopic(topic), kgo.RecordPartitioner(kgo.ManualPartitioner()))
			if err := producer.ProduceSync(ctx, kgo.StringRecord("old"), kgo.StringRecord("old")).FirstErr(); err != nil {
				t.Fatal(err)
			}
			if tc.deleteTo > 0 {
				if err := c.DeleteRecords(topic, 0, tc.deleteTo); err != nil {
					t.Fatal(err)
				}
			}
			if tc.alter != nil {
				req := kmsg.NewPtrAlterShareGroupOffsetsRequest()
				req.GroupID = group
				rt := kmsg.NewAlterShareGroupOffsetsRequestTopic()
				rt.Topic = topic
				rp := kmsg.NewAlterShareGroupOffsetsRequestTopicPartition()
				rp.StartOffset = *tc.alter
				rt.Partitions = append(rt.Partitions, rp)
				req.Topics = append(req.Topics, rt)
				resp, err := req.RequestWith(ctx, producer)
				if err == nil {
					err = kerr.ErrorForCode(resp.ErrorCode)
				}
				if err == nil {
					err = kerr.ErrorForCode(resp.Topics[0].Partitions[0].ErrorCode)
				}
				if err != nil {
					t.Fatal(err)
				}
			}

			cl := newPlainClient(t, c)
			memberID, topicID := joinShareGroupRaw(t, cl, group, topic)

			dreq := kmsg.NewPtrDescribeShareGroupOffsetsRequest()
			drg := kmsg.NewDescribeShareGroupOffsetsRequestGroup()
			drg.GroupID = group
			dreq.Groups = append(dreq.Groups, drg)
			dresp, err := dreq.RequestWith(ctx, cl)
			if err != nil {
				t.Fatal(err)
			}
			if g := dresp.Groups[0]; len(g.Topics) != 1 || len(g.Topics[0].Partitions) != 1 || g.Topics[0].Partitions[0].StartOffset != tc.described {
				t.Errorf("describe-all listed %+v, want partition 0 at %d", g.Topics, tc.described)
			}

			fetchPart := int32(0)
			if tc.addPart {
				fetchPart = 1
				cp := kmsg.NewPtrCreatePartitionsRequest()
				ct := kmsg.NewCreatePartitionsRequestTopic()
				ct.Topic, ct.Count = topic, 2
				cp.Topics = append(cp.Topics, ct)
				if resp, err := cp.RequestWith(ctx, cl); err != nil || resp.Topics[0].ErrorCode != 0 {
					t.Fatalf("create partitions: %v %+v", err, resp)
				}
				producer := newPlainClient(t, c, kgo.DefaultProduceTopic(topic), kgo.RecordPartitioner(kgo.ManualPartitioner()))
				if err := producer.ProduceSync(ctx, &kgo.Record{Partition: 1, Value: []byte("new")}).FirstErr(); err != nil {
					t.Fatal(err)
				}
			}

			req := kmsg.NewPtrShareFetchRequest()
			req.GroupID = kmsg.StringPtr(group)
			req.MemberID = &memberID
			req.MaxRecords = 500
			rt := kmsg.NewShareFetchRequestTopic()
			rt.TopicID = topicID
			rp := kmsg.NewShareFetchRequestTopicPartition()
			rp.Partition = fetchPart
			rt.Partitions = append(rt.Partitions, rp)
			req.Topics = append(req.Topics, rt)
			resp, err := req.RequestWith(ctx, cl)
			if err != nil {
				t.Fatal(err)
			}
			var got [][2]int64
			for _, rt := range resp.Topics {
				for _, rp := range rt.Partitions {
					if len(rp.AcquiredRecords) > 0 && len(rp.Records) == 0 {
						t.Errorf("partition %d acquired %v with no records", rp.Partition, rp.AcquiredRecords)
					}
					for _, ar := range rp.AcquiredRecords {
						got = append(got, [2]int64{ar.FirstOffset, ar.LastOffset})
					}
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("acquired %v, want %v", got, tc.want)
			}
			if tc.ackTo > 0 {
				if code := rawShareAck(t, cl, group, memberID, topicID, 1, 0, tc.ackTo, int8(kgo.AckAccept)); code != 0 {
					t.Errorf("ack: %v", kerr.ErrorForCode(code))
				}
			}
		})
	}
}

// TestShareGroupLeaderMoveDropsAcquisitions verifies that a partition's new
// leader does not know the old leader's acquisitions, as in Kafka: records
// acquired before the move are available again at their prior delivery count.
// If a connection to the old leader drops after the move, records acquired
// from the new leader stay acquired.
func TestShareGroupLeaderMoveDropsAcquisitions(t *testing.T) {
	t.Parallel()

	const topic = "share-move-drop"
	const group = "share-move-drop-g"
	c := newCluster(t, NumBrokers(2), SeedTopics(1, topic))
	produceShareN(t, c, topic, group, 2)

	// A acquires both records. Strict mode fetches only while A polls, so
	// A sends no fetch after its last poll that could re-acquire them on
	// the new leader.
	a := newShareConsumer(t, c, topic, group, kgo.ShareMaxRecords(10), kgo.ShareMaxRecordsStrict())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for n := 0; n < 2 && ctx.Err() == nil; {
		n += len(a.PollFetches(ctx).Records())
	}

	if err := c.MoveTopicPartition(topic, 0, 1-c.LeaderFor(topic, 0)); err != nil {
		t.Fatal(err)
	}

	b := newShareConsumer(t, c, topic, group)
	var got int
	for got < 2 && ctx.Err() == nil {
		for _, r := range b.PollFetches(ctx).Records() {
			got++
			if dc := r.DeliveryCount(); dc != 1 {
				t.Errorf("offset %d delivery count %d, want 1", r.Offset, dc)
			}
		}
	}
	if got != 2 {
		t.Fatalf("B got %d records after the move, want 2", got)
	}

	// A member has a session with the old leader, and acquires both records
	// from the new leader. The connection to the old leader then drops,
	// which does not release the records.
	const group2 = group + "2"
	produceShareN(t, c, topic, group2, 0)
	cl, cl2 := newPlainClient(t, c), newPlainClient(t, c)
	member, topicID := joinShareGroupRaw(t, cl2, group2, topic)
	old := c.LeaderFor(topic, 0)
	rawShareFetch(t, cl.Broker(int(old)), group2, member, topicID, 0)
	if err := c.MoveTopicPartition(topic, 0, 1-old); err != nil {
		t.Fatal(err)
	}
	if _, n := rawShareFetch(t, cl2.Broker(int(1-old)), group2, member, topicID, 0); n != 2 {
		t.Fatalf("acquired %d records from the new leader, want 2", n)
	}
	cl.Close()
	waitFor(t, 10*time.Second, "the drop never ended the session with the old leader", func() (ended bool) {
		c.admin(func() { ended = c.shareGroups.sessions[shareSessionKey{group2, member, old}] == nil })
		return ended
	})
	if code := rawShareAck(t, cl2.Broker(int(1-old)), group2, member, topicID, 1, 0, 1, int8(kgo.AckAccept)); code != 0 {
		t.Errorf("ack after the connection to the old leader dropped: %v", kerr.ErrorForCode(code))
	}
}

// TestShareGroupPrunedRecords verifies that released share records whose
// data is gone are not acquired again and do not hold the start offset back,
// as in Kafka. The topic has four records, each in its own batch, keyed a, b,
// b, and c.
func TestShareGroupPrunedRecords(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		policy  string
		acks    []int8 // per offset
		prune   func(t *testing.T, c *Cluster, cl *kgo.Client, topic string)
		want    [][2]int64
		wantSPO int64
	}{
		{
			name:   "delete records",
			policy: "delete",
			acks:   []int8{int8(kgo.AckRelease), int8(kgo.AckRelease), int8(kgo.AckRelease), int8(kgo.AckRelease)},
			prune: func(t *testing.T, c *Cluster, _ *kgo.Client, topic string) {
				if err := c.DeleteRecords(topic, 0, 2); err != nil {
					t.Fatal(err)
				}
			},
			want:    [][2]int64{{2, 3}},
			wantSPO: 2,
		},
		{
			// Compaction drops the batch of the released record at 1.
			name:    "compaction",
			policy:  "compact",
			acks:    []int8{int8(kgo.AckAccept), int8(kgo.AckRelease), int8(kgo.AckAccept), int8(kgo.AckAccept)},
			prune:   func(_ *testing.T, c *Cluster, _ *kgo.Client, _ string) { c.Compact() },
			wantSPO: 4,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const topic = "share-pruned"
			const group = "share-pruned-g"
			c := newCluster(t, NumBrokers(1))
			if err := c.CreateTopic(topic, 1, map[string]string{"cleanup.policy": tc.policy}); err != nil {
				t.Fatal(err)
			}
			c.SetGroupConfigs(group, map[string]string{"share.auto.offset.reset": "earliest"})
			cl := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
			for _, k := range []string{"a", "b", "b", "c"} {
				produceSync(t, cl, &kgo.Record{Key: []byte(k)})
			}

			memberID, topicID := joinShareGroupRaw(t, cl, group, topic)
			if _, n := rawShareFetch(t, cl, group, memberID, topicID, 0); n != 4 {
				t.Fatalf("acquired %d, want 4", n)
			}
			if code := rawShareAck(t, cl, group, memberID, topicID, 1, 0, 3, tc.acks...); code != 0 {
				t.Fatalf("ack: %v", kerr.ErrorForCode(code))
			}
			tc.prune(t, c, cl, topic)

			resp, _ := rawShareFetch(t, cl, group, memberID, topicID, 2)
			var got [][2]int64
			for _, rt := range resp.Topics {
				for _, rp := range rt.Partitions {
					for _, ar := range rp.AcquiredRecords {
						got = append(got, [2]int64{ar.FirstOffset, ar.LastOffset})
					}
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("acquired %v, want %v", got, tc.want)
			}
			if spo := describeShareOffsets(t, cl, group, topic).Groups[0].Topics[0].Partitions[0].StartOffset; spo != tc.wantSPO {
				t.Errorf("start offset %d, want %d", spo, tc.wantSPO)
			}
		})
	}
}

// TestShareGroupConfigValidation verifies that IncrementalAlterConfigs
// rejects group config values Kafka rejects.
func TestShareGroupConfigValidation(t *testing.T) {
	t.Parallel()

	c := newCluster(t, NumBrokers(1))
	cl := newPlainClient(t, c)
	for _, tc := range []struct {
		name, value string
		ok          bool
	}{
		{"share.record.lock.duration.ms", "15000", true},
		{"share.record.lock.duration.ms", "14999", false},
		{"share.record.lock.duration.ms", "60001", false},
		{"share.delivery.count.limit", "1", false},
		{"share.delivery.count.limit", "x", false},
		{"share.renew.acknowledge.enable", "FALSE", true},
		{"share.renew.acknowledge.enable", "no", false},
		{"share.isolation.level", "read_committed", true},
		{"share.isolation.level", "READ_COMMITTED", false},
		{"share.auto.offset.reset", "earliest", true},
		{"share.auto.offset.reset", "none", false},
	} {
		req := kmsg.NewPtrIncrementalAlterConfigsRequest()
		rr := kmsg.NewIncrementalAlterConfigsRequestResource()
		rr.ResourceType = kmsg.ConfigResourceTypeGroupConfig
		rr.ResourceName = "share-cfg-g"
		rc := kmsg.NewIncrementalAlterConfigsRequestResourceConfig()
		rc.Name, rc.Value = tc.name, kmsg.StringPtr(tc.value)
		rr.Configs = append(rr.Configs, rc)
		req.Resources = append(req.Resources, rr)
		resp, err := req.RequestWith(context.Background(), cl)
		if err != nil {
			t.Fatal(err)
		}
		if got := resp.Resources[0].ErrorCode == 0; got != tc.ok {
			t.Errorf("%s=%s: accepted %v, want %v", tc.name, tc.value, got, tc.ok)
		}
	}
}

// TestShareGroupRenewKeepsSessionConn verifies that renewing held records
// keeps the connection that holds the share session active: the broker
// releases a member's records when that connection closes.
func TestShareGroupRenewKeepsSessionConn(t *testing.T) {
	t.Parallel()

	const topic = "share-renew-conn"
	const group = "share-renew-conn-g"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	produceShareN(t, c, topic, group, 2)

	var acks shareAckCollector
	cl := newShareConsumer(t, c, topic, group,
		kgo.ConnIdleTimeout(time.Second),
		kgo.ShareMaxRecords(1),
		kgo.ShareMaxRecordsStrict(), // strict mode fetches only while polling, so no ShareFetch runs
		acks.opt(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var rs []*kgo.Record
	for len(rs) == 0 && ctx.Err() == nil {
		rs = cl.PollFetches(ctx).Records()
	}

	// Renew within ConnIdleTimeout for longer than it, then accept on
	// the next poll's ShareFetch.
	for range 6 {
		time.Sleep(500 * time.Millisecond)
		rs[0].Ack(kgo.AckRenew)
		if err := cl.FlushAcks(ctx); err != nil {
			t.Fatal(err)
		}
	}
	rs[0].Ack(kgo.AckAccept)
	for n := 0; n == 0 && ctx.Err() == nil; {
		n = len(cl.PollFetches(ctx).Records())
	}
	if err := cl.FlushAcks(ctx); err != nil {
		t.Fatal(err)
	}
	for _, r := range acks.snapshot() {
		if r.Err != nil {
			t.Errorf("ack %s/%d: %v", r.Topic, r.Partition, r.Err)
		}
	}
}

// TestShareGroupFetchMaxWaitBeyondOverhead verifies that a ShareFetch parked
// for longer than RequestTimeoutOverhead does not time out its connection,
// which would end the share session and release the records we hold.
func TestShareGroupFetchMaxWaitBeyondOverhead(t *testing.T) {
	t.Parallel()

	const topic = "share-maxwait"
	const group = "share-maxwait-g"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	produceShareN(t, c, topic, group, 1)

	var acks shareAckCollector
	cl := newShareConsumer(t, c, topic, group,
		kgo.FetchMaxWait(3*time.Second),
		kgo.RequestTimeoutOverhead(time.Second),
		acks.opt(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var rs []*kgo.Record
	for len(rs) == 0 && ctx.Err() == nil {
		rs = cl.PollFetches(ctx).Records()
	}

	// The next ShareFetch parks for 3s with nothing to fetch.
	time.Sleep(2500 * time.Millisecond)
	rs[0].Ack(kgo.AckAccept)
	if err := cl.FlushAcks(ctx); err != nil {
		t.Fatal(err)
	}
	for _, r := range acks.snapshot() {
		if r.Err != nil {
			t.Errorf("ack %s/%d: %v", r.Topic, r.Partition, r.Err)
		}
	}
}

// TestShareGroupPurgeAllTopicsUnsubscribes verifies that purging every
// consumed topic sends an empty subscription. A null list means unchanged
// to the broker, which would keep the member assigned.
func TestShareGroupPurgeAllTopicsUnsubscribes(t *testing.T) {
	t.Parallel()

	const topic = "share-purge-all"
	const group = "share-purge-all-g"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic), BrokerConfigs(map[string]string{
		"group.share.heartbeat.interval.ms": "1000", // the subscription change goes out on the next heartbeat
	}))
	produceShareN(t, c, topic, group, 1)

	var purged, unsubscribed atomic.Bool
	c.ControlKey(int16(kmsg.ShareGroupHeartbeat), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := kreq.(*kmsg.ShareGroupHeartbeatRequest)
		if purged.Load() && req.SubscribedTopicNames != nil && len(req.SubscribedTopicNames) == 0 {
			unsubscribed.Store(true)
		}
		return nil, nil, false
	})

	cl := newShareConsumer(t, c, topic, group)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for n := 0; n < 1 && ctx.Err() == nil; {
		n += len(cl.PollFetches(ctx).Records())
	}

	purged.Store(true)
	cl.PurgeTopicsFromConsuming(topic)
	waitFor(t, 10*time.Second, "no heartbeat with an empty subscription after purging every topic", unsubscribed.Load)
}

// TestShareGroupPurgeSendsPendingAcks verifies that acks made before a topic
// is purged are still sent rather than failed.
func TestShareGroupPurgeSendsPendingAcks(t *testing.T) {
	t.Parallel()

	const topic = "share-purge-acks"
	const group = "share-purge-acks-g"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	produceShareN(t, c, topic, group, 2)

	var acks shareAckCollector
	cl := newShareConsumer(t, c, topic, group,
		kgo.ShareMaxRecords(1),
		kgo.ShareMaxRecordsStrict(), // strict mode fetches only while polling, so no ShareFetch carries the ack
		acks.opt(),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var rs []*kgo.Record
	for len(rs) == 0 && ctx.Err() == nil {
		rs = cl.PollFetches(ctx).Records()
	}

	rs[0].Ack(kgo.AckAccept)
	cl.PurgeTopicsFromConsuming(topic)
	if err := cl.FlushAcks(ctx); err != nil {
		t.Fatal(err)
	}
	var sawAck bool
	for _, r := range acks.snapshot() {
		sawAck = true
		if r.Err != nil {
			t.Errorf("ack %s/%d: %v", r.Topic, r.Partition, r.Err)
		}
	}
	if !sawAck {
		t.Error("no ack result")
	}
}

// TestShareGroupResumeWakesFetch verifies that resuming a paused partition
// restarts a share source's fetch loop after it exited with nothing to fetch,
// and that a poll waits while every buffered partition is paused.
func TestShareGroupResumeWakesFetch(t *testing.T) {
	t.Parallel()

	const topic = "share-resume"
	const group = "share-resume-g"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	produceShareN(t, c, topic, group, 2)

	var forgets atomic.Int32
	c.ControlKey(int16(kmsg.ShareFetch), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if len(kreq.(*kmsg.ShareFetchRequest).ForgottenTopicsData) > 0 {
			forgets.Add(1)
		}
		return nil, nil, false
	})

	cl := newShareConsumer(t, c, topic, group)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for n := 0; n < 1 && ctx.Err() == nil; {
		n += len(cl.PollRecords(ctx, 1).Records())
	}

	// Pausing the only partition forgets it, after which the source's
	// loop has nothing to do and exits. The sleep only gives the loop time
	// to exit; if it has not, the test passes without covering the bug.
	cl.PauseFetchTopics(topic)
	verifyZeroRecords(t, cl, 200*time.Millisecond) // the second record is buffered and paused
	waitFor(t, 5*time.Second, "partition never forgotten after pause", func() bool { return forgets.Load() > 0 })
	time.Sleep(100 * time.Millisecond)

	produceShareN(t, c, topic, group, 1)
	cl.ResumeFetchTopics(topic)

	rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
	defer rcancel()
	for rctx.Err() == nil {
		if len(cl.PollFetches(rctx).Records()) > 0 {
			return
		}
	}
	t.Fatal("no records after resume")
}

// TestShareGroupMarkAcksNotDelayed verifies that a steady stream of MarkAcks
// calls does not keep postponing the ack flush. Strict mode fetches only
// while polling, so only the ack timer can send these acks.
func TestShareGroupMarkAcksNotDelayed(t *testing.T) {
	t.Parallel()

	const topic = "share-markacks"
	const group = "share-markacks-g"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	produceShareN(t, c, topic, group, 40)

	var acks atomic.Int32
	c.ControlKey(int16(kmsg.ShareAcknowledge), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		acks.Add(1)
		return nil, nil, false
	})

	cl := newShareConsumer(t, c, topic, group, kgo.ShareMaxRecords(20), kgo.ShareMaxRecordsStrict())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var rs []*kgo.Record
	for len(rs) == 0 && ctx.Err() == nil {
		rs = cl.PollFetches(ctx).Records()
	}

	// One MarkAcks every 100ms for 2.5s: the 1s ack timer must fire.
	for _, r := range rs[:min(len(rs), 25)] {
		cl.MarkAcks(kgo.AckAccept, r)
		time.Sleep(100 * time.Millisecond)
		if acks.Load() > 0 {
			return
		}
	}
	t.Fatal("no ShareAcknowledge sent while MarkAcks was called every 100ms")
}

// TestShareGroupFetchAfterTimerWhileBuffered verifies that taking a buffered
// fetch restarts a share source whose loop exited on its ack timer while the
// fetch was buffered.
func TestShareGroupFetchAfterTimerWhileBuffered(t *testing.T) {
	t.Parallel()

	const topic = "share-timer-buffered"
	const group = "share-timer-buffered-g"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	produceShareN(t, c, topic, group, 1)

	var fetches atomic.Int32
	c.ControlKey(int16(kmsg.ShareFetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		fetches.Add(1)
		return nil, nil, false
	})

	cl := newShareConsumer(t, c, topic, group, kgo.ShareMaxRecords(1), kgo.FetchMaxWait(3*time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var rs []*kgo.Record
	for len(rs) == 0 && ctx.Err() == nil {
		rs = cl.PollFetches(ctx).Records()
	}

	// Ack while the next long poll is in flight, then give that poll a
	// record so it is buffered, and let the ack timer fire.
	time.Sleep(300 * time.Millisecond)
	rs[0].Ack(kgo.AckAccept)
	time.Sleep(100 * time.Millisecond)
	produceShareN(t, c, topic, group, 1)
	time.Sleep(1500 * time.Millisecond)

	before := fetches.Load()
	cl.PollFetches(ctx) // takes the buffered fetch
	waitFor(t, 3*time.Second, "no ShareFetch after taking the buffered fetch", func() bool { return fetches.Load() > before })

	// Closing with a fetch buffered and not polled counts the fetch's
	// record as unbuffered.
	produceShareN(t, c, topic, group, 1)
	waitFor(t, 5*time.Second, "the next fetch was not buffered", func() bool { return cl.BufferedFetchRecords() == 1 })
	cl.Close()
	if n := cl.BufferedFetchRecords(); n != 0 {
		t.Errorf("%d records still count as buffered after Close, want 0", n)
	}
}

// TestShareGroupFetchPastDeadline verifies that a share source keeps
// fetching after giving up on a ShareFetch the broker holds past its
// deadline (MaxWait plus 5s).
func TestShareGroupFetchPastDeadline(t *testing.T) {
	t.Parallel()

	const topic = "share-deadline"
	const group = "share-deadline-g"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	produceShareN(t, c, topic, group, 1)

	var trap, slept atomic.Bool
	c.ControlKey(int16(kmsg.ShareFetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if trap.Load() && slept.CompareAndSwap(false, true) {
			c.SleepControl(func() { time.Sleep(6 * time.Second) })
		}
		return nil, nil, false
	})

	cl := newShareConsumer(t, c, topic, group, kgo.FetchMaxWait(100*time.Millisecond))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var rs []*kgo.Record
	for len(rs) == 0 && ctx.Err() == nil {
		rs = cl.PollFetches(ctx).Records()
	}
	// Nothing pending, so no ack wakes the loop after the held fetch.
	rs[0].Ack(kgo.AckAccept)
	if err := cl.FlushAcks(ctx); err != nil {
		t.Fatal(err)
	}

	trap.Store(true)
	waitFor(t, 5*time.Second, "no ShareFetch held", slept.Load)
	produceShareN(t, c, topic, group, 1)
	for ctx.Err() == nil {
		if len(cl.PollFetches(ctx).Records()) > 0 {
			return
		}
	}
	t.Fatal("no records after a ShareFetch past its deadline")
}
