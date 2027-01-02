package kfake

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func fetchPartitionErr(t *testing.T, resp *kmsg.FetchResponse, id [16]byte) error {
	t.Helper()
	if resp.ErrorCode != 0 {
		t.Fatalf("fetch failed: %v", kerr.ErrorForCode(resp.ErrorCode))
	}
	for _, rt := range resp.Topics {
		if rt.TopicID != id {
			continue
		}
		if len(rt.Partitions) != 1 {
			t.Fatalf("topic %x has %d partitions in the response, want 1", id, len(rt.Partitions))
		}
		return kerr.ErrorForCode(rt.Partitions[0].ErrorCode)
	}
	t.Fatalf("topic %x is not in the response: %+v", id, resp.Topics)
	return nil
}

// A partition whose topic ID does not resolve stays in the session under its
// ID: every fetch of the session answers it UNKNOWN_TOPIC_ID, as a real
// broker does, until the client forgets it. If the topic is created later,
// the entry resolves and is served. The unknown ID does not end the wait
// for data on the known partition.
func TestFetchSessionUnknownID(t *testing.T) {
	t.Parallel()
	const topic = "t"
	mfs := newTestMemFS()
	c := newCluster(t, mfs.opt(), NumBrokers(1), SeedTopics(1, topic))
	cl := newPlainClient(t, c)
	ctx := context.Background()

	known := c.TopicInfo(topic).TopicID
	unknown := known
	unknown[0]++

	req := fetchByID(0, 0, 100, known, 0)
	ft := kmsg.NewFetchRequestTopic()
	ft.TopicID = unknown
	fp := kmsg.NewFetchRequestTopicPartition()
	fp.PartitionMaxBytes = 1 << 20
	fp.CurrentLeaderEpoch = -1
	ft.Partitions = append(ft.Partitions, fp)
	req.Topics = append(req.Topics, ft)
	start := time.Now()
	full, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed < 90*time.Millisecond {
		t.Errorf("full fetch answered after %v, want it to wait out its 100ms MaxWait", elapsed)
	}
	if full.SessionID <= 0 {
		t.Fatalf("session not established: err %v", kerr.ErrorForCode(full.ErrorCode))
	}
	if err := fetchPartitionErr(t, full, unknown); err != kerr.UnknownTopicID {
		t.Fatalf("full fetch of the unknown ID got %v, want UNKNOWN_TOPIC_ID", err)
	}

	// An incremental fetch that leaves both entries to the session
	// answers the unknown one again.
	incr, err := fetchByID(full.SessionID, 1, 100, known).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if err := fetchPartitionErr(t, incr, unknown); err != kerr.UnknownTopicID {
		t.Fatalf("incremental fetch got %v for the unknown ID, want UNKNOWN_TOPIC_ID", err)
	}

	// Forgetting the partition removes it.
	forget := fetchByID(full.SessionID, 2, 100, known)
	fft := kmsg.NewFetchRequestForgottenTopic()
	fft.TopicID = unknown
	fft.Partitions = []int32{0}
	forget.ForgottenTopics = append(forget.ForgottenTopics, fft)
	forgot, err := forget.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if forgot.ErrorCode != 0 {
		t.Fatalf("fetch failed: %v", kerr.ErrorForCode(forgot.ErrorCode))
	}
	for _, rt := range forgot.Topics {
		if rt.TopicID == unknown {
			t.Fatalf("the forgotten unknown ID is still answered: %+v", rt)
		}
	}

	// After a clean restart, the session answers the ID of a partition
	// it serves, and takes a new unknown ID.
	c.Close()
	c = newCluster(t, mfs.opt(), NumBrokers(1))
	produceN(t, c, topic, 1)
	incr, err = fetchByID(full.SessionID, 3, 100, unknown, 0).RequestWith(ctx, newPlainClient(t, c))
	if err != nil {
		t.Fatal(err)
	}
	if err := fetchPartitionErr(t, incr, known); err != nil {
		t.Fatalf("restored session: got %v for the known partition", err)
	}
}

// A session entry keeps the name it was added under. Once the topic is
// deleted, the entry reaches the log by name and is answered
// UNKNOWN_TOPIC_OR_PARTITION, whether the session or a re-send by ID
// addresses it, until the client forgets the entry by its ID; only a full
// fetch, which addresses the topic by ID alone, is answered UNKNOWN_TOPIC_ID.
//
// The first fetch parks on the empty partition, and its rerun at MaxWait
// keeps the one session the fetch created.
func TestFetchSessionDeletedTopic(t *testing.T) {
	t.Parallel()
	const topic = "t"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	cl := newPlainClient(t, c)
	ctx := context.Background()

	id := c.TopicInfo(topic).TopicID
	first, err := fetchByID(0, 0, 100, id, 0).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if first.SessionID <= 0 {
		t.Fatalf("session not established: err %v", kerr.ErrorForCode(first.ErrorCode))
	}
	var sessions int
	c.admin(func() { sessions = len(c.fetchSessions.sessions[0]) })
	if sessions != 1 {
		t.Fatalf("got %d fetch sessions after one fetch, want 1", sessions)
	}

	if err := c.DeleteTopic(topic); err != nil {
		t.Fatalf("delete topic: %v", err)
	}

	incr, err := fetchByID(first.SessionID, 1, 100, id).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if err := fetchPartitionErr(t, incr, id); err != kerr.UnknownTopicOrPartition {
		t.Fatalf("incremental fetch of the deleted topic got %v, want UNKNOWN_TOPIC_OR_PARTITION", err)
	}
	resend, err := fetchByID(first.SessionID, 2, 100, id, 0).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if err := fetchPartitionErr(t, resend, id); err != kerr.UnknownTopicOrPartition {
		t.Fatalf("re-sending the deleted topic's ID got %v, want UNKNOWN_TOPIC_OR_PARTITION", err)
	}

	forget := fetchByID(first.SessionID, 3, 100, id)
	fft := kmsg.NewFetchRequestForgottenTopic()
	fft.TopicID = id
	fft.Partitions = []int32{0}
	forget.ForgottenTopics = append(forget.ForgottenTopics, fft)
	for epoch, req := range []*kmsg.FetchRequest{forget, fetchByID(first.SessionID, 4, 100, id)} {
		resp, err := req.RequestWith(ctx, cl)
		if err != nil {
			t.Fatal(err)
		}
		if resp.ErrorCode != 0 {
			t.Fatalf("fetch at epoch %d failed: %v", epoch+3, kerr.ErrorForCode(resp.ErrorCode))
		}
		for _, rt := range resp.Topics {
			if rt.TopicID == id {
				t.Fatalf("fetch at epoch %d still answers the forgotten partition: %+v", epoch+3, rt)
			}
		}
	}

	full, err := fetchByID(0, 0, 100, id, 0).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if err := fetchPartitionErr(t, full, id); err != kerr.UnknownTopicID {
		t.Fatalf("full fetch of the deleted topic's ID got %v, want UNKNOWN_TOPIC_ID", err)
	}
}

// Re-sending a recreated topic's old ID in an incremental fetch matches the
// session's named entry, as on a real broker, which keys session entries by
// ID and keeps the name: the answer stays INCONSISTENT_TOPIC_ID rather than
// becoming UNKNOWN_TOPIC_ID.
func TestFetchSessionRecreatedTopicResend(t *testing.T) {
	t.Parallel()
	const topic = "t"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	cl := newPlainClient(t, c)
	ctx := context.Background()

	oldID := c.TopicInfo(topic).TopicID
	first, err := fetchByID(0, 0, 100, oldID, 0).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if first.SessionID <= 0 {
		t.Fatalf("session not established: err %v", kerr.ErrorForCode(first.ErrorCode))
	}
	recreateTopic(t, c, topic)

	resend, err := fetchByID(first.SessionID, 1, 100, oldID, 0).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if err := fetchPartitionErr(t, resend, oldID); err != kerr.InconsistentTopicID {
		t.Fatalf("re-sending the old ID got %v, want INCONSISTENT_TOPIC_ID", err)
	}
	incr, err := fetchByID(first.SessionID, 2, 100, oldID).RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if err := fetchPartitionErr(t, incr, oldID); err != kerr.InconsistentTopicID {
		t.Fatalf("the session's entry got %v after the re-send, want INCONSISTENT_TOPIC_ID", err)
	}
}

// TestFetchSessionWait verifies that, as in Kafka, an incremental fetch moves
// its session's epoch when the fetch arrives, not when the fetch completes. A
// second fetch at the same epoch fails while the first waits, and a fetch at
// the next epoch makes the first fail. The failed fetch does not put its
// partitions back in the session. A control that sleeps a waiting fetch once
// the fetch wakes does not make the fetch use the session again.
func TestFetchSessionWait(t *testing.T) {
	t.Parallel()
	const topic = "t"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	cl, cl2 := newPlainClient(t, c), newPlainClient(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	id := c.TopicInfo(topic).TopicID
	do := func(cl *kgo.Client, req *kmsg.FetchRequest) *kmsg.FetchResponse {
		resp, err := req.RequestWith(ctx, cl)
		if err != nil {
			t.Errorf("fetch at epoch %d: %v", req.SessionEpoch, err)
			return kmsg.NewPtrFetchResponse()
		}
		return resp
	}
	session := do(cl, fetchByID(0, 0, 0, id, 0)).SessionID

	fetches := c.Fault(Fault{Keys: []kmsg.Key{kmsg.Fetch}, Observe: true, Count: -1})
	wait := func(epoch int32, offset int64) <-chan *kmsg.FetchResponse {
		req := fetchByID(session, epoch, 5000, id, 0)
		req.Topics[0].Partitions[0].FetchOffset = offset
		hits := fetches.Hits()
		ch := make(chan *kmsg.FetchResponse, 1)
		go func() { ch <- do(cl, req) }()
		if err := fetches.Wait(ctx, hits+1); err != nil {
			t.Fatal("the fetch never reached us")
		}
		return ch
	}

	waiting := wait(1, 0)
	if got := do(cl2, fetchByID(session, 1, 0, id)).ErrorCode; got != kerr.InvalidFetchSessionEpoch.Code {
		t.Errorf("fetch at the epoch of a waiting fetch: got %v, want INVALID_FETCH_SESSION_EPOCH", kerr.ErrorForCode(got))
	}
	forget := fetchByID(session, 2, 0, id)
	forget.ForgottenTopics = []kmsg.FetchRequestForgottenTopic{{TopicID: id, Partitions: []int32{0}}}
	if got := do(cl2, forget).ErrorCode; got != 0 {
		t.Errorf("fetch at the next epoch while another waits: got %v, want no error", kerr.ErrorForCode(got))
	}
	produceSync(t, cl2, &kgo.Record{Topic: topic, Value: []byte("v")})
	if got := (<-waiting).ErrorCode; got != kerr.InvalidFetchSessionEpoch.Code {
		t.Errorf("waiting fetch after another used the session: got %v, want INVALID_FETCH_SESSION_EPOCH", kerr.ErrorForCode(got))
	}
	if resp := do(cl2, fetchByID(session, 3, 0, id)); resp.ErrorCode != 0 || len(resp.Topics) != 0 {
		t.Errorf("fetch after the session forgot the partition: got %+v, want no error and no topics", resp)
	}

	waiting = wait(4, 1)
	c.ControlKey(int16(kmsg.Fetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.DropControl()
		c.SleepControl(func() {})
		return nil, nil, false
	})
	produceSync(t, cl2, &kgo.Record{Topic: topic, Value: []byte("v")})
	if resp := <-waiting; resp.ErrorCode != 0 || len(resp.Topics) != 1 || len(resp.Topics[0].Partitions[0].RecordBatches) == 0 {
		t.Errorf("waiting fetch that a control slept: got %+v, want the record", resp)
	}
}
