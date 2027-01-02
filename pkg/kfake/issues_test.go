package kfake

import (
	"context"
	"crypto/rand"
	"errors"
	"hash/crc32"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
	"github.com/twmb/franz-go/pkg/sasl/plain"
)

func TestIssue1508(t *testing.T) {
	t.Parallel()
	for _, outOfOrder := range []bool{false, true} {
		t.Run(strconv.FormatBool(outOfOrder), func(t *testing.T) {
			// Drive the sleep lifecycle directly so shutdown always wins
			// before the run loop resumes the woken control function.
			c := &Cluster{
				cfg:          cfg{sleepOutOfOrder: outOfOrder},
				die:          make(chan struct{}),
				controlSleep: make(chan sleepChs, 1),
				wakeCh:       make(chan *slept, 1),
				sleeping:     make(map[*clientConn]*bsleep),
			}
			release := make(chan struct{})
			cctx := &controlCtx{fn: func(kmsg.Request) (kmsg.Response, error, bool) {
				c.SleepControl(func() { <-release })
				return nil, nil, false
			}}
			creq := &clientReq{cc: &clientConn{b: &broker{}}, kreq: kmsg.NewPtrProduceRequest()}
			c.controlMu.Lock()
			res := c.runControl(cctx, creq)
			s := &slept{cctx: cctx, creq: creq, res: res, sleepChs: <-c.controlSleep}
			c.beginSleptControl(s)
			c.controlMu.Unlock()

			close(release)
			<-c.wakeCh
			close(c.die)
			<-res // The callback has returned before continueSleptControl.

			// A completed callback must not strand the run loop on the
			// mutex before it can read the buffered response.
			if !c.controlMu.TryLock() {
				t.Fatal("control callback exited holding controlMu")
			}
			c.controlMu.Unlock()
			c.continueSleptControl(s)
			c.finishSleptControl(s, false)
		})
	}
}

func TestSleepOutOfOrderSameConn(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(1), SleepOutOfOrder())
	cl := newPlainClient(t, c)

	// The first ListGroups sleeps until two more, which kgo sends on the
	// same connection, reach the control. kgo fails a response with the
	// wrong correlation ID, so all succeeding means the responses came
	// back in order.
	var calls atomic.Int32
	sleeping := make(chan struct{})
	third := make(chan struct{})
	c.ControlKey(int16(kmsg.ListGroups), func(kmsg.Request) (kmsg.Response, error, bool) {
		switch calls.Add(1) {
		case 1:
			close(sleeping)
			c.SleepControl(func() { <-third })
		case 3:
			close(third)
		}
		return nil, nil, false
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	b := cl.Broker(0)
	errs := make(chan error, 3)
	list := func() {
		_, err := b.Request(ctx, kmsg.NewPtrListGroupsRequest())
		errs <- err
	}
	go list()
	waitCh(t, sleeping, "first ListGroups never reached the control")
	go list()
	go list()
	for range 3 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if n := calls.Load(); n != 3 {
		t.Errorf("control ran %d times for 3 requests", n)
	}
}

func TestIssue885(t *testing.T) {
	t.Parallel()
	const (
		testTopic        = "foo"
		producedMessages = 5
		followerLogStart = 3
	)

	c := newCluster(t,
		NumBrokers(2),
		SleepOutOfOrder(),
		SeedTopics(1, testTopic),
	)

	// Flow:
	//
	// * We always say one broker is the leader -- every Metadata response
	//   can be the same; we do not need to hijack Metadata
	//
	// * We produce 5 separate batches just to have some data
	//
	// * We hijack fetch: if to the leader, we say the other broker is the
	//   follower.
	//
	// * We hijack fetch 2: if to follower, we say "offset out of range".
	//
	// END SETUP STAGE.
	//
	// TEST
	//
	// * We return one batch at a time from the leader.
	// * We expect the leader to receive 3 requests.
	// * On the fourth, we redirect back to the follower.
	// * Batch four and five are served from the follower.
	// * We are done.
	// * Any deviation is failure.
	//
	// We control the flow through the stages; any bug results in not continuing
	// forward (i.e. looping through the stages and never finishing).

	// Inline anonymous function so that we can defer and cleanup within scope.
	produceN(t, c, testTopic, producedMessages)

	var followerOOOR bool

	ti := c.TopicInfo(testTopic)
	pi := c.PartitionInfo(testTopic, 0)
	follower := (pi.Leader + 1) % 2
	c.SetFollowers(testTopic, 0, []int32{follower})

	c.ControlKey(int16(kmsg.Fetch), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()

		req := kreq.(*kmsg.FetchRequest)
		if req.Version < 11 {
			t.Fatal("unable to run test with fetch requests < v11")
		}
		if len(req.Topics) != 1 || len(req.Topics[0].Partitions) != 1 {
			t.Fatalf("unexpected malformed req topics or partitions: %v", req)
		}

		// If we *do* return a batch, we want to ensure we return only
		// one batch. We modify the incoming request to ensure at most
		// one batch is returned.
		req.MaxBytes = 1

		resp := req.ResponseKind().(*kmsg.FetchResponse)
		rt := kmsg.NewFetchResponseTopic()
		rt.Topic = testTopic
		rt.TopicID = ti.TopicID
		rp := kmsg.NewFetchResponseTopicPartition()

		resp.Topics = append(resp.Topics, rt)
		rtp := &resp.Topics[0]

		rtp.Partitions = append(rtp.Partitions, rp)
		rpp := &rtp.Partitions[0]

		rpp.Partition = 0
		rpp.ErrorCode = 0
		rpp.HighWatermark = pi.HighWatermark
		rpp.LastStableOffset = pi.LastStableOffset
		rpp.LogStartOffset = 0

		if c.CurrentNode() == pi.Leader {
			if !followerOOOR || req.Topics[0].Partitions[0].FetchOffset >= followerLogStart {
				rpp.PreferredReadReplica = (pi.Leader + 1) % 2
				return resp, nil, true
			}
			return nil, nil, false
		}

		if req.Topics[0].Partitions[0].FetchOffset < followerLogStart {
			// Kafka sends no offsets with this error.
			rpp.ErrorCode = kerr.OffsetOutOfRange.Code
			rpp.HighWatermark = -1
			rpp.LastStableOffset = -1
			rpp.LogStartOffset = -1
			followerOOOR = true
			return resp, nil, true
		}

		return nil, nil, false
	})

	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(testTopic),
		kgo.Rack("foo"),
		kgo.DisableFetchSessions(),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	for consumed := 0; consumed != producedMessages; {
		fs := cl.PollFetches(ctx)
		if errs := fs.Errors(); errs != nil {
			t.Errorf("consume error: %v", errs)
			break
		}
		consumed += fs.NumRecords()
	}
}

func TestIssue905(t *testing.T) {
	t.Parallel()
	const (
		testTopic        = "foo"
		producedMessages = 5
		recheckInterval  = 100 * time.Millisecond
	)

	c := newCluster(t,
		NumBrokers(2),
		SleepOutOfOrder(),
		SeedTopics(1, testTopic),
	)

	// Flow:
	//
	// * Leader always returns the follower
	//
	// * We produce 5 separate batches just to have some data
	//
	// END SETUP STAGE.
	//
	// TEST
	//
	// * We fetch: the leader is hit once and hands back the follower.
	//
	// * We hold a follower fetch longer than the recheck interval. A
	// cursor that is in a fetch is not rechecked, so nothing moves while
	// we hold it, and once we answer, the client builds its next request
	// past the interval and has to go back to the leader.
	//
	// * The leader hands back the follower again and we consume the rest.
	//
	// The client must NOT go back to the leader before the interval
	// elapses. We check that on every fetch the leader receives, rather
	// than counting leader fetches after each poll: a test that is
	// starved past the interval between two polls sees one more leader
	// fetch, and that fetch is the client doing the right thing.

	produceN(t, c, testTopic, producedMessages)

	ti := c.TopicInfo(testTopic)
	pi := c.PartitionInfo(testTopic, 0)
	follower := (pi.Leader + 1) % 2
	c.SetFollowers(testTopic, 0, []int32{follower})

	var (
		leaderReqs, followerReqs atomic.Int32
		movedAt                  atomic.Int64 // when we last pointed the client at the follower
	)
	allowFollower := make(chan struct{})
	followerArrived := make(chan struct{}, 1) // we hold every follower fetch, so only one is ever in flight
	c.ControlKey(int16(kmsg.Fetch), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()

		req := kreq.(*kmsg.FetchRequest)
		if req.Version < 11 {
			t.Fatal("unable to run test with fetch requests < v11")
		}
		if len(req.Topics) != 1 || len(req.Topics[0].Partitions) != 1 {
			t.Fatalf("unexpected malformed req topics or partitions: %v", req)
		}

		req.MaxBytes = 1 // Always ensure only one batch is returned

		// Every leader request we redirect back to the follower.
		if c.CurrentNode() == pi.Leader {
			// Once we have moved the client to the follower, it comes
			// back to us only to recheck, and only once the recheck
			// interval has elapsed. We stamp the move before the
			// client does, so what we measure here is at least what
			// the client measured: a client that comes back early
			// always fails this, a slow test never does.
			if at := movedAt.Load(); at > 0 {
				if since := time.Since(time.Unix(0, at)); since < recheckInterval {
					t.Errorf("leader fetched %s after we moved the client to the follower, within the %s recheck interval", since, recheckInterval)
				}
			}
			leaderReqs.Add(1)

			resp := req.ResponseKind().(*kmsg.FetchResponse)
			rt := kmsg.NewFetchResponseTopic()
			rt.Topic = testTopic
			rt.TopicID = ti.TopicID
			rp := kmsg.NewFetchResponseTopicPartition()

			resp.Topics = append(resp.Topics, rt)
			rtp := &resp.Topics[0]

			rtp.Partitions = append(rtp.Partitions, rp)
			rpp := &rtp.Partitions[0]

			rpp.Partition = 0
			rpp.ErrorCode = 0
			rpp.HighWatermark = pi.HighWatermark
			rpp.LastStableOffset = pi.LastStableOffset
			rpp.LogStartOffset = 0

			rpp.PreferredReadReplica = follower
			movedAt.Store(time.Now().UnixNano())
			return resp, nil, true
		}

		select {
		case followerArrived <- struct{}{}:
		default: // the test is done gating fetches
		}
		<-allowFollower
		followerReqs.Add(1)

		return nil, nil, false
	})

	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(testTopic),
		kgo.Rack("foo"),
		kgo.DisableFetchSessions(),
		kgo.RecheckPreferredReplicaInterval(recheckInterval),
	)
	defer close(allowFollower) // deferred after Close so it runs first: a held fetch finishes and the cluster can shut down

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	chkfs := func(fs kgo.Fetches, expOffset int64) {
		t.Helper()
		if fs.NumRecords() != 1 {
			t.Errorf("got %d records != exp 1", fs.NumRecords())
		} else {
			r := fs.Records()[0]
			if r.Offset != expOffset {
				t.Errorf("got offset %d != exp %d", r.Offset, expOffset)
			}
		}
		if len(fs.Errors()) != 0 {
			t.Errorf("got fetch errors: %v", fs.Errors())
		}
	}

	// waitFollower returns once we are holding a fetch to the follower.
	// The cursor is in that fetch until we answer it, so everything we
	// count stands still while we look at it.
	waitFollower := func() {
		t.Helper()
		select {
		case <-followerArrived:
		case <-ctx.Done():
			t.Fatal("timed out waiting for a fetch to the follower")
		}
	}

	// consume answers the fetch we are holding and polls the record it
	// returns.
	consume := func(expOffset int64) {
		t.Helper()
		select {
		case allowFollower <- struct{}{}:
		case <-ctx.Done():
			t.Fatal("timed out answering a fetch to the follower")
		}
		chkfs(cl.PollFetches(ctx), expOffset)
		if fr, exp := followerReqs.Load(), int32(expOffset)+1; fr != exp {
			t.Errorf("follower reqs %d != exp %d", fr, exp)
		}
	}

	// The client fetches the leader, the leader hands back the follower,
	// and the follower serves us the first record.
	waitFollower()
	consume(0)

	// We hold the next fetch past the recheck interval. The client cannot
	// move while we hold it, so when we answer, its next request is built
	// past the interval no matter how the test is scheduled.
	waitFollower()
	beforeRecheck := leaderReqs.Load()
	time.Sleep(2 * recheckInterval)
	consume(1)

	// Past the interval, the client goes back to the leader before it
	// fetches the follower again.
	waitFollower()
	if lr := leaderReqs.Load(); lr == beforeRecheck {
		t.Errorf("leader reqs %d unchanged: the client did not go back to the leader once the recheck interval elapsed", lr)
	}
	consume(2)

	// The recheck left us on the follower and reset its interval. We hold
	// the next fetch for half the interval, so the request after it is
	// built inside the interval and must still go to the follower: a
	// client that rechecks too eagerly fetches the leader here and fails
	// the check above.
	waitFollower()
	time.Sleep(recheckInterval / 2)
	consume(3)

	waitFollower()
	consume(4)
}

func TestIssue906(t *testing.T) {
	t.Parallel()
	const testTopic = "foo"

	c := newCluster(t,
		NumBrokers(1),
		SleepOutOfOrder(),
		SeedTopics(1, testTopic),
		AllowAutoTopicCreation(),
	)

	// Seed "foo" with two records.
	produceN(t, c, testTopic, 2)

	client, err := kgo.NewClient(
		kgo.SeedBrokers(c.ListenAddrs()...),
		kgo.ConsumeTopics("^foo.*"),
		kgo.ConsumeRegex(),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		t.Fatal(err)
		return
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var produced int
	for produced != 2 {
		fetches := client.PollRecords(ctx, 10)

		var records []*kgo.Record
		iter := fetches.RecordIter()
		for !iter.Done() {
			record := iter.Next()
			records = append(records, &kgo.Record{
				Topic: "bar",
				Key:   record.Key,
				Value: record.Value,
			})
		}

		if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
			t.Errorf("unable to produce: %v", err)
		}
		produced += len(records)
	}
}

// A produce to a topic that does not exist. A regex consumer names unknown
// produce topics in a separate request: with auto creation, a failure of that
// request must not stop the produce; without, the produce fails with
// UNKNOWN_TOPIC_OR_PARTITION. Once nothing waits on the topic, the client
// stops requesting it, and a later produce must trigger a request itself.
func TestProduceToUnknownTopic(t *testing.T) {
	t.Parallel()
	const testTopic = "bar"

	for _, tc := range []struct {
		name         string
		regex        bool
		autoCreate   bool
		fault        *kerr.Error   // a Metadata error for the topic
		abort        bool          // produce to a second topic, then UnsafeAbortBufferedRecords
		produceAgain bool          // after the requests stop, create the topic and produce again
		createAfter  time.Duration // create the topic this long after the produce
		zeroBackoff  bool          // a RetryBackoffFn returning 0 still spaces the re-updates 250ms apart
		consumeMiss  bool          // consume a topic that does not exist, so updates wait MetadataMinAge apart
		wantErr      error
	}{
		{name: "regex, auto create", regex: true, autoCreate: true},
		{name: "regex", regex: true, wantErr: kerr.UnknownTopicOrPartition},
		{name: "no regex", wantErr: kerr.UnknownTopicOrPartition},
		{name: "no regex, TOPIC_AUTHORIZATION_FAILED", fault: kerr.TopicAuthorizationFailed, wantErr: kerr.TopicAuthorizationFailed},
		{name: "no regex, aborted", abort: true, wantErr: kgo.ErrAborting},
		{name: "no regex, produce again", produceAgain: true, wantErr: kerr.UnknownTopicOrPartition},
		{name: "no regex, created 1.25s later", createAfter: 1250 * time.Millisecond},
		{name: "no regex, RetryBackoffFn returns 0", zeroBackoff: true, wantErr: kerr.UnknownTopicOrPartition},
		{name: "no regex, consuming a missing topic, created 300ms later", consumeMiss: true, createAfter: 300 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// The rows that check the re-update backoff keep the default
			// MetadataMinAge; the others use a short one, so requests
			// that do not stop come often.
			backoffRow := tc.createAfter > 0 || tc.zeroBackoff
			var opts []kgo.Opt
			if !backoffRow {
				opts = append(opts, kgo.MetadataMinAge(50*time.Millisecond))
			}
			if tc.zeroBackoff {
				opts = append(opts, kgo.RetryBackoffFn(func(int) time.Duration { return 0 }))
			}
			if tc.consumeMiss {
				opts = append(opts, kgo.ConsumeTopics("missing"), kgo.MetadataMinAge(3*time.Second), kgo.RetryBackoffFn(func(int) time.Duration { return 0 }))
			}
			if tc.regex {
				opts = append(opts, kgo.ConsumeTopics("^foo.*"), kgo.ConsumeRegex())
			}
			if tc.abort {
				opts = append(opts, kgo.UnknownTopicRetries(-1)) // the record waits until we abort it
			}
			autoCreate := tc.autoCreate
			var c *Cluster
			if autoCreate {
				c = newCluster(t, NumBrokers(1), AllowAutoTopicCreation())
				c.ControlKey(int16(kmsg.Metadata), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
					c.KeepControl()
					req := kreq.(*kmsg.MetadataRequest)
					if len(req.Topics) != 1 || req.Topics[0].Topic == nil || *req.Topics[0].Topic != testTopic {
						return nil, nil, false
					}
					c.DropControl()
					return nil, errors.New("closing the connection"), true
				})
				opts = append(opts, kgo.AllowAutoTopicCreation())
			} else {
				c = newCluster(t, NumBrokers(1))
			}
			if tc.fault != nil {
				c.Fault(Fault{Keys: []kmsg.Key{kmsg.Metadata}, Topic: testTopic, Err: tc.fault, Count: -1})
			}
			var metadataReqs atomic.Int64
			c.ControlKey(int16(kmsg.Metadata), func(kmsg.Request) (kmsg.Response, error, bool) {
				c.KeepControl()
				metadataReqs.Add(1)
				return nil, nil, false
			})

			client, err := kgo.NewClient(append(opts, kgo.SeedBrokers(c.ListenAddrs()...))...)
			if err != nil {
				t.Fatal(err)
			}

			// If the metadata loop deadlocks, Produce and Close never
			// return, so we produce in a goroutine and close only once
			// the produce returns.
			produced := make(chan error, 1)
			if tc.consumeMiss {
				// The missing topic's quick re-updates end after about 2s,
				// after which the client waits MetadataMinAge between
				// updates; we produce during that wait.
				time.Sleep(2500 * time.Millisecond)
			}
			if tc.createAfter > 0 {
				time.AfterFunc(tc.createAfter, func() { c.CreateTopic(testTopic, 1, nil) })
			}
			start := time.Now()
			go func() {
				client.Produce(context.Background(), &kgo.Record{Topic: testTopic, Value: []byte("v")}, func(_ *kgo.Record, err error) { produced <- err })
				if tc.abort {
					client.Produce(context.Background(), &kgo.Record{Topic: testTopic + "2", Value: []byte("v")}, nil)
					client.UnsafeAbortBufferedRecords()
				}
			}()
			select {
			case err := <-produced:
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("produce error = %v, want %v", err, tc.wantErr)
				}
				if took := time.Since(start); tc.zeroBackoff && took < 750*time.Millisecond {
					t.Fatalf("produce failed after %v, want at least 750ms: the re-updates came under 250ms apart", took)
				}
				if took := time.Since(start); tc.consumeMiss && took > 2*time.Second {
					t.Fatalf("produce took %v, want under 2s: the produce's update got no quick re-updates", took)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("produce did not return")
			}
			if !autoCreate && !backoffRow {
				// Retries after the failed produce come at most 250ms
				// apart, so 400ms with no request means requests stopped.
				for prev, deadline := int64(-1), time.Now().Add(5*time.Second); ; {
					n := metadataReqs.Load()
					if n == prev {
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("metadata requests did not stop after the produce failed")
					}
					prev = n
					time.Sleep(400 * time.Millisecond)
				}
			}
			if tc.produceAgain {
				if err := c.CreateTopic(testTopic, 1, nil); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				err := client.ProduceSync(ctx, &kgo.Record{Topic: testTopic, Value: []byte("v")}).FirstErr()
				cancel()
				if err != nil {
					t.Errorf("produce after creating the topic: %v", err)
				}
			}
			client.Close()
		})
	}
}

func TestIssueTimestampInclusivity(t *testing.T) {
	t.Parallel()
	const (
		testTopic        = "bar"
		producedBatches  = 5
		followerLogStart = 3
	)

	c := newCluster(t,
		NumBrokers(2),
		SeedTopics(1, testTopic),
	)

	// Inline anonymous function so that we can defer and cleanup within scope.
	func() {
		cl, err := kgo.NewClient(
			kgo.DefaultProduceTopic(testTopic),
			kgo.SeedBrokers(c.ListenAddrs()...),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()

		for i := 0; i < producedBatches; i++ {
			_, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			offset := i * 4
			r1 := kgo.StringRecord(strconv.Itoa(offset))
			r1.Timestamp = time.UnixMilli(10_000 + int64(offset))
			offset++
			r2 := kgo.StringRecord(strconv.Itoa(offset))
			r2.Timestamp = time.UnixMilli(10_000 + int64(offset))
			offset++
			r3 := kgo.StringRecord(strconv.Itoa(offset))
			r3.Timestamp = time.UnixMilli(10_000 + int64(offset))
			err := cl.ProduceSync(context.Background(), r1, r2, r3).FirstErr()
			cancel()
			if err != nil {
				t.Fatal(err)
			}
		}
	}()

	cl := newPlainClient(t, c)
	adm := kadm.NewClient(cl)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tests := []struct {
		SearchTimestamp   int64
		ExpectedOffset    int64
		ExpectedTimestamp int64
	}{
		{
			SearchTimestamp:   99,
			ExpectedOffset:    0,
			ExpectedTimestamp: 10_000,
		},
		{
			SearchTimestamp:   10_000,
			ExpectedOffset:    0,
			ExpectedTimestamp: 10_000,
		},
		{
			SearchTimestamp:   10_001,
			ExpectedOffset:    1,
			ExpectedTimestamp: 10_001,
		},
		{
			SearchTimestamp:   10_003,
			ExpectedOffset:    3,
			ExpectedTimestamp: 10_004,
		},
		{
			SearchTimestamp:   10_004,
			ExpectedOffset:    3,
			ExpectedTimestamp: 10_004,
		},
		{
			SearchTimestamp:   10_015,
			ExpectedOffset:    12,
			ExpectedTimestamp: 10_016,
		},
		{
			SearchTimestamp:   10_018,
			ExpectedOffset:    14,
			ExpectedTimestamp: 10_018,
		},
		{
			SearchTimestamp:   11_000,
			ExpectedOffset:    15,
			ExpectedTimestamp: -1,
		},
		// Before 1970: -1 must list the log start, not the log end.
		{
			SearchTimestamp:   -1,
			ExpectedOffset:    0,
			ExpectedTimestamp: -1,
		},
	}
	for _, test := range tests {
		offsets, err := adm.ListOffsetsAfterMilli(ctx, test.SearchTimestamp)
		if err != nil {
			t.Fatal(err)
		}
		offset, ok := offsets.Lookup(testTopic, 0)
		if !ok {
			t.Fatal("missing partition")
		}
		if offset.Offset != test.ExpectedOffset || offset.Timestamp != test.ExpectedTimestamp {
			t.Fatalf(
				"searching for %d got: %+v, want offset %d, timestamp %d",
				test.SearchTimestamp,
				offset,
				test.ExpectedOffset,
				test.ExpectedTimestamp,
			)
		}
	}

	// A matching record can arrive between the two listings. The answer
	// must not be past that record.
	var lists int
	prod := newPlainClient(t, c)
	c.ControlKey(int16(kmsg.ListOffsets), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		lists++
		if lists == 2 {
			c.SleepControl(func() {
				produceSync(t, prod, &kgo.Record{Topic: testTopic, Timestamp: time.UnixMilli(12_000)})
			})
		}
		return nil, nil, false
	})
	offsets, err := adm.ListOffsetsAfterMilli(ctx, 11_000)
	if err != nil {
		t.Fatal(err)
	}
	if o, _ := offsets.Lookup(testTopic, 0); lists != 2 || o.Offset != 15 {
		t.Errorf("got %d listings and offset %d, want 2 listings and offset 15", lists, o.Offset)
	}
}

func TestIssue1142(t *testing.T) {
	t.Parallel()
	const testTopic = "foo"

	c := newCluster(t,
		NumBrokers(1),
		SleepOutOfOrder(),
		SeedTopics(1, testTopic),
		AllowAutoTopicCreation(),
	)

	client, err := kadm.NewOptClient(
		kgo.SeedBrokers(c.ListenAddrs()...),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		t.Fatal(err)
		return
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	for i := 0; i < 2; i++ {
		resp, err := client.Metadata(ctx)
		if err != nil {
			t.Fatal(err)
			return
		}
		if resp.Cluster != "kfake" {
			t.Fatalf("expected cluster kfake, got %s", resp.Cluster)
		}
		if resp.Controller != 0 {
			t.Fatalf("expected controller 0, got %d", resp.Controller)
		}
		if len(resp.Brokers) != 1 {
			t.Fatalf("expected 1 broker, got %d", len(resp.Brokers))
		}
		if len(resp.Topics.Names()) != 1 {
			t.Fatalf("expected 1 topic, got %d", len(resp.Topics.Names()))
		}
	}

	// Auto-creation checks the name, and a name that differs from an
	// existing one only in . and _ collides with it, which Kafka's
	// controller refuses and Metadata answers UNKNOWN_TOPIC_OR_PARTITION.
	// Each unknown topic ID gets its own answer.
	cl := newPlainClient(t, c)
	byName := kmsg.NewPtrMetadataRequest()
	byName.AllowAutoTopicCreation = true
	for _, name := range []string{"a.b", "a_b", "bad name"} {
		rt := kmsg.NewMetadataRequestTopic()
		rt.Topic = kmsg.StringPtr(name)
		byName.Topics = append(byName.Topics, rt)
	}
	// Below v4, a request always asks for auto-creation.
	v3 := kmsg.NewPtrMetadataRequest()
	v3t := kmsg.NewMetadataRequestTopic()
	v3t.Topic = kmsg.StringPtr("v3-auto")
	v3.Topics = append(v3.Topics, v3t)
	vs := kversion.Stable()
	vs.SetMaxKeyVersion(int16(kmsg.Metadata), 3)
	v3cl := newPlainClient(t, c, kgo.MaxVersions(vs))
	byID := kmsg.NewPtrMetadataRequest()
	for _, id := range [][16]byte{{1}, {2}} {
		rt := kmsg.NewMetadataRequestTopic()
		rt.TopicID = id
		byID.Topics = append(byID.Topics, rt)
	}
	// An unknown ID whose bytes spell a requested name is its own topic.
	const spelled = "abcdefghijklmnop"
	nameAndID := kmsg.NewPtrMetadataRequest()
	nameAndID.Topics = []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr(spelled)}, {TopicID: [16]byte([]byte(spelled))}}
	for _, check := range []struct {
		cl   *kgo.Client
		req  *kmsg.MetadataRequest
		want []error
	}{
		{cl, byName, []error{nil, kerr.UnknownTopicOrPartition, kerr.InvalidTopicException}},
		{v3cl, v3, []error{nil}},
		{cl, byID, []error{kerr.UnknownTopicID, kerr.UnknownTopicID}},
		{cl, nameAndID, []error{kerr.UnknownTopicOrPartition, kerr.UnknownTopicID}},
	} {
		resp, err := check.req.RequestWith(ctx, check.cl)
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.Topics) != len(check.want) {
			t.Fatalf("got %d topics, want %d", len(resp.Topics), len(check.want))
		}
		for i, rt := range resp.Topics {
			if err := kerr.ErrorForCode(rt.ErrorCode); err != check.want[i] {
				t.Errorf("topic %d (%v %x): got %v, want %v", i, rt.Topic, rt.TopicID, err, check.want[i])
			}
		}
	}
}

// TestIssue1167 reproduces a race condition in preferred replica fetching
// where cursor.source is accessed concurrently without synchronization.
//
// The race occurs between concurrent move() calls:
//   - Goroutine A: move() writes cursor.source (source.go:271)
//   - Goroutine B: move()'s deferred allowUsable() reads cursor.source (source.go:210)
//
// Multiple goroutines can call move() concurrently on the same cursor when
// fetch responses return PreferredReadReplica, causing cursors to migrate
// between sources.
func TestIssue1167(t *testing.T) {
	t.Parallel()
	const (
		testTopic        = "test-topic"
		producedMessages = 100
	)

	// Create kfake cluster with 2 brokers to enable replica migration
	c := newCluster(t,
		NumBrokers(2),
		SeedTopics(1, testTopic),
	)

	// Produce messages to the topic
	produceN(t, c, testTopic, producedMessages)

	// Set up follower for the partition
	ti := c.TopicInfo(testTopic)
	pi := c.PartitionInfo(testTopic, 0)
	follower := (pi.Leader + 1) % 2
	c.SetFollowers(testTopic, 0, []int32{follower})

	// Control fetch responses to ALWAYS return preferred replicas
	// This will trigger cursor migrations on EVERY fetch to maximize race likelihood
	c.ControlKey(int16(kmsg.Fetch), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()

		req := kreq.(*kmsg.FetchRequest)
		if req.Version < 11 {
			t.Fatal("unable to run test with fetch requests < v11")
		}

		resp := req.ResponseKind().(*kmsg.FetchResponse)
		rt := kmsg.NewFetchResponseTopic()
		rt.Topic = testTopic
		rt.TopicID = ti.TopicID
		rp := kmsg.NewFetchResponseTopicPartition()

		resp.Topics = append(resp.Topics, rt)
		rtp := &resp.Topics[0]
		rtp.Partitions = append(rtp.Partitions, rp)
		rpp := &rtp.Partitions[0]

		rpp.Partition = 0
		rpp.ErrorCode = 0
		rpp.HighWatermark = pi.HighWatermark
		rpp.LastStableOffset = pi.LastStableOffset
		rpp.LogStartOffset = 0

		// Always return the other broker as preferred replica
		// This forces continuous back-and-forth migrations
		if c.CurrentNode() == pi.Leader {
			rpp.PreferredReadReplica = follower
		} else {
			rpp.PreferredReadReplica = pi.Leader
		}

		return resp, nil, true
	})

	var wg sync.WaitGroup
	defer wg.Wait()
	start := time.Now()
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl, err := kgo.NewClient(
				kgo.SeedBrokers(c.ListenAddrs()...),
				kgo.ConsumeTopics(testTopic),
				kgo.Rack("test-rack"),                 // Enable rack-aware consuming
				kgo.DisableFetchSessions(),            // Force more fetch requests
				kgo.FetchMaxWait(10*time.Millisecond), // Minimum allowed
			)
			if err != nil {
				t.Errorf("consumer: failed to create client: %v", err)
				return
			}
			defer cl.Close()

			for time.Since(start) < 250*time.Millisecond {
				_ = cl.PollFetches(nil)
			}
		}()
	}
}

// Ensure a partition goes back to its leader when its preferred read replica
// dies while the leader stays up. The partition's leader and epoch never
// change, so metadata does not move the cursor, and the recheck interval is
// far beyond the test's deadline.
func TestPreferredReplicaFallsBackToLeader(t *testing.T) {
	t.Parallel()
	const (
		topic    = "foo"
		batch    = 10
		deadline = 5 * time.Second
	)

	c := newCluster(t, NumBrokers(2), SeedTopics(1, topic))
	ti := c.TopicInfo(topic)
	pi := c.PartitionInfo(topic, 0)
	leader := pi.Leader
	follower := (leader + 1) % 2
	c.SetFollowers(topic, 0, []int32{follower})

	var (
		followerDown            atomic.Bool
		followerReqs, deadFails atomic.Int32
		leaderServed            atomic.Int32
	)
	c.ControlKey(int16(kmsg.Fetch), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := kreq.(*kmsg.FetchRequest)
		if c.CurrentNode() == follower {
			if followerDown.Load() {
				// Closing the connection on every request stands in for
				// a dead broker.
				deadFails.Add(1)
				return nil, errors.New("follower is down"), true
			}
			followerReqs.Add(1)
			return nil, nil, false
		}
		// The leader stops naming the follower while it is down, as a
		// broker does once the replica's broker is fenced.
		if followerDown.Load() {
			leaderServed.Add(1)
			return nil, nil, false
		}
		// The leader names the follower and serves nothing itself.
		p := c.PartitionInfo(topic, 0)
		resp := req.ResponseKind().(*kmsg.FetchResponse)
		rt := kmsg.NewFetchResponseTopic()
		rt.Topic = topic
		rt.TopicID = ti.TopicID
		rp := kmsg.NewFetchResponseTopicPartition()
		rp.Partition = 0
		rp.HighWatermark = p.HighWatermark
		rp.LastStableOffset = p.LastStableOffset
		rp.LogStartOffset = 0
		rp.PreferredReadReplica = follower
		rt.Partitions = append(rt.Partitions, rp)
		resp.Topics = append(resp.Topics, rt)
		return resp, nil, true
	})

	cl := newPlainClient(t, c,
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().AtStart()}}),
		kgo.Rack("b"),
		kgo.FetchMaxWait(100*time.Millisecond),
		kgo.RecheckPreferredReplicaInterval(time.Hour),
	)

	var consumed int
	consumeTo := func(phase string, n int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), deadline)
		defer cancel()
		for consumed < n && ctx.Err() == nil {
			fs := cl.PollFetches(ctx)
			for _, r := range fs.Records() {
				if r.Offset != int64(consumed) {
					t.Fatalf("%s: got offset %d, want %d", phase, r.Offset, consumed)
				}
				consumed++
			}
		}
		if consumed < n {
			t.Fatalf("%s: consumed %d of %d records within %s (follower fetches %d, failed fetches to the dead follower %d, leader fetches served %d)",
				phase, consumed, n, deadline, followerReqs.Load(), deadFails.Load(), leaderServed.Load())
		}
	}

	// The client reads from the follower the leader names.
	produceN(t, c, topic, batch)
	consumeTo("follower up", batch)
	if followerReqs.Load() == 0 {
		t.Fatal("the client never fetched from the preferred replica")
	}

	// The follower dies and the leader keeps the partition. The client must
	// go back to the leader for the next records.
	followerDown.Store(true)
	produceN(t, c, topic, batch)
	consumeTo("follower down", 2*batch)
	if deadFails.Load() == 0 {
		t.Fatal("the client never fetched from the dead follower")
	}
}

// Many rebalances can happen before a GroupTransactSession's next End. Ensure
// the user's callbacks run for each rebalance, and that End still aborts.
func TestIssue1682(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(1), SeedTopics(1, "in", "out"))
	assigned := make(chan struct{}, 10)
	var revoked, lost atomic.Int32
	s, err := kgo.NewGroupTransactSession(
		kgo.SeedBrokers(c.ListenAddrs()...),
		kgo.ConsumerGroup("g"),
		kgo.ConsumeTopics("in"),
		kgo.TransactionalID("txn"),
		kgo.Balancers(kgo.RangeBalancer()), // eager: every rebalance revokes
		kgo.HeartbeatInterval(10*time.Millisecond),
		kgo.RetryBackoffFn(func(int) time.Duration { return 10 * time.Millisecond }),
		kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) { assigned <- struct{}{} }),
		kgo.OnPartitionsRevoked(func(context.Context, *kgo.Client, map[string][]int32) { revoked.Add(1) }),
		kgo.OnPartitionsLost(func(context.Context, *kgo.Client, map[string][]int32) { lost.Add(1) }),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	waitCh(t, assigned, "the session never joined")
	for range 2 {
		s.Client().ForceRebalance()
		waitCh(t, assigned, "the session never rejoined after a rebalance")
	}
	if err := s.Begin(); err != nil {
		t.Fatal(err)
	}
	produceSync(t, s.Client(), &kgo.Record{Topic: "out", Value: []byte("v")})
	if committed, err := s.End(t.Context(), kgo.TryCommit); committed || err != nil {
		t.Errorf("End after a revoke = %v, %v, want false, nil", committed, err)
	}
	c.Fault(Fault{Keys: []kmsg.Key{kmsg.Heartbeat}, Err: kerr.IllegalGeneration, Count: 2})
	for range 2 {
		waitCh(t, assigned, "the session never rejoined after a failed heartbeat")
	}
	if r, l := revoked.Load(), lost.Load(); r != 2 || l != 2 {
		t.Errorf("got %d revokes and %d losses, want 2 and 2", r, l)
	}
}

// Ensure GroupTransactSession.End returns, before AllowRebalance, while a
// rebalance blocked by BlockRebalanceOnPoll waits.
func TestTransactSessionEndWhileRebalanceBlocked(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name       string
		opts       []kgo.Opt
		trigger    func(t *testing.T, c *Cluster, in, group string) // makes a rebalance wait on AllowRebalance
		wantCommit bool                                             // a rebalance commits under KIP-447; a lost member aborts
		endFirst   bool                                             // End's forced heartbeat is the heartbeat that finds the change
	}{
		{
			wantCommit: true,
			name:       "848 assignment change",
			opts:       []kgo.Opt{kgo.ServerSideBalancer()},
			trigger: func(t *testing.T, c *Cluster, in, group string) {
				newGroupConsumer(t, c, in, group)
			},
		},
		{
			wantCommit: true,
			endFirst:   true,
			name:       "848 assignment change found by End",
			opts:       []kgo.Opt{kgo.ServerSideBalancer()},
			trigger: func(t *testing.T, c *Cluster, in, group string) {
				newGroupConsumer(t, c, in, group)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				if _, err := c.WaitGroupInfo(ctx, group, func(g *GroupInfo) bool { return g != nil && len(g.Members) == 2 }); err != nil {
					t.Fatalf("the second member never joined: %v", err)
				}
			},
		},
		{
			name: "classic UNKNOWN_MEMBER_ID",
			opts: []kgo.Opt{kgo.HeartbeatInterval(100 * time.Millisecond)},
			trigger: func(_ *testing.T, c *Cluster, _, _ string) {
				c.ControlKey(int16(kmsg.Heartbeat), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
					resp := kreq.ResponseKind().(*kmsg.HeartbeatResponse)
					resp.ErrorCode = kerr.UnknownMemberID.Code
					return resp, nil, true
				})
			},
		},
		{
			name: "848 UNKNOWN_MEMBER_ID",
			opts: []kgo.Opt{kgo.ServerSideBalancer()},
			trigger: func(_ *testing.T, c *Cluster, _, _ string) {
				c.ControlKey(int16(kmsg.ConsumerGroupHeartbeat), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
					resp := kreq.ResponseKind().(*kmsg.ConsumerGroupHeartbeatResponse)
					resp.ErrorCode = kerr.UnknownMemberID.Code
					return resp, nil, true
				})
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			const (
				in    = "end-blocked-in"
				out   = "end-blocked-out"
				group = "end-blocked-g"
			)
			hb := "100"
			if tt.endFirst {
				hb = "60000" // no heartbeat of ours runs between the trigger and End
			}
			c := newCluster(t, NumBrokers(1), SeedTopics(2, in), SeedTopics(1, out),
				BrokerConfigs(map[string]string{"group.consumer.heartbeat.interval.ms": hb}))
			produceN(t, c, in, 20)

			blocked := make(chan struct{}, 1)
			s, err := kgo.NewGroupTransactSession(append([]kgo.Opt{
				kgo.SeedBrokers(c.ListenAddrs()...),
				kgo.ConsumerGroup(group),
				kgo.ConsumeTopics(in),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
				kgo.DefaultProduceTopic(out),
				kgo.TransactionalID("end-blocked"),
				kgo.FetchMaxWait(250 * time.Millisecond),
				kgo.BlockRebalanceOnPoll(),
				kgo.OnPartitionsCallbackBlocked(func(context.Context, *kgo.Client) {
					select {
					case blocked <- struct{}{}:
					default:
					}
				}),
			}, tt.opts...)...)
			if err != nil {
				t.Fatal(err)
			}
			defer s.CloseAllowingRebalance()

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := s.Begin(); err != nil {
				t.Fatal(err)
			}
			for polled := 0; polled == 0; {
				fs := s.PollRecords(ctx, 2)
				if err := fs.Err0(); err != nil {
					t.Fatalf("poll: %v", err)
				}
				polled = fs.NumRecords()
			}
			if err := s.ProduceSync(ctx, kgo.StringRecord("v")).FirstErr(); err != nil {
				t.Fatal(err)
			}

			tt.trigger(t, c, in, group)
			if !tt.endFirst {
				waitCh(t, blocked, "no rebalance waited on AllowRebalance")
			}

			type endResult struct {
				committed bool
				err       error
			}
			done := make(chan endResult, 1)
			go func() {
				committed, err := s.End(ctx, kgo.TryCommit)
				done <- endResult{committed, err}
			}()
			select {
			case r := <-done:
				if r.err != nil {
					t.Errorf("End: %v", r.err)
				}
				if r.committed != tt.wantCommit {
					t.Errorf("End committed = %v, want %v", r.committed, tt.wantCommit)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("End did not return while a rebalance waits on AllowRebalance")
			}
			s.AllowRebalance()
		})
	}
}

// TestTransactSessionEndNeverJoined ensures GroupTransactSession.End returns
// when the group has never joined. The session consumes a topic that does not
// exist, so the group manage loop never starts and nothing runs a heartbeat
// loop. A produce-only End(TryCommit) then commits no offsets; End used to
// force a heartbeat regardless, blocking forever on a channel with no
// receiver and no possible revoke/lost escape.
func TestTransactSessionEndNeverJoined(t *testing.T) {
	t.Parallel()
	const produceTopic = "txn-end-never-joined"

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, produceTopic),
	)

	sess, err := kgo.NewGroupTransactSession(
		kgo.SeedBrokers(c.ListenAddrs()...),
		kgo.DefaultProduceTopic(produceTopic),
		kgo.TransactionalID("txn-end-never-joined"),
		kgo.ConsumerGroup("g-txn-end-never-joined"),
		kgo.ConsumeTopics("topic-that-never-exists"),
		kgo.FetchMaxWait(250*time.Millisecond),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := sess.Begin(); err != nil {
		t.Fatalf("failed to begin transaction: %v", err)
	}
	if err := sess.ProduceSync(ctx, kgo.StringRecord("v")).FirstErr(); err != nil {
		t.Fatalf("failed to produce: %v", err)
	}

	type endRes struct {
		committed bool
		err       error
	}
	done := make(chan endRes, 1)
	go func() {
		committed, err := sess.End(ctx, kgo.TryCommit)
		done <- endRes{committed, err}
	}()
	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("End errored: %v", res.err)
		}
		if !res.committed {
			t.Error("expected the produce-only transaction to commit")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("End did not return; the pre-EndTxn heartbeat force hung with no group joined")
	}
}

func TestTransactionOffsetCommit(t *testing.T) {
	t.Parallel()
	const (
		inputTopic  = "txn-input"
		outputTopic = "txn-output"
		groupID     = "txn-group"
	)

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, inputTopic, outputTopic),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Produce some input messages first
	producer := newPlainClient(t, c,
		kgo.DefaultProduceTopic(inputTopic),
	)

	for i := 0; i < 5; i++ {
		if err := producer.ProduceSync(ctx, kgo.StringRecord("input-"+strconv.Itoa(i))).FirstErr(); err != nil {
			t.Fatalf("failed to produce input: %v", err)
		}
	}
	producer.Close()

	// Test transactional consume-transform-produce pattern
	txnClient := newPlainClient(t, c,
		kgo.ServerSideBalancer(),
		kgo.ConsumerGroup(groupID),
		kgo.ConsumeTopics(inputTopic),
		kgo.TransactionalID("test-txn-offsets"),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)

	// Begin transaction
	if err := txnClient.BeginTransaction(); err != nil {
		t.Fatalf("failed to begin transaction: %v", err)
	}

	// Consume and transform
	fs := txnClient.PollFetches(ctx)
	if errs := fs.Errors(); len(errs) > 0 {
		t.Fatalf("fetch errors: %v", errs)
	}

	consumed := fs.NumRecords()
	if consumed == 0 {
		t.Fatal("expected to consume some records")
	}

	// Produce transformed records
	iter := fs.RecordIter()
	for !iter.Done() {
		rec := iter.Next()
		outRec := &kgo.Record{
			Topic: outputTopic,
			Value: append([]byte("transformed-"), rec.Value...),
		}
		if err := txnClient.ProduceSync(ctx, outRec).FirstErr(); err != nil {
			t.Fatalf("failed to produce output: %v", err)
		}
	}

	// Commit offsets and transaction together
	if err := txnClient.CommitRecords(ctx, fs.Records()...); err != nil {
		t.Fatalf("failed to commit offsets: %v", err)
	}

	if err := txnClient.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatalf("failed to commit transaction: %v", err)
	}

	// Verify the offsets were committed
	offset, ok := groupCommits(c, groupID)[inputTopic][0]
	if !ok {
		t.Fatal("offset not found for input topic")
	}
	if offset.Offset != int64(consumed) {
		t.Errorf("expected committed offset %d, got %d", consumed, offset.Offset)
	}

	// Verify output messages are readable
	outConsumer := newPlainClient(t, c,
		kgo.ConsumeTopics(outputTopic),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
	)

	outFs := outConsumer.PollFetches(ctx)
	if outFs.NumRecords() != consumed {
		t.Errorf("expected %d output records, got %d", consumed, outFs.NumRecords())
	}
}

// TestReadCommittedMinBytes verifies that readCommitted consumers respect MinBytes
// when transactions commit. Specifically:
// 1. Uncommitted transactional data should NOT satisfy MinBytes
// 2. When a transaction commits, the committed bytes should now count toward MinBytes
// 3. If committed bytes satisfy MinBytes, the watcher should fire
// 4. An abort counts the transaction's bytes too, as it moves the LSO past them
//
// This test uses ControlKey to intercept fetch requests and verify timing behavior.
func TestReadCommittedMinBytes(t *testing.T) {
	t.Parallel()
	const testTopic = "minbytes-test"

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, testTopic),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	producer := newPlainClient(t, c,
		kgo.DefaultProduceTopic(testTopic),
		kgo.TransactionalID("test-txn-minbytes"),
	)

	// Committed data should satisfy MinBytes immediately.
	if err := producer.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := producer.ProduceSync(ctx, &kgo.Record{Value: []byte("committed-data")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := producer.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}

	pi := c.PartitionInfo(testTopic, 0)
	if pi.LastStableOffset != pi.HighWatermark {
		t.Fatalf("LSO should equal HWM after commit: LSO=%d, HWM=%d", pi.LastStableOffset, pi.HighWatermark)
	}

	consumer1 := newPlainClient(t, c,
		kgo.ConsumeTopics(testTopic),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.FetchMinBytes(1),
		kgo.FetchMaxWait(5*time.Second),
	)

	start := time.Now()
	fetches := consumer1.PollFetches(ctx)
	elapsed := time.Since(start)
	consumer1.Close()

	if errs := fetches.Errors(); len(errs) > 0 {
		t.Fatalf("fetch errors: %v", errs)
	}
	if fetches.NumRecords() != 1 {
		t.Fatalf("expected 1 committed record, got %d", fetches.NumRecords())
	}
	if elapsed > time.Second {
		t.Fatalf("readCommitted fetch of committed data took %v, expected immediate", elapsed)
	}

	// Like Kafka, a MinBytes above MaxBytes waits only for MaxBytes.
	capped := fetchByID(0, -1, 5000, c.TopicInfo(testTopic).TopicID, 0)
	capped.MinBytes, capped.MaxBytes = 1<<20, 1
	start = time.Now()
	if _, err := capped.RequestWith(ctx, newPlainClient(t, c)); err != nil || time.Since(start) > time.Second {
		t.Fatalf("fetch with MinBytes above MaxBytes: took %v, err %v; want the record at once", time.Since(start), err)
	}

	// Uncommitted data should NOT satisfy MinBytes for readCommitted.
	// The consumer should block until the context expires.
	hwmBeforeTxn := c.PartitionInfo(testTopic, 0).HighWatermark

	if err := producer.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := producer.ProduceSync(ctx, &kgo.Record{Value: []byte("uncommitted-data")}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	pi = c.PartitionInfo(testTopic, 0)
	if pi.LastStableOffset != hwmBeforeTxn {
		t.Fatalf("LSO should not advance for uncommitted txn: LSO=%d, expected=%d", pi.LastStableOffset, hwmBeforeTxn)
	}

	shortCtx, shortCancel := context.WithTimeout(ctx, 250*time.Millisecond)
	consumer2, err := kgo.NewClient(
		kgo.SeedBrokers(c.ListenAddrs()...),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.FetchMinBytes(1),
		kgo.FetchMaxWait(5*time.Second),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			testTopic: {0: kgo.NewOffset().At(hwmBeforeTxn)},
		}),
	)
	if err != nil {
		shortCancel()
		t.Fatal(err)
	}

	start = time.Now()
	fetches = consumer2.PollFetches(shortCtx)
	elapsed = time.Since(start)
	shortCancel()
	consumer2.Close()

	if elapsed < 150*time.Millisecond {
		t.Fatalf("readCommitted returned too quickly for uncommitted data: %v", elapsed)
	}
	if fetches.NumRecords() > 0 {
		t.Fatalf("readCommitted should not see uncommitted data, got %d records", fetches.NumRecords())
	}

	// After committing, a waiting readCommitted consumer should wake up
	// and return the newly committed data.

	// Observe fetches so we know when the consumer's fetch request
	// arrives at the server, then commit. This avoids a flaky sleep.
	fetchArrived := c.Fault(Fault{Keys: []kmsg.Key{kmsg.Fetch}, Observe: true, Count: -1})

	consumer3 := newPlainClient(t, c,
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.FetchMinBytes(1),
		kgo.FetchMaxWait(5*time.Second),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			testTopic: {0: kgo.NewOffset().At(hwmBeforeTxn)},
		}),
	)

	fetchDone := make(chan struct{})
	var fetchResult kgo.Fetches
	var fetchElapsed time.Duration
	go func() {
		start := time.Now()
		fetchResult = consumer3.PollFetches(ctx)
		fetchElapsed = time.Since(start)
		close(fetchDone)
	}()

	// Wait for the consumer's fetch to arrive at the server, then commit.
	if err := fetchArrived.Wait(ctx, 1); err != nil {
		t.Fatal("timeout waiting for fetch request to arrive")
	}

	if err := producer.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}

	select {
	case <-fetchDone:
	case <-ctx.Done():
		t.Fatal("timeout waiting for fetch after commit")
	}
	consumer3.Close()

	if fetchElapsed > 2*time.Second {
		t.Fatalf("readCommitted fetch took %v after commit, expected prompt wakeup", fetchElapsed)
	}
	if fetchResult.NumRecords() != 1 {
		t.Fatalf("expected 1 record after commit, got %d", fetchResult.NumRecords())
	}

	// Baseline: read_uncommitted should see uncommitted data immediately.
	if err := producer.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	big := make([]byte, 500) // random, so it stays large compressed
	rand.Read(big)
	if err := producer.ProduceSync(ctx, &kgo.Record{Value: big}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	newLSO := c.PartitionInfo(testTopic, 0).LastStableOffset

	consumer4 := newPlainClient(t, c,
		kgo.FetchIsolationLevel(kgo.ReadUncommitted()),
		kgo.FetchMinBytes(1),
		kgo.FetchMaxWait(5*time.Second),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			testTopic: {0: kgo.NewOffset().At(newLSO)},
		}),
	)

	start = time.Now()
	fetches = consumer4.PollFetches(ctx)
	elapsed = time.Since(start)
	consumer4.Close()

	if elapsed > time.Second {
		t.Fatalf("read_uncommitted took %v, expected immediate", elapsed)
	}
	if fetches.NumRecords() == 0 {
		t.Fatal("read_uncommitted should see uncommitted data")
	}

	// A read_committed fetch whose MinBytes the abort marker alone does
	// not reach wakes at the abort.
	abortArrived := c.Fault(Fault{Keys: []kmsg.Key{kmsg.Fetch}, Observe: true, Count: -1})
	freq := fetchByID(0, -1, 5000, c.TopicInfo(testTopic).TopicID, 0)
	freq.IsolationLevel = 1
	freq.MinBytes = 300
	freq.Topics[0].Partitions[0].FetchOffset = newLSO
	abortElapsed := make(chan time.Duration, 1)
	go func() {
		start := time.Now()
		freq.RequestWith(ctx, newPlainClient(t, c))
		abortElapsed <- time.Since(start)
	}()
	if err := abortArrived.Wait(ctx, 1); err != nil {
		t.Fatal("timeout waiting for fetch request to arrive")
	}
	if err := producer.EndTransaction(ctx, kgo.TryAbort); err != nil {
		t.Fatalf("abort: %v", err)
	}
	if elapsed := <-abortElapsed; elapsed > 2*time.Second {
		t.Fatalf("readCommitted fetch took %v after abort, expected prompt wakeup", elapsed)
	}
}

// TestGroupRebalanceOnNonLeaderMetadataChange tests that a rebalance is
// triggered when a non-leader member rejoins with changed metadata.
//
// This test directly sends JoinGroup requests to verify the server behavior.
func TestGroupRebalanceOnNonLeaderMetadataChange(t *testing.T) {
	t.Parallel()
	const testTopic = "rebalance-test"

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(2, testTopic),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	groupID := "test-group-" + strconv.FormatInt(time.Now().UnixNano(), 36)

	cl1 := newPlainClient(t, c)
	cl2 := newPlainClient(t, c)

	joinGroup := func(cl *kgo.Client, memberID string, metadata []byte) (*kmsg.JoinGroupResponse, error) {
		req := kmsg.NewJoinGroupRequest()
		req.Group = groupID
		req.MemberID = memberID
		req.ProtocolType = "consumer"
		req.SessionTimeoutMillis = 30000
		req.RebalanceTimeoutMillis = 60000
		proto := kmsg.NewJoinGroupRequestProtocol()
		proto.Name = "cooperative-sticky"
		proto.Metadata = metadata
		req.Protocols = append(req.Protocols, proto)
		resp, err := req.RequestWith(ctx, cl)
		return resp, err
	}

	syncGroup := func(cl *kgo.Client, memberID string, gen int32, isLeader bool, assignment []byte) (*kmsg.SyncGroupResponse, error) {
		req := kmsg.NewSyncGroupRequest()
		req.Group = groupID
		req.MemberID = memberID
		req.Generation = gen
		req.ProtocolType, req.Protocol = kmsg.StringPtr("consumer"), kmsg.StringPtr("cooperative-sticky")
		if isLeader {
			assign := kmsg.NewSyncGroupRequestGroupAssignment()
			assign.MemberID = memberID
			assign.MemberAssignment = assignment
			req.GroupAssignment = append(req.GroupAssignment, assign)
		}
		return req.RequestWith(ctx, cl)
	}

	metadataV1 := []byte{0, 1, 2, 3}
	metadataV2 := []byte{0, 1, 2, 4} // changed metadata
	assignment := []byte{0, 0, 0, 0}

	// m1 joins, gets MemberIDRequired, rejoins with ID
	resp1, err := joinGroup(cl1, "", metadataV1)
	if err != nil {
		t.Fatal(err)
	}
	if resp1.ErrorCode != kerr.MemberIDRequired.Code {
		t.Fatalf("expected MemberIDRequired, got %v", kerr.ErrorForCode(resp1.ErrorCode))
	}
	m1ID := resp1.MemberID

	resp1, err = joinGroup(cl1, m1ID, metadataV1)
	if err != nil {
		t.Fatal(err)
	}
	if resp1.ErrorCode != 0 {
		t.Fatalf("m1 join error: %v", kerr.ErrorForCode(resp1.ErrorCode))
	}
	if resp1.LeaderID != m1ID {
		t.Fatalf("expected m1 to be leader, got %s", resp1.LeaderID)
	}
	gen1 := resp1.Generation

	// m1 syncs as leader
	syncResp, err := syncGroup(cl1, m1ID, gen1, true, assignment)
	if err != nil {
		t.Fatal(err)
	}
	if syncResp.ErrorCode != 0 {
		t.Fatalf("m1 sync error: %v", kerr.ErrorForCode(syncResp.ErrorCode))
	}

	// m2 joins (initial), gets MemberIDRequired
	resp2, err := joinGroup(cl2, "", metadataV1)
	if err != nil {
		t.Fatal(err)
	}
	if resp2.ErrorCode != kerr.MemberIDRequired.Code {
		t.Fatalf("expected MemberIDRequired for m2, got %v", kerr.ErrorForCode(resp2.ErrorCode))
	}
	m2ID := resp2.MemberID

	// m2 rejoins with ID, triggering rebalance. We must ensure m2's
	// JoinGroup arrives before m1's: if m1 (leader) arrives first, it
	// completes a rebalance with only itself, then m2's join starts a
	// new rebalance waiting for m1, who is already done - deadlock.
	m2Received := c.Fault(Fault{
		Keys:    []kmsg.Key{kmsg.JoinGroup},
		Observe: true,
		When:    func(kreq kmsg.Request) bool { return kreq.(*kmsg.JoinGroupRequest).MemberID == m2ID },
	})

	var wg sync.WaitGroup
	var resp2Rebalance *kmsg.JoinGroupResponse
	var err2 error
	wg.Add(1)
	go func() {
		defer wg.Done()
		resp2Rebalance, err2 = joinGroup(cl2, m2ID, metadataV1)
	}()
	if err := m2Received.Wait(ctx, 1); err != nil {
		t.Fatal("m2's JoinGroup never arrived")
	}

	resp1Rebalance, err1 := joinGroup(cl1, m1ID, metadataV1)
	wg.Wait()

	if err1 != nil {
		t.Fatalf("m1 rejoin error: %v", err1)
	}
	if err2 != nil {
		t.Fatalf("m2 join error: %v", err2)
	}
	resp1 = resp1Rebalance
	resp2 = resp2Rebalance

	gen2 := resp1.Generation

	// Sync both members to reach Stable state.
	_, _ = syncGroup(cl1, m1ID, gen2, resp1.LeaderID == m1ID, assignment)
	if resp2 != nil {
		_, _ = syncGroup(cl2, m2ID, gen2, resp2.LeaderID == m2ID, assignment)
	}

	// THE CRITICAL TEST: m2 (non-leader) rejoins with CHANGED metadata
	// while group is Stable. With the bug, m2 would get the same generation
	// back (no rebalance). With the fix, a new rebalance is triggered.
	m2JoinReceived := c.Fault(Fault{
		Keys:    []kmsg.Key{kmsg.JoinGroup},
		Observe: true,
		When:    func(kreq kmsg.Request) bool { return kreq.(*kmsg.JoinGroupRequest).MemberID == m2ID },
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		resp2, err = joinGroup(cl2, m2ID, metadataV2)
	}()

	// Wait for m2's JoinGroup to arrive at the server.
	if err := m2JoinReceived.Wait(ctx, 1); err != nil {
		t.Fatal("m2's rejoin never arrived")
	}

	select {
	case <-done:
		// m2's JoinGroup returned immediately - no rebalance was triggered (bug).
		if resp2 != nil && resp2.Generation == gen2 && resp2.ErrorCode == 0 {
			t.Errorf("m2 rejoined with changed metadata but got same generation %d (no rebalance triggered)", gen2)
		}
	default:
		// m2's JoinGroup is blocking - rebalance was triggered (correct).
		// Complete the rebalance by having m1 rejoin.
		if _, err := joinGroup(cl1, m1ID, metadataV1); err != nil {
			t.Fatalf("m1 rejoin error: %v", err)
		}
		<-done
		if resp2 == nil {
			t.Fatal("m2 response is nil after rebalance")
		}
		if resp2.Generation <= gen2 {
			t.Errorf("expected new generation > %d, got %d", gen2, resp2.Generation)
		}
	}
}

// TestKIP447RequireStable verifies that OffsetFetch with RequireStable=true
// returns UNSTABLE_OFFSET_COMMIT when there are pending transactional offset commits.
func TestKIP447RequireStable(t *testing.T) {
	t.Parallel()
	const (
		testTopic = "kip447-test"
		groupID   = "kip447-group"
		txnID     = "kip447-txn"
	)

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(3, testTopic),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Commit an initial offset to create the group
	adminClient := newPlainClient(t, c)
	adm := kadm.NewClient(adminClient)
	offsets := kadm.Offsets{}
	offsets.Add(kadm.Offset{Topic: testTopic, Partition: 0, At: 0})
	offsets.Add(kadm.Offset{Topic: testTopic, Partition: 2, At: 0})
	if err := adm.CommitAllOffsets(ctx, groupID, offsets); err != nil {
		t.Fatalf("CommitAllOffsets failed: %v", err)
	}
	adminClient.Close()

	rawClient := newPlainClient(t, c)

	// InitProducerID
	initReq := kmsg.NewInitProducerIDRequest()
	txnIDStr := txnID
	initReq.TransactionalID = &txnIDStr
	initReq.TransactionTimeoutMillis = 60000
	initResp, err := initReq.RequestWith(ctx, rawClient)
	if err != nil {
		t.Fatalf("InitProducerID failed: %v", err)
	}
	if initResp.ErrorCode != 0 {
		t.Fatalf("InitProducerID error: %v", kerr.ErrorForCode(initResp.ErrorCode))
	}
	pid := initResp.ProducerID
	epoch := initResp.ProducerEpoch

	// AddOffsetsToTxn
	addOffsetsReq := kmsg.NewAddOffsetsToTxnRequest()
	addOffsetsReq.TransactionalID = txnID
	addOffsetsReq.ProducerID = pid
	addOffsetsReq.ProducerEpoch = epoch
	addOffsetsReq.Group = groupID
	addOffsetsResp, err := addOffsetsReq.RequestWith(ctx, rawClient)
	if err != nil {
		t.Fatalf("AddOffsetsToTxn failed: %v", err)
	}
	if addOffsetsResp.ErrorCode != 0 {
		t.Fatalf("AddOffsetsToTxn error: %v", kerr.ErrorForCode(addOffsetsResp.ErrorCode))
	}

	// TxnOffsetCommit to stage offset commits (not yet committed)
	txnCommitReq := kmsg.NewTxnOffsetCommitRequest()
	txnCommitReq.TransactionalID = txnID
	txnCommitReq.Group = groupID
	txnCommitReq.ProducerID = pid
	txnCommitReq.ProducerEpoch = epoch
	txnCommitReq.Generation = -1
	topic := kmsg.NewTxnOffsetCommitRequestTopic()
	topic.Topic, topic.TopicID = testTopic, c.TopicInfo(testTopic).TopicID
	part := kmsg.NewTxnOffsetCommitRequestTopicPartition()
	part.Offset = 5
	topic.Partitions = append(topic.Partitions, part)
	txnCommitReq.Topics = append(txnCommitReq.Topics, topic)
	txnCommitResp, err := txnCommitReq.RequestWith(ctx, rawClient)
	if err != nil {
		t.Fatalf("TxnOffsetCommit failed: %v", err)
	}
	if len(txnCommitResp.Topics) > 0 && len(txnCommitResp.Topics[0].Partitions) > 0 {
		if ec := txnCommitResp.Topics[0].Partitions[0].ErrorCode; ec != 0 {
			t.Fatalf("TxnOffsetCommit partition error: %v", kerr.ErrorForCode(ec))
		}
	}
	// Metadata over 4096 characters is refused, as in OffsetCommit, and
	// stages nothing.
	txnCommitReq.Topics[0].Partitions[0].Offset, txnCommitReq.Topics[0].Partitions[0].Metadata = 1, new(strings.Repeat("x", 4097))
	if r, err := txnCommitReq.RequestWith(ctx, rawClient); err != nil || r.Topics[0].Partitions[0].ErrorCode != kerr.OffsetMetadataTooLarge.Code {
		t.Fatalf("TxnOffsetCommit with 4097 characters of metadata: %v %v, want OFFSET_METADATA_TOO_LARGE", err, r)
	}

	// Use v8+ format with Groups field to work with auto-negotiated versions.
	// Set TopicID for v10+ where Topic is not serialized on the wire.
	ti := c.TopicInfo(testTopic)
	fetchReq := kmsg.NewOffsetFetchRequest()
	fetchReq.RequireStable = true
	rg := kmsg.NewOffsetFetchRequestGroup()
	rg.Group = groupID
	rgt := kmsg.NewOffsetFetchRequestGroupTopic()
	rgt.Topic = testTopic
	rgt.TopicID = ti.TopicID
	rgt.Partitions = []int32{0, 2}
	rg.Topics = append(rg.Topics, rgt)
	fetchReq.Groups = append(fetchReq.Groups, rg)

	// Test 1: OffsetFetch with RequireStable=true should return UNSTABLE_OFFSET_COMMIT
	// per-partition (not per-group -- Kafka sets it on each partition).
	// Use Broker.Request to bypass the sharder, which retries retryable errors.
	kresp, err := rawClient.Broker(0).Request(ctx, &fetchReq)
	if err != nil {
		t.Fatalf("OffsetFetch RequireStable=true failed: %v", err)
	}
	fetchResp := kresp.(*kmsg.OffsetFetchResponse)
	if len(fetchResp.Groups) == 0 {
		t.Fatal("no groups in RequireStable=true response")
	}
	if len(fetchResp.Groups[0].Topics) == 0 || len(fetchResp.Groups[0].Topics[0].Partitions) == 0 {
		t.Fatal("no partitions in RequireStable=true response")
	}
	// Partition 2 has no offset in the transaction.
	for i, want := range []int16{kerr.UnstableOffsetCommit.Code, 0} {
		if ec := fetchResp.Groups[0].Topics[0].Partitions[i].ErrorCode; ec != want {
			t.Errorf("Test 1: partition %d: got error code %d, want %d", i, ec, want)
		}
	}

	// Test 2: OffsetFetch with RequireStable=false should succeed (even with pending txn)
	fetchReq.RequireStable = false
	kresp, err = rawClient.Broker(0).Request(ctx, &fetchReq)
	if err != nil {
		t.Fatalf("OffsetFetch RequireStable=false failed: %v", err)
	}
	fetchResp = kresp.(*kmsg.OffsetFetchResponse)
	if len(fetchResp.Groups) == 0 {
		t.Fatal("no groups in RequireStable=false response")
	}
	if fetchResp.Groups[0].ErrorCode != 0 {
		t.Errorf("Test 2: expected no group error, got error code %d", fetchResp.Groups[0].ErrorCode)
	}
	if len(fetchResp.Groups[0].Topics) == 0 || len(fetchResp.Groups[0].Topics[0].Partitions) == 0 {
		t.Fatal("no partitions in RequireStable=false response")
	}
	if ec := fetchResp.Groups[0].Topics[0].Partitions[0].ErrorCode; ec != 0 {
		t.Errorf("Test 2: expected no partition error, got error code %d", ec)
	}

	// Commit the transaction.
	endReq := kmsg.NewEndTxnRequest()
	endReq.TransactionalID = txnID
	endReq.ProducerID = pid
	endReq.ProducerEpoch = epoch
	endReq.Commit = true
	endResp, err := endReq.RequestWith(ctx, rawClient)
	if err != nil {
		t.Fatalf("EndTxn failed: %v", err)
	}
	if endResp.ErrorCode != 0 {
		t.Fatalf("EndTxn error: %v", kerr.ErrorForCode(endResp.ErrorCode))
	}
	// Test 3: OffsetFetch with RequireStable=true should now succeed
	fetchReq.RequireStable = true
	kresp, err = rawClient.Broker(0).Request(ctx, &fetchReq)
	if err != nil {
		t.Fatalf("OffsetFetch post-commit failed: %v", err)
	}
	fetchResp = kresp.(*kmsg.OffsetFetchResponse)
	if len(fetchResp.Groups) == 0 {
		t.Fatal("no groups in post-commit response")
	}
	if fetchResp.Groups[0].ErrorCode != 0 {
		t.Errorf("Test 3: expected no error after commit, got error code %d", fetchResp.Groups[0].ErrorCode)
	}
	if len(fetchResp.Groups[0].Topics) == 0 || len(fetchResp.Groups[0].Topics[0].Partitions) == 0 {
		t.Fatal("no partitions in post-commit response")
	}
	for i, want := range []int64{5, 0} {
		if offset := fetchResp.Groups[0].Topics[0].Partitions[i].Offset; offset != want {
			t.Errorf("partition %d: expected committed offset %d, got %d", i, want, offset)
		}
	}
}

// TestFirstMetadataPartitionErrors verifies that the client re-fetches metadata
// when the first metadata load returns per-partition errors (LEADER_NOT_AVAILABLE)
// on all partitions of a topic.
//
// This reproduces an issue where, on first metadata load, per-partition errors
// were not checked in the new-partitions code path (mergeTopicPartitions), so
// retryWhy was never populated and metadata was never re-fetched. This caused
// producers to stall indefinitely.
func TestFirstMetadataPartitionErrors(t *testing.T) {
	const testTopic = "foo"

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, testTopic),
	)

	ti := c.TopicInfo(testTopic)

	// Intercept metadata: the first request for our topic returns
	// LEADER_NOT_AVAILABLE on all partitions. The control is consumed
	// after handling one request, so subsequent requests are handled
	// normally by the cluster.
	c.ControlKey(int16(kmsg.Metadata), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		req := kreq.(*kmsg.MetadataRequest)

		if len(req.Topics) == 0 {
			c.KeepControl()
			return nil, nil, false
		}

		// First metadata request with topics: return
		// LEADER_NOT_AVAILABLE on all partitions.
		resp := req.ResponseKind().(*kmsg.MetadataResponse)

		soleBroker(c, resp, 0)

		st := kmsg.NewMetadataResponseTopic()
		st.Topic = kmsg.StringPtr(testTopic)
		st.TopicID = ti.TopicID
		sp := kmsg.NewMetadataResponseTopicPartition()
		sp.Partition = 0
		sp.ErrorCode = kerr.LeaderNotAvailable.Code
		sp.Leader = -1
		sp.LeaderEpoch = 0
		sp.Replicas = []int32{0}
		sp.ISR = []int32{0}
		st.Partitions = append(st.Partitions, sp)
		resp.Topics = append(resp.Topics, st)

		return resp, nil, true
	})

	cl, err := kgo.NewClient(
		kgo.DefaultProduceTopic(testTopic),
		kgo.SeedBrokers(c.ListenAddrs()...),
	)
	if err != nil {
		t.Fatal(err)
	}

	// The first produce triggers metadata for the topic. Since the first
	// metadata returns LEADER_NOT_AVAILABLE, there are no writable
	// partitions yet.
	//
	// Without the fix, metadata is never re-fetched (retryWhy is not
	// populated for new partitions with errors), so producing is stuck
	// until the default metadata max age (5m).
	//
	// With the fix, retryWhy is populated and metadata is internally
	// retried within ~250ms, getting valid partition data.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var lastErr error
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		lastErr = cl.ProduceSync(ctx, kgo.StringRecord("test")).FirstErr()
		if lastErr == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if lastErr != nil {
		t.Fatalf("produce never succeeded (metadata was likely not re-fetched after first load error): %v", lastErr)
	}
}

// TestMetadataLeaderNotInBrokers serves metadata that leads partition 0 with
// a broker it does not list, as #1526 reports Redpanda doing. fetchTopicMetadata must
// report the partition as LEADER_NOT_AVAILABLE so unkeyed records avoid it.
func TestMetadataLeaderNotInBrokers(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(2), SeedTopics(2, "t"))
	for p := range int32(2) {
		if err := c.MoveTopicPartition("t", p, p); err != nil {
			t.Fatal(err)
		}
	}

	cl := newPlainClient(t, c,
		kgo.DefaultProduceTopic("t"),
		kgo.RecordPartitioner(kgo.RoundRobinPartitioner()),
	)

	// Serve metadata that leads partition 0 with broker 0 but lists only
	// broker 1.
	canned := captureMetadata(t, cl, "t")
	canned.Brokers = slices.DeleteFunc(canned.Brokers, func(b kmsg.MetadataResponseBroker) bool { return b.NodeID == 0 })
	serveStaleMetadata(c, canned)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i := range 4 {
		r := kgo.StringRecord("v")
		if err := cl.ProduceSync(ctx, r).FirstErr(); err != nil {
			t.Fatalf("record %d on partition %d: %v", i, r.Partition, err)
		}
		if r.Partition != 1 {
			t.Fatalf("record %d went to partition %d, want 1: broker 0 is not in the broker list", i, r.Partition)
		}
	}
	if leader, _, err := cl.PartitionLeader("t", 0); leader != -1 || !errors.Is(err, kerr.LeaderNotAvailable) {
		t.Fatalf("partition 0 leader = %d, load error = %v; want -1, LEADER_NOT_AVAILABLE", leader, err)
	}
}

// TestIssue1331 verifies that the leaderEpoch=-1 "no leader" sentinel is never
// accepted as a partition's leader epoch, even when the leaderless window spans
// more than maxEpochRewinds (5) metadata refreshes.
//
// When a partition briefly loses its leader (e.g. every replica restarts in a
// full cluster bounce), the broker advertises leaderEpoch=-1. franz-go used to
// treat -1 < oldEpoch as a leader-epoch rewind and count it toward the
// maxEpochRewinds=5 valve; after 5 leaderless refreshes it would "keep the
// metadata to allow forward progress" and accept -1 as the partition's epoch.
// That clobbers the cursor's real epoch: a cursor at epoch -1 opts out of
// KIP-320 fencing, so migrateCursorTo skips OffsetForLeaderEpoch validation (a
// real truncation goes undetected) and the consumer fetches with
// currentLeaderEpoch -1 (never fenced) and stalls. The client must instead keep
// its last known real epoch and wait for a real leader to reappear.
func TestIssue1331(t *testing.T) {
	t.Parallel()
	const (
		testTopic = "foo"
		nrecs     = 5
	)

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, testTopic),
	)

	ti := c.TopicInfo(testTopic)
	pi := c.PartitionInfo(testTopic, 0)

	// Produce a few records so the partition has a real, non-negative leader
	// epoch for the consumer to consume and validate against.
	produceN(t, c, testTopic, nrecs)

	// Once armed, every metadata refresh for our topic reports the partition
	// as leaderless (leaderEpoch=-1) while keeping the leader reachable. We
	// count the refreshes so we can wait until the leaderless window has
	// clearly spanned past maxEpochRewinds (5).
	var (
		armed atomic.Bool
		fires atomic.Int64
	)
	c.ControlKey(int16(kmsg.Metadata), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if !armed.Load() {
			return nil, nil, false
		}
		req := kreq.(*kmsg.MetadataRequest)
		wants := len(req.Topics) == 0
		for _, rt := range req.Topics {
			if (rt.Topic != nil && *rt.Topic == testTopic) || rt.TopicID == ti.TopicID {
				wants = true
			}
		}
		if !wants {
			return nil, nil, false
		}
		fires.Add(1)

		resp := req.ResponseKind().(*kmsg.MetadataResponse)
		soleBroker(c, resp, pi.Leader)

		st := kmsg.NewMetadataResponseTopic()
		st.Topic = kmsg.StringPtr(testTopic)
		st.TopicID = ti.TopicID
		sp := kmsg.NewMetadataResponseTopicPartition()
		sp.Partition = 0
		sp.Leader = pi.Leader
		sp.LeaderEpoch = -1 // the "no leader" sentinel
		sp.Replicas = []int32{pi.Leader}
		sp.ISR = []int32{pi.Leader}
		st.Partitions = append(st.Partitions, sp)
		resp.Topics = append(resp.Topics, st)
		return resp, nil, true
	})

	// Refresh metadata frequently so the leaderless window spans many
	// refreshes quickly.
	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(testTopic),
		kgo.MetadataMaxAge(100*time.Millisecond),
		kgo.MetadataMinAge(20*time.Millisecond),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Consume the seeded records so the cursor has a real consumed epoch.
	for consumed := 0; consumed < nrecs; {
		fs := cl.PollFetches(ctx)
		if errs := fs.Errors(); errs != nil {
			t.Fatalf("consume error: %v", errs)
		}
		consumed += fs.NumRecords()
	}

	// Baseline: the client must have picked up a real (non-negative) leader
	// epoch. A -1 here means kfake / the client are not using leader epochs,
	// which would invalidate the test premise.
	if _, epoch, err := cl.PartitionLeader(testTopic, 0); err != nil || epoch < 0 {
		t.Fatalf("baseline PartitionLeader epoch = %d, err = %v; want a real non-negative epoch", epoch, err)
	}

	// A Metadata response below v9 can have a stale leader epoch, and
	// without OffsetForLeaderEpoch v2 we cannot validate an epoch, so a
	// client capped either way must not use the epoch. The poll waits for
	// the client to load the topic.
	v8 := kversion.Stable()
	v8.SetMaxKeyVersion(int16(kmsg.Metadata), 8)
	noOFLE := kversion.Stable()
	noOFLE.SetMaxKeyVersion(int16(kmsg.OffsetForLeaderEpoch), -1)
	for _, vs := range []*kversion.Versions{v8, noOFLE} {
		old := newPlainClient(t, c, kgo.ConsumeTopics(testTopic), kgo.MaxVersions(vs))
		if fs := old.PollFetches(ctx); fs.NumRecords() == 0 {
			t.Fatalf("a capped client consumed nothing: %v", fs.Errors())
		}
		if _, epoch, err := old.PartitionLeader(testTopic, 0); err != nil || epoch != -1 {
			t.Fatalf("capped, PartitionLeader epoch = %d, err = %v; want -1", epoch, err)
		}
	}

	// Arm the leaderless window and wait until it spans well past
	// maxEpochRewinds (5) refreshes.
	armed.Store(true)
	deadline := time.Now().Add(15 * time.Second)
	for fires.Load() < 8 {
		if time.Now().After(deadline) {
			t.Fatalf("metadata only refreshed %d times under the -1 window, want >= 8", fires.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}

	// The fix: -1 is never accepted, so the client keeps its real epoch.
	// Before the fix, the epoch is clobbered to -1 once the valve trips on
	// the 6th leaderless refresh.
	if _, epoch, err := cl.PartitionLeader(testTopic, 0); err != nil || epoch < 0 {
		t.Fatalf("during the leaderless window PartitionLeader epoch = %d, err = %v; want the real epoch kept (>= 0), not the -1 no-leader sentinel", epoch, err)
	}

	// Disarm and verify the consumer still makes forward progress: newly
	// produced records are consumed once a real leader epoch is reported again.
	armed.Store(false)
	prod, err := kgo.NewClient(
		kgo.DefaultProduceTopic(testTopic),
		kgo.SeedBrokers(c.ListenAddrs()...),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	for i := 0; i < nrecs; i++ {
		if err := prod.ProduceSync(ctx, kgo.StringRecord("after-"+strconv.Itoa(i))).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	for consumed := 0; consumed < nrecs; {
		fs := cl.PollFetches(ctx)
		if errs := fs.Errors(); errs != nil {
			t.Fatalf("post-window consume error: %v", errs)
		}
		consumed += fs.NumRecords()
	}
}

func TestRequestCachedMetadata(t *testing.T) {
	t.Parallel()
	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(2, "topic1", "topic2", "internal_topic"),
	)

	cl := newPlainClient(t, c,
		kgo.MetadataMinAge(5*time.Second),
	)

	ctx := context.Background()
	adm := kadm.NewClient(cl)

	// Mark internal_topic as internal via kfake-specific config.
	v := "true"
	if _, err := adm.AlterTopicConfigsState(ctx, []kadm.AlterConfig{
		{Name: "kfake.is_internal", Value: &v},
	}, "internal_topic"); err != nil {
		t.Fatal(err)
	}

	// Count metadata requests. This ControlKey returns handled=false,
	// so it observes without intercepting - any later ControlKey for
	// Metadata (e.g., in StaleCacheResilience) can still fire.
	var metadataRequests atomic.Int32
	c.ControlKey(int16(kmsg.Metadata), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		metadataRequests.Add(1)
		return nil, nil, false
	})

	metaReqForTopic := func(name string) *kmsg.MetadataRequest {
		req := kmsg.NewPtrMetadataRequest()
		rt := kmsg.NewMetadataRequestTopic()
		rt.Topic = kmsg.StringPtr(name)
		req.Topics = append(req.Topics, rt)
		return req
	}
	metaReqForTopicID := func(id [16]byte) *kmsg.MetadataRequest {
		req := kmsg.NewPtrMetadataRequest()
		rt := kmsg.NewMetadataRequestTopic()
		rt.TopicID = id
		req.Topics = append(req.Topics, rt)
		return req
	}
	assertCached := func(t *testing.T, req *kmsg.MetadataRequest) *kmsg.MetadataResponse {
		t.Helper()
		before := metadataRequests.Load()
		resp, err := cl.RequestCachedMetadata(ctx, req, 0)
		if err != nil {
			t.Fatalf("cached fetch: %v", err)
		}
		if metadataRequests.Load() != before {
			t.Fatalf("expected cached, got %d total (was %d)", metadataRequests.Load(), before)
		}
		return resp
	}

	t.Run("AllTopicsCaching", func(t *testing.T) {
		defer metadataRequests.Store(0)

		req := kmsg.NewPtrMetadataRequest()
		// nil Topics = all topics
		resp, err := cl.RequestCachedMetadata(ctx, req, 0)
		if err != nil {
			t.Fatalf("first all-topics fetch: %v", err)
		}

		if len(resp.Topics) != 3 {
			t.Fatalf("expected 3 topics, got %d", len(resp.Topics))
		}

		gotTopics := make(map[string]bool)
		for _, topic := range resp.Topics {
			if topic.Topic == nil {
				t.Fatal("topic name is nil")
			}
			gotTopics[*topic.Topic] = true
			var zeroID [16]byte
			if topic.TopicID == zeroID {
				t.Errorf("topic %s has zero TopicID", *topic.Topic)
			}
			if len(topic.Partitions) != 2 {
				t.Errorf("topic %s: expected 2 partitions, got %d", *topic.Topic, len(topic.Partitions))
			}
			// Verify IsInternal is set from kfake.is_internal config.
			if *topic.Topic == "internal_topic" && !topic.IsInternal {
				t.Error("internal_topic should be marked internal")
			}
			if (*topic.Topic == "topic1" || *topic.Topic == "topic2") && topic.IsInternal {
				t.Errorf("topic %s should not be internal", *topic.Topic)
			}
		}
		if !gotTopics["topic1"] || !gotTopics["topic2"] || !gotTopics["internal_topic"] {
			t.Fatalf("expected topic1, topic2, internal_topic, got %v", gotTopics)
		}

		if len(resp.Brokers) == 0 {
			t.Fatal("expected at least one broker")
		}

		if metadataRequests.Load() == 0 {
			t.Fatal("expected at least one metadata request")
		}

		// Second call within cache window should use cache.
		resp2 := assertCached(t, req)
		if len(resp2.Topics) != 3 {
			t.Fatalf("cached: expected 3 topics, got %d", len(resp2.Topics))
		}
	})

	t.Run("NoTopicsCaching", func(t *testing.T) {
		defer metadataRequests.Store(0)

		req := kmsg.NewPtrMetadataRequest()
		req.Topics = []kmsg.MetadataRequestTopic{} // empty = no topics

		// By this point the client already has broker info from previous
		// tests, so no-topics should not issue a metadata request at all.
		resp, err := cl.RequestCachedMetadata(ctx, req, 0)
		if err != nil {
			t.Fatalf("no-topics fetch: %v", err)
		}
		if len(resp.Brokers) == 0 {
			t.Fatal("expected brokers")
		}
		if resp.ControllerID < 0 {
			t.Fatal("expected valid controller ID")
		}

		// Second call should also not issue a request.
		resp2 := assertCached(t, req)
		if len(resp2.Brokers) == 0 {
			t.Fatal("cached: expected brokers")
		}
	})

	t.Run("TopicLookupCaching", func(t *testing.T) {
		ti := c.TopicInfo("topic1")
		if ti == nil {
			t.Fatal("topic1 not found in kfake")
		}
		for _, tt := range []struct {
			name string
			req  *kmsg.MetadataRequest
		}{
			{"ByName", metaReqForTopic("topic1")},
			{"ByTopicID", metaReqForTopicID(ti.TopicID)},
		} {
			t.Run(tt.name, func(t *testing.T) {
				defer metadataRequests.Store(0)
				resp, err := cl.RequestCachedMetadata(ctx, tt.req, 0)
				if err != nil {
					t.Fatal(err)
				}
				if len(resp.Topics) != 1 || resp.Topics[0].Topic == nil || *resp.Topics[0].Topic != "topic1" {
					t.Fatalf("expected 1 topic 'topic1', got %v", resp.Topics)
				}
				resp2 := assertCached(t, tt.req)
				if len(resp2.Topics) != 1 || *resp2.Topics[0].Topic != "topic1" {
					t.Fatal("cached: wrong topic")
				}
			})
		}
	})

	t.Run("TopicIDLookupUncached", func(t *testing.T) {
		defer metadataRequests.Store(0)

		// Create a new topic after the client's main metadata loop
		// has already run, so neither metaCache nor id2t know about it.
		if err := c.CreateTopic("newTopic", 1, nil); err != nil {
			t.Fatal(err)
		}

		ti := c.TopicInfo("newTopic")
		if ti == nil {
			t.Fatal("newTopic not found in kfake")
		}

		// Request newTopic by TopicID only  - not in any cache.
		idReq := metaReqForTopicID(ti.TopicID)

		resp, err := cl.RequestCachedMetadata(ctx, idReq, 0)
		if err != nil {
			t.Fatalf("uncached TopicID lookup: %v", err)
		}
		if len(resp.Topics) != 1 {
			t.Fatalf("expected 1 topic, got %d", len(resp.Topics))
		}
		if resp.Topics[0].Topic == nil || *resp.Topics[0].Topic != "newTopic" {
			t.Fatalf("expected newTopic, got %v", resp.Topics[0].Topic)
		}

		// Should have fetched from broker (at least 1 metadata request
		// for the ID resolution + potentially 1 for the name-based fetch).
		if metadataRequests.Load() < 1 {
			t.Fatal("expected at least one metadata request for uncached TopicID")
		}
	})

	// StaleCacheResilience verifies that the cache keeps an error answer
	// to a metadata re-fetch only until the entry expires. The flow:
	// 1. Cache topic1 metadata with a short TTL.
	// 2. Wait for the cache entry to expire.
	// 3. Intercept the next metadata request to return an error.
	// 4. Fetch: the error answer replaces the cached entry.
	// 5. Wait for the error entry to expire and fetch again: the fetch
	//    goes to the normal handler and succeeds.
	t.Run("StaleCacheResilience", func(t *testing.T) {
		defer metadataRequests.Store(0)

		req := metaReqForTopic("topic1")

		// Step 1: populate cache.
		_, err := cl.RequestCachedMetadata(ctx, req, 100*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}

		// Step 2: wait for expiry.
		time.Sleep(150 * time.Millisecond)

		// Step 3: intercept next metadata to return an error response.
		// This ControlKey is consumed after one use (no KeepControl).
		c.ControlKey(int16(kmsg.Metadata), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
			metaReq := kreq.(*kmsg.MetadataRequest)
			resp := metaReq.ResponseKind().(*kmsg.MetadataResponse)
			rt := kmsg.NewMetadataResponseTopic()
			rt.Topic = kmsg.StringPtr("topic1")
			rt.ErrorCode = kerr.UnknownServerError.Code
			resp.Topics = append(resp.Topics, rt)
			return resp, nil, true
		})

		// Step 4: fetch; the error answer replaces the cached entry.
		_, _ = cl.RequestCachedMetadata(ctx, req, 100*time.Millisecond)

		// Step 5: interceptor consumed, re-fetch goes to normal handler.

		time.Sleep(150 * time.Millisecond)
		resp, err := cl.RequestCachedMetadata(ctx, req, 100*time.Millisecond)
		if err != nil {
			t.Fatalf("fetch after failure: %v", err)
		}
		if len(resp.Topics) != 1 || *resp.Topics[0].Topic != "topic1" {
			t.Fatalf("expected topic1 after recovery, got %v", resp.Topics)
		}
	})

	// UnknownTopic verifies that requesting a non-existent topic by name
	// surfaces the broker's UnknownTopicOrPartition error in the response.
	t.Run("UnknownTopic", func(t *testing.T) {
		defer metadataRequests.Store(0)

		req := metaReqForTopic("no_such_topic")

		resp, err := cl.RequestCachedMetadata(ctx, req, 100*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.Topics) != 1 {
			t.Fatalf("expected 1 topic, got %d", len(resp.Topics))
		}
		if resp.Topics[0].ErrorCode != kerr.UnknownTopicOrPartition.Code {
			t.Fatalf("expected UnknownTopicOrPartition, got error code %d", resp.Topics[0].ErrorCode)
		}
	})

	// ShardEviction verifies that a sharded request error (e.g.
	// NotLeaderForPartition from ListOffsets) evicts the topic from the
	// metadata cache, causing the next RequestCachedMetadata call to
	// re-fetch from the broker rather than serving stale data.
	t.Run("ShardEviction", func(t *testing.T) {
		defer metadataRequests.Store(0)

		// Step 1: populate cache for topic1.
		req := metaReqForTopic("topic1")
		if _, err := cl.RequestCachedMetadata(ctx, req, 5*time.Second); err != nil {
			t.Fatal(err)
		}
		countAfterCache := metadataRequests.Load()

		// Step 2: fail one ListOffsets with NotLeaderForPartition,
		// which triggers maybeDeleteCachedMeta for the topic.
		c.Fault(Fault{
			Keys:  []kmsg.Key{kmsg.ListOffsets},
			Topic: "topic1",
			Err:   kerr.NotLeaderForPartition,
			Count: 1,
		})
		adm.ListStartOffsets(ctx, "topic1")

		// Step 3: the cache entry for topic1 should be evicted.
		// A new RequestCachedMetadata must re-fetch from the broker.
		resp, err := cl.RequestCachedMetadata(ctx, req, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if metadataRequests.Load() <= countAfterCache {
			t.Fatal("expected a new metadata request after shard eviction")
		}
		if len(resp.Topics) != 1 || *resp.Topics[0].Topic != "topic1" {
			t.Fatalf("expected topic1, got %v", resp.Topics)
		}
	})

	// Ensure a request for all topics is not served from a cache that a
	// topic was deleted from.
	t.Run("AllTopicsAfterPurge", func(t *testing.T) {
		defer metadataRequests.Store(0)
		all := kmsg.NewPtrMetadataRequest()
		all.Topics = nil
		before, err := cl.RequestCachedMetadata(ctx, all, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		cl.PurgeTopicsFromClient("topic1")
		after, err := cl.RequestCachedMetadata(ctx, all, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if len(after.Topics) != len(before.Topics) {
			t.Errorf("%d topics after a purge, want %d", len(after.Topics), len(before.Topics))
		}
	})
}

// Ensure every leader RequestCachedMetadata returns is in its Brokers, that
// a cached topic whose leader's broker left is fetched again, and that cached
// topics are returned without a fetch even when different metadata responses
// cached them.
func TestRequestCachedMetadataLeaderInBrokers(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(3))
	addrs := c.ListenAddrs()

	// Brokers 0, 1, and 2 with partition 0 led by 2 until gone is set, then
	// brokers 0 and 1 with partition 0 led by 0. Partition 1 has no leader,
	// which is not a leader that left: the cache hits below must not fetch.
	var gone atomic.Bool
	var topicRequests atomic.Int32
	c.ControlKey(int16(kmsg.Metadata), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := kreq.(*kmsg.MetadataRequest)
		resp := req.ResponseKind().(*kmsg.MetadataResponse)
		nodes, leader := []int32{0, 1, 2}, int32(2)
		if gone.Load() {
			nodes, leader = []int32{0, 1}, 0
		}
		for _, n := range nodes {
			host, port, _ := net.SplitHostPort(addrs[n])
			p, _ := strconv.Atoi(port)
			b := kmsg.NewMetadataResponseBroker()
			b.NodeID, b.Host, b.Port = n, host, int32(p)
			resp.Brokers = append(resp.Brokers, b)
		}
		if req.Topics != nil && len(req.Topics) == 0 {
			return resp, nil, true
		}
		topicRequests.Add(1)
		names := []string{"t1", "t2"}
		if req.Topics != nil {
			names = names[:0]
			for _, rt := range req.Topics {
				names = append(names, *rt.Topic)
			}
		}
		for _, name := range names {
			st := kmsg.NewMetadataResponseTopic()
			st.Topic = kmsg.StringPtr(name)
			sp := kmsg.NewMetadataResponseTopicPartition()
			sp.Leader = leader
			none := kmsg.NewMetadataResponseTopicPartition()
			none.Partition, none.Leader, none.ErrorCode = 1, -1, kerr.LeaderNotAvailable.Code
			st.Partitions = append(st.Partitions, sp, none)
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})

	cl := newPlainClient(t, c, kgo.MetadataMinAge(time.Minute))
	ctx := context.Background()

	check := func(limit time.Duration, fetches int32, topics ...string) {
		t.Helper()
		req := kmsg.NewPtrMetadataRequest() // no topics: all topics
		for _, topic := range topics {
			rt := kmsg.NewMetadataRequestTopic()
			rt.Topic = kmsg.StringPtr(topic)
			req.Topics = append(req.Topics, rt)
		}
		before := topicRequests.Load()
		resp, err := cl.RequestCachedMetadata(ctx, req, limit)
		if err != nil {
			t.Fatal(err)
		}
		if got := topicRequests.Load() - before; got != fetches {
			t.Errorf("topics %v: got %d metadata requests, expected %d", topics, got, fetches)
		}
		brokers := make(map[int32]bool)
		for _, b := range resp.Brokers {
			brokers[b.NodeID] = true
		}
		for _, rt := range resp.Topics {
			for _, p := range rt.Partitions {
				if p.Leader >= 0 && !brokers[p.Leader] {
					t.Errorf("topics %v: %s leader %d is not in the returned brokers", topics, *rt.Topic, p.Leader)
				}
				if gone.Load() && p.Leader == 2 {
					t.Errorf("topics %v: %s leader 2 is gone", topics, *rt.Topic)
				}
			}
		}
	}

	check(time.Hour, 1) // caches t1 and t2, led by 2

	// Ping is a brokers only request: broker 2 leaves cl.brokers, and the
	// cache still says 2 leads t1 and t2.
	gone.Store(true)
	if err := cl.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	check(time.Hour, 1, "t1")       // recaches t1, led by 0
	check(time.Hour, 1)             // t2 is still led by 2: recaches all topics
	check(time.Nanosecond, 1, "t2") // recaches t2 by itself

	// Topics cached by different responses need no fetch, and a partial
	// hit fetches every topic asked for.
	check(time.Hour, 0, "t1", "t2")
	check(time.Hour, 1, "t1", "t3")
	check(time.Hour, 0)

	// Broker 2 leads again, then the fetch for a miss drops it.
	gone.Store(false)
	check(time.Nanosecond, 1) // recaches all topics, led by 2
	gone.Store(true)
	check(time.Hour, 1, "t1", "t4") // t4 is a miss: fetches t1 with it, led by 0
}

func TestKadmCachedMetadata(t *testing.T) {
	t.Parallel()
	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(2, "t1", "t2", "t_internal"),
	)

	cl := newPlainClient(t, c,
		kgo.MetadataMinAge(time.Hour),
		kgo.MetadataMaxAge(time.Hour),
	)

	ctx := context.Background()
	adm := kadm.NewClient(cl)

	// Mark t_internal as internal via kfake-specific config.
	v := "true"
	if _, err := adm.AlterTopicConfigsState(ctx, []kadm.AlterConfig{
		{Name: "kfake.is_internal", Value: &v},
	}, "t_internal"); err != nil {
		t.Fatal(err)
	}

	var metadataRequests atomic.Int32
	c.ControlKey(int16(kmsg.Metadata), func(_ kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		metadataRequests.Add(1)
		return nil, nil, false
	})

	t.Run("MetadataAllTopics", func(t *testing.T) {
		defer metadataRequests.Store(0)

		m, err := adm.Metadata(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(m.Topics) != 3 {
			t.Fatalf("expected 3 topics, got %d: %v", len(m.Topics), m.Topics.Names())
		}
		for _, td := range m.Topics {
			var zeroID kadm.TopicID
			if td.ID == zeroID {
				t.Errorf("topic %s has zero ID", td.Topic)
			}
		}
	})

	t.Run("ListTopicsFiltersInternal", func(t *testing.T) {
		defer metadataRequests.Store(0)

		topics, err := adm.ListTopics(ctx)
		if err != nil {
			t.Fatal(err)
		}
		// t1 and t2 are not internal, should be present.
		if !topics.Has("t1") || !topics.Has("t2") {
			t.Fatalf("expected t1 and t2, got %v", topics.Names())
		}
		// t_internal should be filtered out by ListTopics.
		if topics.Has("t_internal") {
			t.Fatal("t_internal should be filtered by ListTopics")
		}
	})

	t.Run("BrokerMetadata", func(t *testing.T) {
		defer metadataRequests.Store(0)

		m, err := adm.BrokerMetadata(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(m.Brokers) == 0 {
			t.Fatal("expected brokers")
		}
	})

	t.Run("CachingReducesRequests", func(t *testing.T) {
		defer metadataRequests.Store(0)

		// First call.
		_, err := adm.Metadata(ctx)
		if err != nil {
			t.Fatal(err)
		}
		countAfterFirst := metadataRequests.Load()

		// Second call should be cached.
		_, err = adm.Metadata(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if metadataRequests.Load() != countAfterFirst {
			t.Fatalf("expected cached, got %d total (was %d)", metadataRequests.Load(), countAfterFirst)
		}
	})

	t.Run("CreateDeleteTopics", func(t *testing.T) {
		defer metadataRequests.Store(0)

		list := func(topics ...string) kadm.TopicDetails {
			t.Helper()
			ts, err := adm.ListTopics(ctx, topics...)
			if err != nil {
				t.Fatal(err)
			}
			return ts
		}

		// Ensure missing topics asked for by name are not listed with all
		// topics, and do not stay missing once we create them.
		list()
		list("t3", "t4")
		if ts := list(); len(ts) != 2 {
			t.Fatalf("all topics are %v, want t1 and t2", ts.Names())
		}
		if _, err := adm.CreateTopics(ctx, 1, 1, nil, "t3", "t4"); err != nil {
			t.Fatal(err)
		}
		if !list("t3").Has("t3") {
			t.Fatal("t3 is missing after we created it")
		}
		if !list().Has("t4") {
			t.Fatal("all topics are missing t4 after we created it")
		}

		// Ensure a topic stays in all topics, with its new partitions, after
		// we add partitions to it.
		if _, err := adm.CreatePartitions(ctx, 1, "t4"); err != nil {
			t.Fatal(err)
		}
		if ps := list()["t4"].Partitions; len(ps) != 2 {
			t.Fatalf("all topics list t4 with %d partitions, want 2", len(ps))
		}

		// Ensure a cached topic does not outlive our delete of it.
		if _, err := adm.DeleteTopics(ctx, "t3", "t4"); err != nil {
			t.Fatal(err)
		}
		if list("t3").Has("t3") {
			t.Fatal("t3 exists after we deleted it")
		}
		if list().Has("t4") {
			t.Fatal("all topics have t4 after we deleted it")
		}
	})
}

// TestIssue1217 verifies that batches are "poisoned" when a produce response
// returns REQUEST_TIMED_OUT or NOT_ENOUGH_REPLICAS_AFTER_APPEND. When
// poisoned, the batch retries past the normal RecordRetries limit and cannot
// be canceled via context cancellation. This prevents data loss when the
// broker state is uncertain.
func TestIssue1217(t *testing.T) {
	t.Parallel()
	const testTopic = "foo"

	c := newCluster(t,
		NumBrokers(1),
		SleepOutOfOrder(),
		SeedTopics(1, testTopic),
	)

	produceErr := func(kreq kmsg.Request, errCode int16) (kmsg.Response, error, bool) {
		req := kreq.(*kmsg.ProduceRequest)
		resp := req.ResponseKind().(*kmsg.ProduceResponse)
		st := kmsg.NewProduceResponseTopic()
		st.Topic = req.Topics[0].Topic
		st.TopicID = req.Topics[0].TopicID
		sp := kmsg.NewProduceResponseTopicPartition()
		sp.Partition = req.Topics[0].Partitions[0].Partition
		sp.ErrorCode = errCode
		st.Partitions = append(st.Partitions, sp)
		resp.Topics = append(resp.Topics, st)
		return resp, nil, true
	}

	newClient := func(opts ...kgo.Opt) *kgo.Client {
		t.Helper()
		cl, err := kgo.NewClient(append([]kgo.Opt{
			kgo.SeedBrokers(c.ListenAddrs()...),
			kgo.DefaultProduceTopic(testTopic),
			kgo.RetryBackoffFn(func(int) time.Duration { return 10 * time.Millisecond }),
			kgo.MetadataMinAge(10 * time.Millisecond),
		}, opts...)...)
		if err != nil {
			t.Fatal(err)
		}
		return cl
	}

	// With RecordRetries(1), the producer normally gives up after 1 retry.
	// After a poison error, retries bypass the limit. Flow:
	//   attempt 1: return poison error
	//   attempt 2: return NOT_LEADER_FOR_PARTITION (retriable)
	//   attempt 3: let kfake handle normally (success)
	for _, poisonErr := range []struct {
		name string
		code int16
	}{
		{"request_timed_out", kerr.RequestTimedOut.Code},
		{"not_enough_replicas_after_append", kerr.NotEnoughReplicasAfterAppend.Code},
	} {
		t.Run(poisonErr.name, func(t *testing.T) {
			var attempt atomic.Int32
			c.ControlKey(int16(kmsg.Produce), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
				c.KeepControl()
				switch attempt.Add(1) {
				case 1:
					return produceErr(kreq, poisonErr.code)
				case 2:
					return produceErr(kreq, kerr.NotLeaderForPartition.Code)
				default:
					return nil, nil, false
				}
			})

			cl := newClient(kgo.RecordRetries(1))
			defer cl.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			if err := cl.ProduceSync(ctx, kgo.StringRecord("poison-test")).FirstErr(); err != nil {
				t.Fatalf("produce should have succeeded after retries, got: %v", err)
			}
			if a := attempt.Load(); a < 3 {
				t.Fatalf("expected at least 3 produce attempts, got %d", a)
			}
		})
	}

	// After REQUEST_TIMED_OUT, repeated metadata load errors (triggering
	// bumpRepeatedLoadErr) should NOT fail the poisoned batch, even past
	// the RecordRetries limit.
	t.Run("load_errors_do_not_fail_poisoned_batch", func(t *testing.T) {
		ti := c.TopicInfo(testTopic)

		// The poison retries on the produce backoff without touching
		// metadata; the NOT_LEADER on the next attempt sends the
		// poisoned batch through metadata.
		var produceAttempt atomic.Int32
		c.ControlKey(int16(kmsg.Produce), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
			c.KeepControl()
			switch produceAttempt.Add(1) {
			case 1:
				return produceErr(kreq, kerr.RequestTimedOut.Code)
			case 2:
				return produceErr(kreq, kerr.NotLeaderForPartition.Code)
			default:
				return nil, nil, false
			}
		})

		// Metadata then returns LEADER_NOT_AVAILABLE to trigger
		// bumpRepeatedLoadErr, more times than RecordRetries(1), to
		// verify the limit is bypassed.
		var metadataErrors atomic.Int32
		c.ControlKey(int16(kmsg.Metadata), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
			c.KeepControl()
			req := kreq.(*kmsg.MetadataRequest)
			if produceAttempt.Load() < 1 || len(req.Topics) == 0 {
				return nil, nil, false
			}
			if metadataErrors.Add(1) > 3 {
				return nil, nil, false
			}
			resp := req.ResponseKind().(*kmsg.MetadataResponse)
			soleBroker(c, resp, 0)
			st := kmsg.NewMetadataResponseTopic()
			st.Topic = kmsg.StringPtr(testTopic)
			st.TopicID = ti.TopicID
			sp := kmsg.NewMetadataResponseTopicPartition()
			sp.Partition = 0
			sp.ErrorCode = kerr.LeaderNotAvailable.Code
			sp.Leader = -1
			sp.Replicas = []int32{0}
			sp.ISR = []int32{0}
			st.Partitions = append(st.Partitions, sp)
			resp.Topics = append(resp.Topics, st)
			return resp, nil, true
		})

		cl := newClient(kgo.RecordRetries(1))
		defer cl.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		if err := cl.ProduceSync(ctx, kgo.StringRecord("load-err-test")).FirstErr(); err != nil {
			t.Fatalf("produce should have survived load errors, got: %v", err)
		}
		if m := metadataErrors.Load(); m < 3 {
			t.Fatalf("expected at least 3 metadata errors, got %d", m)
		}
	})

	// After REQUEST_TIMED_OUT, canceling the record context should NOT
	// cancel the batch. The context is canceled after the first response
	// so that tryAddBatch sees the canceled context when building the
	// next produce request. Without the fix, tryAddBatch calls
	// maybeFailErr which detects the canceled context and fails the batch.
	t.Run("context_cancel_does_not_abort_poisoned_batch", func(t *testing.T) {
		var attempt atomic.Int32
		attemptOneDone := make(chan struct{})
		c.ControlKey(int16(kmsg.Produce), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
			c.KeepControl()
			if attempt.Add(1) == 1 {
				defer close(attemptOneDone)
				return produceErr(kreq, kerr.RequestTimedOut.Code)
			}
			return nil, nil, false
		})

		cl := newClient()
		defer cl.Close()

		recordCtx, recordCancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- cl.ProduceSync(recordCtx, kgo.StringRecord("cancel-test")).FirstErr()
		}()

		// Wait for the broker to process attempt 1 (REQUEST_TIMED_OUT),
		// then cancel the context. The client will process the response
		// (setting canFailFromLoadErrs=true) and then build the retry
		// request via tryAddBatch, which checks the context.
		<-attemptOneDone
		recordCancel()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("produce should have succeeded despite context cancel, got: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for produce to complete")
		}
		if a := attempt.Load(); a < 2 {
			t.Fatalf("expected at least 2 produce attempts, got %d", a)
		}
	})
}

// TestIssue1245 verifies that idle connections are not reused after
// connIdleTimeout has elapsed. PR #1245 adds a check in loadConnection
// so that a connection idle for longer than connIdleTimeout is killed
// and a new connection is established, rather than reusing the stale one.
//
// The test is designed to exercise the loadConnection idle check rather
// than the background reap loop. With ConnIdleTimeout of 200ms, the reap
// loop ticks at t=200ms, 400ms, ... from client creation. The first
// produce fires immediately (~t=10ms), so the produce connection's
// lastRead/lastWrite is ~t=10ms. At the t=200ms reap tick the connection
// has been idle for only ~190ms which is NOT > 200ms, so it is not
// reaped. The second produce fires at ~t=310ms (idleTimeout + 100ms
// after the first produce returns), well before the t=400ms reap tick.
// At this point the produce connection has been idle for ~300ms > 200ms,
// so loadConnection's isIdleTimeout check catches it and creates a new
// connection.
func TestIssue1245(t *testing.T) {
	t.Parallel()
	const testTopic = "foo"

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, testTopic),
	)

	// Track the number of new broker connections.
	connects := new(atomic.Int32)

	idleTimeout := 200 * time.Millisecond

	cl := newPlainClient(t, c,
		kgo.DefaultProduceTopic(testTopic),
		kgo.ConnIdleTimeout(idleTimeout),
		kgo.ProducerLinger(0),
		// Set metadata min and max age to 1hr so that no background
		// metadata refreshes create or reuse connections during the test.
		kgo.MetadataMinAge(time.Hour),
		kgo.MetadataMaxAge(time.Hour),
		kgo.WithHooks(&connCountHook{connects}),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// First produce: fires immediately after client creation (~t=10ms),
	// establishing a produce connection whose lastRead/lastWrite is set
	// to approximately now.
	if err := cl.ProduceSync(ctx, kgo.StringRecord("msg-1")).FirstErr(); err != nil {
		t.Fatalf("first produce failed: %v", err)
	}

	connectsAfterFirst := connects.Load()
	if connectsAfterFirst == 0 {
		t.Fatal("expected at least 1 connection after first produce")
	}

	// Sleep idleTimeout + 100ms. This is timed so that:
	// - The reap loop at t=200ms sees the produce connection idle for
	//   ~190ms (NOT > 200ms), so it does NOT reap it.
	// - The second produce fires at ~t=310ms, well before the t=400ms
	//   reap tick.
	// - At ~t=310ms the produce connection has been idle for ~300ms >
	//   200ms, so loadConnection's isIdleTimeout check catches it and
	//   forces a new connection to be created.
	time.Sleep(idleTimeout + 100*time.Millisecond)

	// Second produce: loadConnection detects the idle produce connection,
	// kills it, and creates a new one.
	if err := cl.ProduceSync(ctx, kgo.StringRecord("msg-2")).FirstErr(); err != nil {
		t.Fatalf("second produce failed: %v", err)
	}

	// OnBrokerConnect is only called for new connections, so any increase
	// in the counter means a new connection was established.
	if connects.Load() <= connectsAfterFirst {
		t.Fatal("second produce reused the same connection; expected a new connection to be created")
	}
}

// TestIssue1248 verifies that closing a client whose parent context is
// already canceled does not race. LeaveGroupContext can return early via
// ctx.Done() while its goroutine is still running stopSession ->
// allSources(reset). Without the fix, killSessionOnClose calls
// session.kill() concurrently, racing on fetchSession fields. Run with
// -race to detect.
//
// Each cancel also lands while a heartbeat is in flight, which must not call
// OnPartitionsLost: the client is closing, so the group revokes.
func TestIssue1248(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(1), SeedTopics(1, "t1248"))

	// Produce records for the consumer.
	produceN(t, c, "t1248", 10)

	// Run multiple iterations to increase the chance of the race
	// detector catching the concurrent reset()/kill() access.
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		var lost atomic.Bool
		cl := newPlainClient(t, c,
			kgo.WithContext(ctx),
			kgo.ConsumerGroup("g1248-"+strconv.Itoa(i)),
			kgo.ConsumeTopics("t1248"),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			kgo.FetchMaxWait(250*time.Millisecond),
			kgo.HeartbeatInterval(50*time.Millisecond),
			kgo.OnPartitionsLost(func(context.Context, *kgo.Client, map[string][]int32) { lost.Store(true) }),
		)

		// Poll until we get records, establishing fetch sessions.
		pollCtx, pollCancel := context.WithTimeout(context.Background(), 5*time.Second)
		for {
			fs := cl.PollFetches(pollCtx)
			if pollCtx.Err() != nil {
				pollCancel()
				t.Fatal("timed out waiting for records")
			}
			if fs.NumRecords() > 0 {
				break
			}
		}
		pollCancel()

		// Hold the next heartbeat until the cancel.
		heartbeating := make(chan struct{})
		c.ControlKey(int16(kmsg.Heartbeat), func(kmsg.Request) (kmsg.Response, error, bool) {
			c.DropControl()
			close(heartbeating)
			c.SleepControl(func() { <-ctx.Done() })
			return nil, nil, false
		})
		select {
		case <-heartbeating:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for a heartbeat")
		}

		// Cancel the client context, then Close. LeaveGroupContext
		// returns immediately via ctx.Done() while its goroutine is
		// still running stopSession -> reset(). Concurrently,
		// killSessionOnClose calls session.kill().
		cancel()
		cl.Close()
		if lost.Load() {
			t.Fatalf("iteration %d: a heartbeat in flight at the cancel called OnPartitionsLost", i)
		}
	}
}

// TestDeleteRecordsThenProduce verifies that producing after deleting all
// records does not panic. trimLeft must properly clean up segment state
// so that a subsequent pushBatch works correctly.
func TestDeleteRecordsThenProduce(t *testing.T) {
	t.Parallel()
	const topic = "delete-then-produce"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))

	cl := newPlainClient(t, c,
		kgo.DefaultProduceTopic(topic),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Step 1: Produce some records to create batches.
	for i := 0; i < 5; i++ {
		if err := cl.ProduceSync(ctx, kgo.StringRecord("v")).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	// Step 2: Delete all records; -1 sets logStartOffset to the high
	// watermark, and trimLeft removes all batches and segment files.
	if err := c.DeleteRecords(topic, 0, -1); err != nil {
		t.Fatalf("delete records: %v", err)
	}

	// Step 3: Produce again. Before the fix, pushBatch would panic with
	// "index out of range" accessing stale segment state.
	for i := 0; i < 5; i++ {
		if err := cl.ProduceSync(ctx, kgo.StringRecord("v")).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
}

// connCountHook implements HookBrokerConnect to count new connections.
type connCountHook struct {
	connects *atomic.Int32
}

func (h *connCountHook) OnBrokerConnect(_ kgo.BrokerMetadata, _ time.Duration, _ net.Conn, err error) {
	if err == nil {
		h.connects.Add(1)
	}
}

// TestIssue1281 verifies that kfake accepts an idempotent produce for an
// unknown (PID, epoch) pair, implicitly creating producer state on demand.
// Apache Kafka and Redpanda do this; prior to the fix kfake returned
// INVALID_TXN_STATE.
func TestIssue1281(t *testing.T) {
	t.Parallel()
	topic := "t-issue-1281"

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	v := kversion.Stable()
	v.SetMaxKeyVersion(0, 9) // Produce v9: uses topic names, not topic IDs
	cl := newPlainClient(t, c, kgo.MaxVersions(v))
	ctx := context.Background()

	makeBatch := func(pid int64, epoch int16, seq int32, numRecs int32) []byte {
		var recs []byte
		for i := range numRecs {
			rec := kmsg.Record{
				Key:            []byte("k"),
				Value:          []byte("v"),
				TimestampDelta: i,
				OffsetDelta:    i,
			}
			rec.Length = int32(len(rec.AppendTo(nil)) - 1)
			recs = append(recs, rec.AppendTo(nil)...)
		}
		now := time.Now().UnixMilli()
		batch := kmsg.RecordBatch{
			PartitionLeaderEpoch: -1,
			Magic:                2,
			Attributes:           0,
			LastOffsetDelta:      numRecs - 1,
			FirstTimestamp:       now,
			MaxTimestamp:         now,
			ProducerID:           pid,
			ProducerEpoch:        epoch,
			FirstSequence:        seq,
			NumRecords:           numRecs,
			Records:              recs,
		}
		raw := batch.AppendTo(nil)
		batch.Length = int32(len(raw) - 12)
		raw = batch.AppendTo(nil)
		batch.CRC = int32(crc32.Checksum(raw[21:], crc32.MakeTable(crc32.Castagnoli)))
		return batch.AppendTo(nil)
	}

	produce := func(batchBytes []byte) int16 {
		req := kmsg.NewProduceRequest()
		req.Version = 3
		req.Acks = -1
		req.TimeoutMillis = 5000
		rt := kmsg.NewProduceRequestTopic()
		rt.Topic = topic
		rp := kmsg.NewProduceRequestTopicPartition()
		rp.Partition = 0
		rp.Records = batchBytes
		rt.Partitions = append(rt.Partitions, rp)
		req.Topics = append(req.Topics, rt)
		kresp, err := cl.Broker(0).Request(ctx, &req)
		if err != nil {
			t.Fatalf("produce: %v", err)
		}
		resp := kresp.(*kmsg.ProduceResponse)
		return resp.Topics[0].Partitions[0].ErrorCode
	}

	// KAFKA-15591 accepts only a first sequence of zero from an unknown
	// producer if the partition's log has never held a record, so seed the
	// log with a non-idempotent batch first.
	if errCode := produce(makeBatch(-1, -1, -1, 1)); errCode != 0 {
		t.Fatalf("seeding the log: %v", kerr.ErrorForCode(errCode))
	}

	// Unknown PID 1000 epoch 2, non-zero firstSeq=10: should be accepted.
	errCode := produce(makeBatch(1000, 2, 10, 3))
	if errCode != 0 {
		t.Fatalf("expected success for unknown PID first produce, got: %v", kerr.ErrorForCode(errCode))
	}

	// Wrong sequence: PID is now known with nextSeq=13, send seq=99.
	errCode = produce(makeBatch(1000, 2, 99, 1))
	if errCode != kerr.OutOfOrderSequenceNumber.Code {
		t.Fatalf("expected OOOSN for wrong seq, got: %v", kerr.ErrorForCode(errCode))
	}

	// Correct sequence: nextSeq=13, send seq=13.
	errCode = produce(makeBatch(1000, 2, 13, 2))
	if errCode != 0 {
		t.Fatalf("expected success for correct seq, got: %v", kerr.ErrorForCode(errCode))
	}
}

// TestIssue1296 verifies that ClientSoftwareName/Version is sent on every new
// broker connection, not only the first. Without the fix, the per-broker
// version cache let kgo skip ApiVersions on subsequent connections, so any
// non-first connection (e.g. fetch/produce/group when a different typed
// connection already opened to the same broker) registered as "unknown"
// software on the broker side. This breaks KIP-714 client-metric matching.
func TestIssue1296(t *testing.T) {
	t.Parallel()

	const (
		topic       = "t1296"
		softwareNm  = "issue1296-client"
		softwareVer = "v9.9.9"
	)

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))

	type seen struct {
		name    string
		version string
	}
	var (
		mu   sync.Mutex
		reqs []seen
	)
	c.ControlKey(int16(kmsg.ApiVersions), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := kreq.(*kmsg.ApiVersionsRequest)
		mu.Lock()
		reqs = append(reqs, seen{req.ClientSoftwareName, req.ClientSoftwareVersion})
		mu.Unlock()
		return nil, nil, false // observe only; let the cluster respond normally
	})

	// Count broker connections so we can assert that ApiVersions was sent
	// on every connection (not just the first to each broker).
	connects := new(atomic.Int32)

	cl := newPlainClient(t, c,
		kgo.SoftwareNameAndVersion(softwareNm, softwareVer),
		kgo.ConsumerGroup("g1296"),
		kgo.ConsumeTopics(topic),
		kgo.DefaultProduceTopic(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.WithHooks(&connCountHook{connects}),
	)

	// Produce a record to force a produce connection to the (sole) broker.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := cl.ProduceSync(ctx, kgo.StringRecord("v")).FirstErr(); err != nil {
		t.Fatal(err)
	}

	// Poll fetches to force a fetch connection to the same broker, and to
	// drive group-coordinator traffic (FindCoordinator on cxnNormal,
	// JoinGroup/SyncGroup/Heartbeat on cxnGroup).
	pollCtx, pollCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer pollCancel()
	for {
		fs := cl.PollFetches(pollCtx)
		if pollCtx.Err() != nil {
			t.Fatal("timed out waiting for records")
		}
		if errs := fs.Errors(); len(errs) > 0 {
			t.Fatalf("poll errors: %v", errs)
		}
		if fs.NumRecords() > 0 {
			break
		}
	}

	mu.Lock()
	defer mu.Unlock()

	// Every connection setup sends ApiVersions, and each must carry our
	// configured software name and version. Reusing the same broker via a
	// different typed connection (cxnNormal/cxnProduce/cxnFetch/cxnGroup)
	// must not skip the request -- otherwise the broker registers that
	// connection as software=unknown and KIP-714 metric matching breaks.
	gotConnects := int(connects.Load())
	if len(reqs) != gotConnects {
		t.Fatalf("ApiVersions sent %d times across %d broker connections; expected one per connection. Reqs: %+v",
			len(reqs), gotConnects, reqs)
	}
	if len(reqs) < 2 {
		t.Fatalf("expected at least 2 ApiVersions requests across multiple connections, got %d", len(reqs))
	}
	for i, r := range reqs {
		if r.name != softwareNm || r.version != softwareVer {
			t.Errorf("ApiVersions #%d: got SoftwareName=%q SoftwareVersion=%q; want %q/%q",
				i, r.name, r.version, softwareNm, softwareVer)
		}
	}
}

// TestDescribeTopicPartitionsCursor verifies KIP-966 pagination:
// ResponsePartitionLimit caps the number of partitions per response and
// NextCursor is set to the next un-emitted (topic, partition) pair. A
// client walking the cursor should see every partition exactly once.
// Also verifies that mid-topic cursors and bad cursor-topic combinations
// behave correctly, and that the ELR lists are empty rather than null: the
// Java client reads them unchecked.
func TestDescribeTopicPartitionsCursor(t *testing.T) {
	t.Parallel()

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(3, "a"),
		SeedTopics(5, "b"),
		SeedTopics(2, "c"),
	)

	cl := newPlainClient(t, c)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Walk all topics with a small limit; accumulate (topic,partition)
	// pairs and verify we see every partition exactly once in sorted
	// order.
	type tp struct {
		t string
		p int32
	}
	var got []tp
	var cursor *kmsg.DescribeTopicPartitionsRequestCursor
	for range 20 {
		req := kmsg.NewPtrDescribeTopicPartitionsRequest()
		req.ResponsePartitionLimit = 2
		req.Cursor = cursor

		kresp, err := cl.Broker(0).Request(ctx, req)
		if err != nil {
			t.Fatalf("request: %v", err)
		}
		resp := kresp.(*kmsg.DescribeTopicPartitionsResponse)
		for _, rt := range resp.Topics {
			if rt.ErrorCode != 0 {
				t.Fatalf("topic %q err %v", *rt.Topic, kerr.ErrorForCode(rt.ErrorCode))
			}
			for _, rp := range rt.Partitions {
				got = append(got, tp{*rt.Topic, rp.Partition})
				if rp.EligibleLeaderReplicas == nil || rp.LastKnownELR == nil {
					t.Errorf("topic %q partition %d: null ELR lists", *rt.Topic, rp.Partition)
				}
			}
		}
		if resp.NextCursor == nil {
			break
		}
		nc := kmsg.NewDescribeTopicPartitionsRequestCursor()
		nc.Topic = resp.NextCursor.Topic
		nc.Partition = resp.NextCursor.Partition
		cursor = &nc
	}

	want := []tp{
		{"a", 0}, {"a", 1}, {"a", 2},
		{"b", 0}, {"b", 1}, {"b", 2}, {"b", 3}, {"b", 4},
		{"c", 0}, {"c", 1},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d partitions, want %d; got=%v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("partition %d: got %v want %v", i, got[i], want[i])
		}
	}

	// Cursor mid-topic: start at (b, 3) listing only b - expect b3, b4.
	req := kmsg.NewPtrDescribeTopicPartitionsRequest()
	req.ResponsePartitionLimit = 10
	rt := kmsg.NewDescribeTopicPartitionsRequestTopic()
	rt.Topic = "b"
	req.Topics = append(req.Topics, rt)
	cur := kmsg.NewDescribeTopicPartitionsRequestCursor()
	cur.Topic = "b"
	cur.Partition = 3
	req.Cursor = &cur

	kresp, err := cl.Broker(0).Request(ctx, req)
	if err != nil {
		t.Fatalf("mid-cursor request: %v", err)
	}
	resp := kresp.(*kmsg.DescribeTopicPartitionsResponse)
	if len(resp.Topics) != 1 || *resp.Topics[0].Topic != "b" {
		t.Fatalf("expected 1 topic b, got %v", resp.Topics)
	}
	parts := resp.Topics[0].Partitions
	if len(parts) != 2 || parts[0].Partition != 3 || parts[1].Partition != 4 {
		t.Fatalf("expected b[3,4], got %v", parts)
	}

	// Cursor topic not in explicit topic list: every requested topic is
	// INVALID_REQUEST.
	req = kmsg.NewPtrDescribeTopicPartitionsRequest()
	rt = kmsg.NewDescribeTopicPartitionsRequestTopic()
	rt.Topic = "a"
	req.Topics = append(req.Topics, rt)
	cur = kmsg.NewDescribeTopicPartitionsRequestCursor()
	cur.Topic = "b"
	cur.Partition = 0
	req.Cursor = &cur

	kresp, err = cl.Broker(0).Request(ctx, req)
	if err != nil {
		t.Fatalf("bad cursor request: %v", err)
	}
	resp = kresp.(*kmsg.DescribeTopicPartitionsResponse)
	if len(resp.Topics) != 1 || *resp.Topics[0].Topic != "a" || resp.Topics[0].ErrorCode != kerr.InvalidRequest.Code {
		t.Fatalf("bad cursor: got %+v, want topic a with INVALID_REQUEST", resp.Topics)
	}
}

// TestIssue1330 verifies the share-state coordinator (FindCoordinator type 2)
// rejects keys that are not groupId:topicId:partition triplets with
// INVALID_REQUEST, matching the real broker. kfake previously accepted any key,
// so the #1330 mis-routing passed every kfake test yet failed a real broker.
func TestIssue1330(t *testing.T) {
	t.Parallel()
	c := newCluster(t)
	cl := newPlainClient(t, c)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// A key is groupId:topicId:partition, parsed as Kafka does.
	want := map[string]error{
		"hello-share":                                   kerr.InvalidRequest, // a bare group id, as the #1330 bug sent
		"hello-share:nT3i4OXyR0mr0my1RZx9pQ:0":          nil,
		"hello-share:nT3i4OXyR0mr0my1RZx9pQ:0:":         nil,                 // trailing empty tokens are dropped
		"hello-share:nT3i4OXyR0mr0my1RZx9pQ:4294967296": kerr.InvalidRequest, // not a 32-bit partition
		"hello-share:not-a-topic-id:0":                  kerr.InvalidRequest,
	}

	req := kmsg.NewPtrFindCoordinatorRequest()
	req.CoordinatorType = 2 // share
	for key := range want {
		req.CoordinatorKeys = append(req.CoordinatorKeys, key)
	}
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatalf("FindCoordinator: %v", err)
	}
	if len(resp.Coordinators) != len(want) {
		t.Fatalf("expected %d coordinators, got %d", len(want), len(resp.Coordinators))
	}
	for _, co := range resp.Coordinators {
		w, ok := want[co.Key]
		if !ok {
			t.Errorf("unexpected coordinator entry for %q", co.Key)
			continue
		}
		if got := kerr.ErrorForCode(co.ErrorCode); got != w {
			t.Errorf("%q: got %v, want %v", co.Key, got, w)
		}
		// Kafka names a real broker on success and node -1 on an error.
		if (w == nil) != (co.NodeID >= 0) {
			t.Errorf("%q: got NodeID %d", co.Key, co.NodeID)
		}
	}
}

// TestIssue1328 reproduces a data race in the metadata cache.
//
// Sequence of events:
//   - The metadata loop calls fetchMetadata, which caches the broker
//     response by storing a reference to topic.Partitions in metaCache.
//   - fetchMetadata returns; fetchTopicMetadata then sort.Slice's the
//     response's Partitions in place to validate strictly-increasing
//     partition IDs.
//   - Concurrently, a caller (kadm.Metadata => RequestCachedMetadata)
//     reads the cached topic. resolveTopicMeta copies the cached entry
//     under metaCache.mu, but the copy still shares the underlying
//     Partitions slice. The caller then iterates that slice without the
//     lock, racing the in-flight sort.
//
// The fix is to clone Partitions when storing into the cache so that
// later mutations of the broker response do not touch the cached slice.
func TestIssue1328(t *testing.T) {
	t.Parallel()
	const (
		topic         = "test-topic"
		numPartitions = 10
	)

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(numPartitions, topic),
	)

	ti := c.TopicInfo(topic)

	// Build partitions in reverse order so sort.Slice in fetchTopicMetadata
	// actually swaps elements -- already-sorted input sorts without writes,
	// and without a write there is no race to detect.
	c.ControlKey(int16(kmsg.Metadata), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()

		resp := kreq.(*kmsg.MetadataRequest).ResponseKind().(*kmsg.MetadataResponse)
		soleBroker(c, resp, 0)

		st := kmsg.NewMetadataResponseTopic()
		st.Topic = kmsg.StringPtr(topic)
		st.TopicID = ti.TopicID
		for p := int32(numPartitions - 1); p >= 0; p-- {
			sp := kmsg.NewMetadataResponseTopicPartition()
			sp.Partition = p
			sp.Leader = -1
			sp.Replicas = []int32{0}
			sp.ISR = []int32{0}
			st.Partitions = append(st.Partitions, sp)
		}
		resp.Topics = append(resp.Topics, st)
		return resp, nil, true
	})

	cl := newPlainClient(t, c,
		kgo.MetadataMinAge(10*time.Millisecond),
		kgo.MetadataMaxAge(50*time.Millisecond),
	)

	adm := kadm.NewClient(cl)

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				adm.Metadata(ctx, topic) //nolint:errcheck // best-effort racer
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			cl.ForceMetadataRefresh()
			time.Sleep(10 * time.Millisecond)
		}
	}()
	wg.Wait()
}

// TestProduceUnknownFailLimitRecreatedTopic verifies that a producer whose
// topic is deleted and recreated fails its buffered records with
// UNKNOWN_TOPIC_ID once the unknown-topic fail limit (UnknownTopicRetries)
// is reached, rather than retrying forever.
//
// Produce v13+ addresses topics by ID (KIP-516). The client deliberately
// never adopts a recreated topic's new ID, so every produce after recreation
// is answered with UNKNOWN_TOPIC_ID. That error is retriable and the default
// produce limits are unbounded (RecordRetries is effectively infinite and
// RecordDeliveryTimeout is disabled), so the unknown-topic fail limit is the
// only bound: UNKNOWN_TOPIC_ID must count toward it. It used to reset the
// count instead, leaving records buffered and retrying silently forever.
//
// A raw produce of two unknown topic IDs, each with partition 0, answers
// both: both have an empty name, which once mixed up their answers and
// crashed the cluster.
func TestProduceUnknownFailLimitRecreatedTopic(t *testing.T) {
	t.Parallel()
	const testTopic = "foo"

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, testTopic),
	)

	// MetadataMaxAge is long so that no periodic refresh can observe the
	// sub-millisecond delete/create window below and fail the topic's
	// load with UNKNOWN_TOPIC_OR_PARTITION; we want the produce failures
	// alone (always UNKNOWN_TOPIC_ID) to drive the test.
	cl := newPlainClient(t, c,
		kgo.DefaultProduceTopic(testTopic),
		kgo.UnknownTopicRetries(2),
		kgo.RetryBackoffFn(func(int) time.Duration { return time.Millisecond }),
		kgo.MetadataMinAge(10*time.Millisecond),
		kgo.MetadataMaxAge(time.Minute),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Produce once successfully so the client locks in the original
	// incarnation's topic ID on its per-partition produce buffer.
	if err := cl.ProduceSync(ctx, kgo.StringRecord("before")).FirstErr(); err != nil {
		t.Fatal(err)
	}

	// Recreate the topic: the new incarnation gets a new topic ID, and
	// the client keeps producing with the old one.
	oldID := c.TopicInfo(testTopic).TopicID
	if err := c.DeleteTopic(testTopic); err != nil {
		t.Fatal(err)
	}
	if err := c.CreateTopic(testTopic, 1, nil); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		done <- cl.ProduceSync(context.Background(), kgo.StringRecord("after")).FirstErr()
	}()
	select {
	case err := <-done:
		if !errors.Is(err, kerr.UnknownTopicID) {
			t.Fatalf("got %v, want UnknownTopicID", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("produce to a recreated topic did not fail within 10s; UNKNOWN_TOPIC_ID is defeating the unknown-topic fail limit")
	}

	req := kmsg.NewPtrProduceRequest()
	req.Acks = -1
	req.TimeoutMillis = 5000
	for _, id := range [][16]byte{oldID, {1}} {
		rt := kmsg.NewProduceRequestTopic()
		rt.TopicID = id
		rp := kmsg.NewProduceRequestTopicPartition()
		rp.Records = rawBatch(0, -1, -1, -1, kvRecord())
		rt.Partitions = append(rt.Partitions, rp)
		req.Topics = append(req.Topics, rt)
	}
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Topics) != 2 {
		t.Fatalf("got %d topics in the response, want 2", len(resp.Topics))
	}
	for _, rt := range resp.Topics {
		if len(rt.Partitions) != 1 || rt.Partitions[0].ErrorCode != kerr.UnknownTopicID.Code {
			t.Errorf("topic %x: got %+v, want one partition with UNKNOWN_TOPIC_ID", rt.TopicID, rt.Partitions)
		}
	}
}

// TestProduceUnknownFailLimitNotResetByOtherErrors verifies that the
// unknown-topic fail limit cannot be defeated by other errors interleaving
// with UNKNOWN_TOPIC_OR_PARTITION. The limit used to reset on any
// non-unknown error, so a broker alternating UNKNOWN_TOPIC_OR_PARTITION
// with any other retriable error kept the count below the limit forever and
// the records never failed. Now only a successful produce resets the count;
// other errors leave it unchanged.
func TestProduceUnknownFailLimitNotResetByOtherErrors(t *testing.T) {
	t.Parallel()
	const testTopic = "foo"

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, testTopic),
	)

	// Fail every produce request, alternating UNKNOWN_TOPIC_OR_PARTITION
	// with the retriable NOT_ENOUGH_REPLICAS. Only the unknown errors may
	// count toward the fail limit; the others must not reset the count.
	var produceCalls atomic.Int32
	c.ControlKey(int16(kmsg.Produce), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := kreq.(*kmsg.ProduceRequest)
		errCode := kerr.UnknownTopicOrPartition.Code
		if produceCalls.Add(1)%2 == 0 {
			errCode = kerr.NotEnoughReplicas.Code
		}
		resp := req.ResponseKind().(*kmsg.ProduceResponse)
		for _, rt := range req.Topics {
			st := kmsg.NewProduceResponseTopic()
			st.Topic = rt.Topic
			st.TopicID = rt.TopicID
			for _, rp := range rt.Partitions {
				sp := kmsg.NewProduceResponseTopicPartition()
				sp.Partition = rp.Partition
				sp.ErrorCode = errCode
				st.Partitions = append(st.Partitions, sp)
			}
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})

	cl := newPlainClient(t, c,
		kgo.DefaultProduceTopic(testTopic),
		kgo.UnknownTopicRetries(2),
		kgo.RetryBackoffFn(func(int) time.Duration { return time.Millisecond }),
		kgo.MetadataMinAge(10*time.Millisecond),
		kgo.MetadataMaxAge(time.Minute),
	)

	done := make(chan error, 1)
	go func() {
		done <- cl.ProduceSync(context.Background(), kgo.StringRecord("x")).FirstErr()
	}()
	select {
	case err := <-done:
		if !errors.Is(err, kerr.UnknownTopicOrPartition) {
			t.Fatalf("got %v, want UnknownTopicOrPartition", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("produce did not fail within 10s; interleaved errors are resetting the unknown-topic fail limit")
	}
}

// reentrantDisconnectHook re-enters the client from OnBrokerDisconnect.
// Hooks are not documented as forbidden from doing this; pre-fix, brokers
// were stopped while holding the brokersMu write lock, so the re-entry
// (which read-locks brokersMu) deadlocked Close and every request path.
type reentrantDisconnectHook struct {
	cl    atomic.Pointer[kgo.Client]
	fired atomic.Int32
}

func (h *reentrantDisconnectHook) OnBrokerDisconnect(kgo.BrokerMetadata, net.Conn) {
	if cl := h.cl.Load(); cl != nil {
		cl.DiscoveredBrokers()
		h.fired.Add(1)
	}
}

func TestOnBrokerDisconnectReentrantHook(t *testing.T) {
	t.Parallel()
	const testTopic = "hook-reentry"

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, testTopic),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	hook := new(reentrantDisconnectHook)
	cl := newPlainClient(t, c,
		kgo.DefaultProduceTopic(testTopic),
		kgo.WithHooks(hook),
	)
	hook.cl.Store(cl)

	// Establish a live connection so Close has something to disconnect.
	if err := cl.ProduceSync(ctx, kgo.StringRecord("x")).FirstErr(); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		cl.Close()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close deadlocked: OnBrokerDisconnect hook re-entering the client blocked on brokersMu")
	}
	if hook.fired.Load() == 0 {
		t.Fatal("hook never fired; test proved nothing")
	}
}

// TestMetadataZeroPartitionsNoFakeSuccess: a buggy broker or proxy can reply
// to metadata for an unknown topic with ErrorCode 0 and an empty partition
// array. Pre-fix, storePartitionsUpdate promised every buffered record for
// that topic with a NIL error: user promises fired as successes (offset
// 0..n, producer id 0) for records that were never sent anywhere. Post-fix,
// the client treats the reply as a retryable unknown-topic failure, bounded
// by UnknownTopicRetries.
func TestMetadataZeroPartitionsNoFakeSuccess(t *testing.T) {
	t.Parallel()
	const testTopic = "zero-partitions"

	c := newCluster(t, NumBrokers(1))

	// Every metadata response reports requested topics as existing with
	// no error and zero partitions.
	c.ControlKey(int16(kmsg.Metadata), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := kreq.(*kmsg.MetadataRequest)
		resp := req.ResponseKind().(*kmsg.MetadataResponse)
		soleBroker(c, resp, 0)
		for _, rt := range req.Topics {
			mt := kmsg.NewMetadataResponseTopic()
			mt.Topic = rt.Topic
			mt.ErrorCode = 0
			resp.Topics = append(resp.Topics, mt)
		}
		return resp, nil, true
	})

	cl := newPlainClient(t, c,
		kgo.DefaultProduceTopic(testTopic),
		kgo.UnknownTopicRetries(1),
		kgo.MetadataMinAge(10*time.Millisecond),
		kgo.MetadataMaxAge(50*time.Millisecond),
	)

	promised := make(chan error, 1)
	cl.Produce(context.Background(), kgo.StringRecord("v"), func(_ *kgo.Record, err error) {
		promised <- err
	})

	select {
	case err := <-promised:
		if err == nil {
			t.Fatal("record promised with nil error: fabricated success for a record that was never produced")
		}
		if !errors.Is(err, kerr.UnknownTopicOrPartition) {
			t.Fatalf("got %v, want UnknownTopicOrPartition", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("promise did not fire within 10s")
	}
}

// TestOffsetFetchTopicIDOldWire: an OffsetFetch built with only TopicIDs,
// issued by a client that neither produces nor consumes the topic, against
// a wire version below v10 (no TopicID field on the wire). The sharder must
// resolve the ID to a name via the metadata cache it just populated;
// pre-fix it read the unrelated cl.id2t map (only written for
// produced/consumed topics), sent an empty topic name, and the broker could
// not match the topic.
func TestOffsetFetchTopicIDOldWire(t *testing.T) {
	t.Parallel()
	const (
		testTopic = "offset-fetch-by-id"
		group     = "offset-fetch-by-id-group"
	)

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, testTopic),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	setup := newPlainClient(t, c)

	// Learn the topic's ID.
	mreq := kmsg.NewPtrMetadataRequest()
	mt := kmsg.NewMetadataRequestTopic()
	mt.Topic = kmsg.StringPtr(testTopic)
	mreq.Topics = append(mreq.Topics, mt)
	mresp, err := mreq.RequestWith(ctx, setup)
	if err != nil {
		t.Fatal(err)
	}
	if len(mresp.Topics) != 1 || mresp.Topics[0].ErrorCode != 0 {
		t.Fatalf("bad metadata response: %v", mresp)
	}
	topicID := mresp.Topics[0].TopicID

	// Commit an offset for the group (simple, generation-less commit).
	oreq := kmsg.NewPtrOffsetCommitRequest()
	oreq.Group = group
	ot := kmsg.NewOffsetCommitRequestTopic()
	ot.Topic = testTopic
	ot.TopicID = topicID // v10+ matches by TopicID
	op := kmsg.NewOffsetCommitRequestTopicPartition()
	op.Partition = 0
	op.Offset = 3
	ot.Partitions = append(ot.Partitions, op)
	oreq.Topics = append(oreq.Topics, ot)
	oresp, err := oreq.RequestWith(ctx, setup)
	if err != nil {
		t.Fatal(err)
	}
	if ec := oresp.Topics[0].Partitions[0].ErrorCode; ec != 0 {
		t.Fatalf("offset commit failed with code %d", ec)
	}

	// From v10, an unknown topic ID fails with UNKNOWN_TOPIC_ID.
	unknown := kmsg.NewPtrOffsetFetchRequest()
	unknown.Groups = []kmsg.OffsetFetchRequestGroup{{Group: group, MemberEpoch: -1, Topics: []kmsg.OffsetFetchRequestGroupTopic{{TopicID: [16]byte{1}, Partitions: []int32{0}}}}}
	if p := faultReq(t, setup, 0, unknown).(*kmsg.OffsetFetchResponse).Groups[0].Topics[0].Partitions[0]; p.ErrorCode != kerr.UnknownTopicID.Code || p.Offset != -1 {
		t.Fatalf("fetching an unknown topic ID: %v at %d, want UNKNOWN_TOPIC_ID", kerr.ErrorForCode(p.ErrorCode), p.Offset)
	}

	// A fresh client (empty id2t: it produces and consumes nothing),
	// pinned below OffsetFetch v10 so the topic NAME is what matters on
	// the wire.
	cl := newPlainClient(t, c,
		kgo.MaxVersions(kversion.V3_5_0()),
	)

	freq := kmsg.NewPtrOffsetFetchRequest()
	fg := kmsg.NewOffsetFetchRequestGroup()
	fg.Group = group
	ft := kmsg.NewOffsetFetchRequestGroupTopic()
	ft.TopicID = topicID
	ft.Partitions = []int32{0}
	fg.Topics = append(fg.Topics, ft)
	freq.Groups = append(freq.Groups, fg)

	fresp, err := freq.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, g := range fresp.Groups {
		for _, rt := range g.Topics {
			for _, rp := range rt.Partitions {
				if rt.Topic == testTopic && rp.Partition == 0 && rp.Offset == 3 {
					found = true
				}
			}
		}
	}
	if !found {
		t.Fatalf("committed offset not returned; the request went out without a resolved topic name: %v", fresp)
	}
}

// TestShareGroupIDNotFoundRejoin: if share group state vanishes under a live
// member (coordinator state loss), every heartbeat at the member's current
// epoch returns GROUP_ID_NOT_FOUND, and the broker only recreates a share
// group on a member-epoch 0 heartbeat. The client must reset to epoch 0 and
// rejoin; pre-fix it retried the same epoch forever and never healed.
func TestShareGroupIDNotFoundRejoin(t *testing.T) {
	t.Parallel()
	const (
		testTopic = "share-gid-not-found"
		group     = "share-gid-not-found-group"
	)

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, testTopic),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	producer := newPlainClient(t, c,
		kgo.DefaultProduceTopic(testTopic),
	)

	// Share groups default share.auto.offset.reset to latest; set earliest
	// so the consumer sees the record produced before it joined.
	c.SetGroupConfigs(group, map[string]string{"share.auto.offset.reset": "earliest"})

	if err := producer.ProduceSync(ctx, kgo.StringRecord("r1")).FirstErr(); err != nil {
		t.Fatal(err)
	}

	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(testTopic),
		kgo.ShareGroup(group),
		kgo.FetchMaxWait(250*time.Millisecond),
	)

	// Wait until the member is established (it received a record).
	for {
		fs := cl.PollFetches(ctx)
		if fs.NumRecords() > 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("share consumer never received the first record")
		}
	}

	// Simulate group state loss: every heartbeat at a live epoch gets
	// GROUP_ID_NOT_FOUND until an epoch-0 (re)join arrives; the join
	// passes through to kfake (which still has the group and re-admits
	// the member) and ends the fencing, modeling the broker recreating
	// the group.
	rejoined := make(chan struct{})
	var healed atomic.Bool
	c.ControlKey(int16(kmsg.ShareGroupHeartbeat), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if healed.Load() {
			return nil, nil, false
		}
		req := kreq.(*kmsg.ShareGroupHeartbeatRequest)
		if req.MemberEpoch > 0 {
			resp := req.ResponseKind().(*kmsg.ShareGroupHeartbeatResponse)
			resp.ErrorCode = kerr.GroupIDNotFound.Code
			return resp, nil, true
		}
		if req.MemberEpoch == 0 && healed.CompareAndSwap(false, true) {
			close(rejoined)
		}
		return nil, nil, false
	})

	select {
	case <-rejoined:
	case <-time.After(10 * time.Second):
		t.Fatal("share consumer never reset to epoch 0 after GROUP_ID_NOT_FOUND; it cannot heal")
	}

	// Let the pre-reset in-flight ShareFetch drain before producing:
	// that fetch was sent on the OLD (reset) session and can park
	// broker-side for up to FetchMaxWait; if r2 lands in that window,
	// the broker delivers it on the stale fetch, the client's
	// mid-flight-reset guard discards the data (by design: its acks
	// could not ride the new session), and r2 sits acquisition-locked
	// for the full lock duration -- an unrelated, deliberate behavior
	// that would mask what this test asserts. Two FetchMaxWaits bounds
	// the drain deterministically.
	time.Sleep(500 * time.Millisecond)

	// The member rejoined; prove the group is functional again.
	if err := producer.ProduceSync(ctx, kgo.StringRecord("r2")).FirstErr(); err != nil {
		t.Fatal(err)
	}
	for {
		fs := cl.PollFetches(ctx)
		var got bool
		fs.EachRecord(func(r *kgo.Record) {
			if string(r.Value) == "r2" {
				got = true
			}
		})
		if got {
			break
		}
		if ctx.Err() != nil {
			t.Fatal("share consumer did not resume consuming after rejoining")
		}
	}
}

// reentrantFetchHook re-enters the client from OnFetchRecordUnbuffered.
// Pre-fix, the hook fired while the poll path held c.mu (and the discard
// path held c.mu+sessionChangeMu), so a hook calling anything that needs
// c.mu deadlocked the poll permanently and wedged rebalances and Close
// behind it. Post-fix, polled-record hooks fire after the locks release.
type reentrantFetchHook struct {
	cl    atomic.Pointer[kgo.Client]
	fired atomic.Int32
}

func (h *reentrantFetchHook) OnFetchRecordUnbuffered(r *kgo.Record, polled bool) {
	if !polled {
		return
	}
	if cl := h.cl.Load(); cl != nil {
		cl.AddConsumeTopics("fetch-hook-reentry-extra") // needs c.mu
		h.fired.Add(1)
	}
}

func TestFetchUnbufferedHookReentrancy(t *testing.T) {
	t.Parallel()
	const testTopic = "fetch-hook-reentry"

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, testTopic),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	producer := newPlainClient(t, c,
		kgo.DefaultProduceTopic(testTopic),
	)
	if err := producer.ProduceSync(ctx, kgo.StringRecord("v")).FirstErr(); err != nil {
		t.Fatal(err)
	}

	hook := new(reentrantFetchHook)
	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(testTopic),
		kgo.FetchMaxWait(250*time.Millisecond),
		kgo.WithHooks(hook),
	)
	hook.cl.Store(cl)

	polled := make(chan struct{})
	go func() {
		defer close(polled)
		for {
			fs := cl.PollFetches(ctx)
			if fs.NumRecords() > 0 {
				return
			}
			if ctx.Err() != nil {
				return
			}
		}
	}()
	select {
	case <-polled:
	case <-time.After(10 * time.Second):
		t.Fatal("poll deadlocked: OnFetchRecordUnbuffered re-entering the client blocked on c.mu")
	}
	if hook.fired.Load() == 0 {
		t.Fatal("hook never fired; test proved nothing")
	}
}

// TestOnDataLossCallbackReentrancy: ProducerOnDataLossDetected used to fire
// while the partition's recBuf.mu was held; producing to the reported
// partition from the callback -- the natural reaction -- deadlocked that
// partition and the sink's response processing forever. Post-fix the
// callback dispatches on its own goroutine.
func TestOnDataLossCallbackReentrancy(t *testing.T) {
	t.Parallel()
	const testTopic = "on-data-loss-reentry"

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, testTopic),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// One-shot: the first produce gets OUT_OF_ORDER_SEQUENCE_NUMBER,
	// which for a non-transactional producer (stopOnDataLoss unset)
	// fires the data-loss callback and reloads the producer id.
	c.Fault(Fault{
		Keys:  []kmsg.Key{kmsg.Produce},
		Topic: testTopic,
		Err:   kerr.OutOfOrderSequenceNumber,
		Count: 1,
	})

	var cl *kgo.Client
	hookDone := make(chan error, 1)
	var hookOnce sync.Once
	cl = newPlainClient(t, c,
		kgo.DefaultProduceTopic(testTopic),
		kgo.ProducerOnDataLossDetected(func(topic string, partition int32) {
			hookOnce.Do(func() {
				// Produce to the very partition the callback reports.
				hookDone <- cl.ProduceSync(ctx, kgo.StringRecord("from-hook")).FirstErr()
			})
		}),
	)

	if err := cl.ProduceSync(ctx, kgo.StringRecord("v")).FirstErr(); err != nil {
		t.Fatalf("produce after data-loss retry errored: %v", err)
	}
	select {
	case err := <-hookDone:
		if err != nil {
			t.Fatalf("produce from data-loss callback errored: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("data-loss callback deadlocked: producing to the reported partition blocked on recBuf.mu")
	}
}

// TestKadmACLDefaultPatternRoundTrip: kadm ACL builders that never call
// ResourcePatternType used to send pattern UNKNOWN(0) in describe/delete
// filters -- rejected by real brokers at request parse (kfake now models
// that) -- and creating without a pattern failed validation despite the
// docs calling literal the default. Builders that never call Operations
// generated zero filters, silently doing nothing. Now: create and filters
// both default to literal per the docs, and unset operations error rather
// than silently matching nothing or widening to any.
func TestKadmACLDefaultPatternRoundTrip(t *testing.T) {
	t.Parallel()
	const testTopic = "kadm-acl-defaults"

	c := newCluster(t, NumBrokers(1), EnableACLs(), Superuser("PLAIN", "admin", "pass"))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cl := newPlainClient(t, c,
		kgo.SASL(plain.Auth{User: "admin", Pass: "pass"}.AsMechanism()),
	)
	adm := kadm.NewClient(cl)

	// Create with pattern unset: defaults to literal per the docs.
	cb := kadm.NewACLs().Topics(testTopic).Allow("User:alice").AllowHosts().Operations(kadm.OpRead)
	created, err := adm.CreateACLs(ctx, cb)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	for _, cr := range created {
		if cr.Err != nil {
			t.Fatalf("create result errored: %v", cr.Err)
		}
	}

	// Operations unset is an error rather than a silent no-op or a widen.
	nb := kadm.NewACLs().Topics(testTopic).Allow().AllowHosts().Deny().DenyHosts()
	if _, err := adm.DescribeACLs(ctx, nb); err == nil {
		t.Fatal("describe with no operations: expected an error")
	}

	// Describe with pattern unset: defaults to literal, matching the create.
	db := kadm.NewACLs().Topics(testTopic).Operations().Allow().AllowHosts().Deny().DenyHosts()
	described, err := adm.DescribeACLs(ctx, db)
	if err != nil {
		t.Fatalf("describe: %v", err)
	}
	var found bool
	for _, dr := range described {
		if dr.Err != nil {
			t.Fatalf("describe result errored: %v", dr.Err)
		}
		for _, d := range dr.Described {
			if d.Principal == "User:alice" && d.Name == testTopic {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("created ACL not described: %v", described)
	}

	// Delete with the same default-pattern filter.
	deleted, err := adm.DeleteACLs(ctx, db)
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	var ndeleted int
	for _, dr := range deleted {
		if dr.Err != nil {
			t.Fatalf("delete result errored: %v", dr.Err)
		}
		for _, d := range dr.Deleted {
			if d.Err == nil {
				ndeleted++
			}
		}
	}
	if ndeleted != 1 {
		t.Fatalf("expected exactly 1 deleted ACL, got %d", ndeleted)
	}
}

// A real broker validates the ApiVersions v3+ client software name/version
// and answers INVALID_REQUEST on a mismatch; kfake accepting anything made
// franz-go's tests blind to clients sending invalid values.
func TestApiVersionsSoftwareNameValidation(t *testing.T) {
	t.Parallel()

	c := newCluster(t, NumBrokers(1))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cl := newPlainClient(t, c)

	req := kmsg.NewPtrApiVersionsRequest()
	req.ClientSoftwareName = "bad name" // space: invalid
	req.ClientSoftwareVersion = "1.0.0"
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if resp.ErrorCode != kerr.InvalidRequest.Code {
		t.Errorf("got error code %d, want INVALID_REQUEST", resp.ErrorCode)
	}

	req.ClientSoftwareName = "good-name"
	resp, err = req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if resp.ErrorCode != 0 {
		t.Errorf("got error code %d for a valid name, want 0", resp.ErrorCode)
	}
}

// After an EndTxn that the client does not know happened (here after
// UNKNOWN_SERVER_ERROR), the client restores its transaction state, so
// BeginTransaction fails. Each EndTransaction with the same TransactionEndTry
// resends the EndTxn at the epoch it used, with no InitProducerID, and
// EndTransaction with the other TransactionEndTry is refused. A TryCommit that
// sent an abort is refused once a later produce adds a partition. Until the
// client learns the outcome, ProducerID fails without reloading.
// INVALID_TXN_STATE answering the resend is definitive. Another producer that
// took over the transactional ID fences the retry and keeps its transaction.
// After a definitive answer to the EndTxn, TryAbort is not refused. A produce
// that fails with a recoverable error while the EndTxn is in flight does not
// hide a PRODUCER_FENCED answer. When the context ends the resends, the error
// matches the context's error.
func TestEndTxnUnconfirmedRetry(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name       string
		tv1        bool        // pin EndTxn to v4, on a cluster at transaction.version 1
		commit     bool        // the EndTxn and its retry commit, rather than abort
		flip       bool        // the retry uses the other TransactionEndTry
		concurrent bool        // the EndTxn gets CONCURRENT_TRANSACTIONS until its ctx ends
		firstErr   *kerr.Error // if non-nil, the EndTxn gets this definitive answer instead
		retryErr   *kerr.Error // if non-nil, the retry's EndTxn gets this answer
		resend     bool        // after retryErr, a second retry resends the EndTxn
		resendErr  *kerr.Error // if non-nil, the resent EndTxn gets this answer
		askAbort   bool        // a ProducerID call runs while the retry's EndTxn is in flight
		initErr    *kerr.Error // if non-nil, the reload after a healed retry gets this answer
		purge      bool        // the client purges the topic before the retry
		failProd   bool        // the transaction's produce fails, so no partition is added
		retryAdd   bool        // the first AddPartitionsToTxn gets NOT_COORDINATOR
		lateProd   *kerr.Error // if non-nil, a second produce gets this answer while the EndTxn is in flight
		lateAdd    bool        // a second produce succeeds while the EndTxn is in flight, so a partition is added
		// Before the retry: the coordinator committed or aborted at our
		// epoch, another producer took over, or the client asked for its
		// producer ID.
		committed, aborted, takeover, askedID bool

		wantErr   error  // what the retry returns; nil means it heals
		wantMsg   string // if non-empty, the retry is refused with this text
		wantEnds  int    // EndTxn requests the retry sends
		wantInits int    // InitProducerID requests the retry sends
	}{
		{name: "lost", wantEnds: 1},
		{name: "tv1-lost", tv1: true, wantEnds: 1},
		{name: "aborted", aborted: true, wantEnds: 1},
		{name: "takeover", takeover: true, wantErr: kerr.ProducerFenced, wantEnds: 1},
		{name: "asked-id", askedID: true, wantEnds: 1},
		{name: "committed", committed: true, wantErr: kerr.InvalidTxnState, wantEnds: 1},
		{name: "commit-lost", commit: true, wantEnds: 1},
		{name: "commit-committed", commit: true, committed: true, wantEnds: 1},
		{name: "commit-takeover", commit: true, takeover: true, wantErr: kerr.ProducerFenced, wantEnds: 1},
		{name: "commit-asked-id", commit: true, askedID: true, wantEnds: 1},
		{name: "tv1-commit-aborted", tv1: true, commit: true, aborted: true, wantErr: kerr.InvalidTxnState, wantEnds: 1},
		{name: "commit-then-abort", commit: true, flip: true, wantMsg: "again with TryCommit"},
		{name: "abort-then-commit", flip: true, wantMsg: "again with TryAbort"},
		{name: "commit-concurrent", commit: true, concurrent: true, wantEnds: 1},
		{name: "tv1-commit-purged", tv1: true, commit: true, purge: true, wantEnds: 1},
		{name: "tv1-abort-purged", tv1: true, purge: true, wantEnds: 1},
		{name: "tv1-commit-purged-aborted", tv1: true, commit: true, purge: true, retryAdd: true, aborted: true, wantErr: kerr.InvalidTxnState, wantEnds: 1},
		{name: "tv1-commit-purged-then-abort", tv1: true, commit: true, purge: true, flip: true, wantMsg: "again with TryCommit"},
		{name: "commit-failed-produce", commit: true, failProd: true, wantEnds: 1},
		{name: "commit-failed-produce-late-add", commit: true, failProd: true, lateAdd: true, wantMsg: "again with TryAbort"},
		{name: "abort-failed-produce-then-commit", failProd: true, flip: true, wantMsg: "again with TryAbort"},
		{name: "commit-fenced", commit: true, flip: true, firstErr: kerr.ProducerFenced, wantErr: kerr.ProducerFenced},
		{name: "commit-abortable", commit: true, flip: true, firstErr: kerr.TransactionAbortable, wantEnds: 1},
		{name: "abortable-takeover", commit: true, flip: true, firstErr: kerr.TransactionAbortable, takeover: true, wantErr: kerr.ProducerFenced, wantEnds: 1},
		{name: "abortable-unauthorized", commit: true, flip: true, firstErr: kerr.TransactionAbortable, retryErr: kerr.TransactionalIDAuthorizationFailed, wantErr: kerr.TransactionalIDAuthorizationFailed, wantEnds: 1},
		{name: "abortable-mapping", commit: true, flip: true, firstErr: kerr.TransactionAbortable, retryErr: kerr.InvalidProducerIDMapping, wantEnds: 1},
		{name: "abortable-asked-id", commit: true, flip: true, firstErr: kerr.TransactionAbortable, askAbort: true, wantEnds: 1},
		{name: "abortable-resend-mapping", commit: true, flip: true, firstErr: kerr.TransactionAbortable, retryErr: kerr.UnknownServerError, resend: true, resendErr: kerr.InvalidProducerIDMapping, wantEnds: 2, wantInits: 1},
		{name: "tv1-commit-abortable", tv1: true, commit: true, flip: true, firstErr: kerr.TransactionAbortable, wantEnds: 1},
		{name: "tv1-abortable-resend", tv1: true, commit: true, flip: true, firstErr: kerr.TransactionAbortable, retryErr: kerr.UnknownServerError, resend: true, wantEnds: 2, wantInits: 1},
		{name: "tv1-abortable-reload-invalid-epoch", tv1: true, commit: true, flip: true, firstErr: kerr.TransactionAbortable, initErr: kerr.InvalidProducerEpoch, wantEnds: 1},
		{name: "tv1-commit-invalid-epoch", tv1: true, commit: true, flip: true, firstErr: kerr.InvalidProducerEpoch, wantErr: kerr.ProducerFenced},
		{name: "tv1-fenced-late-produce-error", tv1: true, firstErr: kerr.ProducerFenced, lateProd: kerr.InvalidProducerEpoch, wantErr: kerr.ProducerFenced},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			const topic = "txn-unconfirmed-abort"

			c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))

			// The observers go in first: a faulted request hits every
			// fault it matches, and only the erroring one answers.
			var endMu sync.Mutex
			var endCommits []bool // whether each EndTxn commits
			endTxns := c.Fault(Fault{Keys: []kmsg.Key{kmsg.EndTxn}, Observe: true, Count: -1, When: func(kreq kmsg.Request) bool {
				endMu.Lock()
				defer endMu.Unlock()
				endCommits = append(endCommits, kreq.(*kmsg.EndTxnRequest).Commit)
				return true
			}})
			initPIDs := c.Fault(Fault{Keys: []kmsg.Key{kmsg.InitProducerID}, Observe: true, Count: -1})
			first := Fault{Keys: []kmsg.Key{kmsg.EndTxn}, Err: kerr.UnknownServerError}
			if test.concurrent {
				first.Err, first.Count = kerr.ConcurrentTransactions, -1
			}
			if test.firstErr != nil {
				first.Err = test.firstErr
			}
			firstFault := c.Fault(first)

			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			opts := []kgo.Opt{
				kgo.TransactionalID("txn-unconfirmed-abort"),
				kgo.DefaultProduceTopic(topic),
			}
			firstCtx := ctx
			if test.concurrent {
				// The EndTxn's ctx ends while the client backs off after
				// CONCURRENT_TRANSACTIONS, with no request in flight.
				backoff := &msgLogger{msg: "EndTxn failed with CONCURRENT_TRANSACTIONS, which may be because we ended a txn and began producing in a new txn too quickly; backing off and retrying", seen: make(chan struct{}, 1)}
				opts = append(opts, kgo.WithLogger(backoff), kgo.ConcurrentTransactionsBackoff(time.Minute))
				var firstCancel func()
				firstCtx, firstCancel = context.WithCancel(ctx)
				go func() {
					select {
					case <-backoff.seen:
					case <-ctx.Done():
					}
					firstCancel()
				}()
			}
			if test.tv1 {
				v := kversion.Stable()
				v.SetMaxKeyVersion(int16(kmsg.EndTxn), 4)
				opts = append(opts, kgo.MaxVersions(v))
				c.admin(func() { c.features["transaction.version"] = 1 })
			}
			cl := newPlainClient(t, c, opts...)

			if err := cl.BeginTransaction(); err != nil {
				t.Fatal(err)
			}
			if test.failProd {
				c.Fault(Fault{Keys: []kmsg.Key{kmsg.Produce}, Topic: topic, Err: kerr.MessageTooLarge})
			}
			if test.retryAdd {
				failNextAddPartitions(c, kerr.NotCoordinator.Code)
			}
			if err := cl.ProduceSync(ctx, kgo.StringRecord("first")).FirstErr(); (err != nil) != test.failProd {
				t.Fatalf("produce: got %v, want an error %v", err, test.failProd)
			}
			pid, epoch, _ := cl.ProducerID(ctx)
			if test.lateProd != nil || test.lateAdd {
				// The produce waits in the broker until the EndTxn
				// arrives, and the EndTxn is answered only once the
				// client has finished the produce.
				reached, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
				if test.lateProd != nil {
					c.Fault(Fault{Keys: []kmsg.Key{kmsg.Produce}, Topic: topic, Err: test.lateProd})
				}
				c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
					c.DropControl()
					close(reached)
					c.SleepControl(func() {
						select {
						case <-release:
						case <-ctx.Done():
						}
					})
					return nil, nil, false
				})
				cl.Produce(ctx, kgo.StringRecord("late"), func(*kgo.Record, error) { close(finished) })
				select {
				case <-reached:
				case <-ctx.Done():
					t.Fatal("the late produce did not reach the broker")
				}
				c.ControlKey(int16(kmsg.EndTxn), func(kmsg.Request) (kmsg.Response, error, bool) {
					c.DropControl()
					close(release)
					c.SleepControl(func() {
						select {
						case <-finished:
						case <-ctx.Done():
						}
					})
					return nil, nil, false
				})
			}
			if err := cl.EndTransaction(firstCtx, kgo.TransactionEndTry(test.commit)); err == nil {
				t.Fatal("expected an error from the hijacked EndTxn")
			} else if test.concurrent && (!errors.Is(err, context.Canceled) || !errors.Is(err, kerr.ConcurrentTransactions)) {
				// The context ended the resends: the error matches the
				// context's error and the coordinator's last answer.
				t.Errorf("EndTransaction whose context ended: got %v, want an error matching context.Canceled and CONCURRENT_TRANSACTIONS", err)
			}
			firstFault.Remove()
			if test.purge {
				cl.PurgeTopicsFromClient(topic)
			}
			if test.retryErr != nil {
				c.Fault(Fault{Keys: []kmsg.Key{kmsg.EndTxn}, Err: test.retryErr})
			}
			var other *kgo.Client
			switch {
			case test.committed, test.aborted:
				faultReq(t, cl, 0, &kmsg.EndTxnRequest{TransactionalID: topic, ProducerID: pid, ProducerEpoch: epoch, Commit: test.committed})
			case test.takeover:
				other = newPlainClient(t, c, opts...)
				if err := other.BeginTransaction(); err != nil || other.ProduceSync(ctx, kgo.StringRecord("other")).FirstErr() != nil {
					t.Fatal("the new producer did not open a transaction")
				}
			case test.askedID:
				pre := initPIDs.Hits()
				if _, _, err := cl.ProducerID(ctx); err == nil || initPIDs.Hits() != pre {
					t.Fatalf("ProducerID got err %v after %d InitProducerID, want an error after none", err, initPIDs.Hits()-pre)
				}
			}
			if err := cl.BeginTransaction(); test.firstErr == nil && err == nil {
				t.Fatal("began a transaction before the client learned whether the last EndTxn happened")
			}
			asked := make(chan error, 1)
			if test.askAbort {
				c.ControlKey(int16(kmsg.EndTxn), func(kmsg.Request) (kmsg.Response, error, bool) {
					c.DropControl()
					_, _, err := cl.ProducerID(ctx)
					asked <- err
					return nil, nil, false
				})
			}

			preEnds, preInits := endTxns.Hits(), initPIDs.Hits()
			err := cl.EndTransaction(ctx, kgo.TransactionEndTry(test.commit != test.flip))
			if test.resend {
				if !errors.Is(err, test.retryErr) {
					t.Fatalf("retry: got %v, want %v", err, test.retryErr)
				}
				if test.resendErr != nil {
					c.Fault(Fault{Keys: []kmsg.Key{kmsg.EndTxn}, Err: test.resendErr})
				}
				err = cl.EndTransaction(ctx, kgo.TransactionEndTry(test.commit != test.flip))
			}
			if test.askAbort {
				select {
				case err := <-asked:
					if err == nil || !strings.Contains(err.Error(), "did not learn whether") {
						t.Errorf("ProducerID while the abort was in flight: got %v, want the error that the abort may not have happened", err)
					}
				default:
					t.Error("the retry sent no EndTxn")
				}
			}
			if test.wantMsg != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantMsg) {
					t.Fatalf("retry: got %v, want a refusal with %q", err, test.wantMsg)
				}
			} else if !errors.Is(err, test.wantErr) {
				t.Fatalf("retry: got %v, want %v", err, test.wantErr)
			}
			if got := endTxns.Hits() - preEnds; got != test.wantEnds {
				t.Errorf("retry sent %d EndTxn, want %d", got, test.wantEnds)
			}
			endMu.Lock()
			if !test.flip && slices.Contains(endCommits[preEnds:], !endCommits[0]) {
				t.Errorf("EndTxn commits: got %v, want each the same as the first", endCommits)
			}
			endMu.Unlock()
			if got := initPIDs.Hits() - preInits; got != test.wantInits {
				t.Errorf("retry sent %d InitProducerID, want %d", got, test.wantInits)
			}
			if other != nil && other.EndTransaction(ctx, kgo.TryCommit) != nil {
				t.Fatal("the new producer's transaction did not commit")
			}
			if test.wantErr != nil {
				if err := cl.BeginTransaction(); !errors.Is(err, test.wantErr) {
					t.Fatalf("begin after the retry failed: got %v, want %v", err, test.wantErr)
				}
			}
			if test.wantErr != nil || test.wantMsg != "" || test.committed || test.purge {
				return
			}
			if test.initErr != nil {
				c.Fault(Fault{Keys: []kmsg.Key{kmsg.InitProducerID}, Err: test.initErr})
				if err := cl.BeginTransaction(); !errors.Is(err, kerr.ProducerFenced) {
					t.Fatalf("begin with a reload that gets %v: got %v, want PRODUCER_FENCED", test.initErr, err)
				}
				return
			}

			// The next transaction runs cleanly.
			if err := cl.BeginTransaction(); err != nil {
				t.Fatalf("begin after healed abort: %v", err)
			}
			if err := cl.ProduceSync(ctx, kgo.StringRecord("second")).FirstErr(); err != nil {
				t.Fatal(err)
			}
			if err := cl.EndTransaction(ctx, kgo.TryCommit); err != nil {
				t.Fatalf("commit after healed abort: %v", err)
			}

			// read_committed sees the first transaction only if the
			// retry committed it.
			consumer := newPlainClient(t, c,
				kgo.ConsumeTopics(topic),
				kgo.FetchIsolationLevel(kgo.ReadCommitted()),
				kgo.FetchMaxWait(250*time.Millisecond),
			)

			want := []string{"second"}
			if test.commit && !test.flip && !test.failProd {
				want = []string{"first", "second"}
			}
			var vals []string
			for len(vals) < len(want) {
				fs := consumer.PollFetches(ctx)
				if err := fs.Err0(); err != nil {
					t.Fatalf("consume: %v", err)
				}
				fs.EachRecord(func(r *kgo.Record) { vals = append(vals, string(r.Value)) })
			}
			if !slices.Equal(vals, want) {
				t.Errorf("read_committed consumed %v, want %v", vals, want)
			}
		})
	}
}

// Deleting a topic deletes every group's committed offsets for it, as Kafka
// and Redpanda do, so a recreated topic starts with no committed offset.
func TestDeleteTopicDropsGroupCommits(t *testing.T) {
	t.Parallel()

	const topic, group = "t", "g"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	cl := newPlainClient(t, c)

	commit := kmsg.NewPtrOffsetCommitRequest()
	commit.Group = group
	commit.Generation = -1
	ct := kmsg.NewOffsetCommitRequestTopic()
	ct.Topic, ct.TopicID = topic, c.TopicInfo(topic).TopicID
	cp := kmsg.NewOffsetCommitRequestTopicPartition()
	cp.Partition = 0
	cp.Offset = 7
	ct.Partitions = append(ct.Partitions, cp)
	commit.Topics = append(commit.Topics, ct)
	cresp := faultReq(t, cl, 0, commit).(*kmsg.OffsetCommitResponse)
	if code := cresp.Topics[0].Partitions[0].ErrorCode; code != 0 {
		t.Fatalf("commit answered %d", code)
	}

	fetched := func() int64 {
		fetch := kmsg.NewPtrOffsetFetchRequest()
		fg := kmsg.NewOffsetFetchRequestGroup()
		fg.Group = group
		fg.MemberEpoch = -1
		ft := kmsg.NewOffsetFetchRequestGroupTopic()
		ft.Topic, ft.TopicID = topic, c.TopicInfo(topic).TopicID
		ft.Partitions = []int32{0}
		fg.Topics = append(fg.Topics, ft)
		fetch.Groups = append(fetch.Groups, fg)
		fresp := faultReq(t, cl, 0, fetch).(*kmsg.OffsetFetchResponse)
		return fresp.Groups[0].Topics[0].Partitions[0].Offset
	}
	if got := fetched(); got != 7 {
		t.Fatalf("fetched %d before the delete, want 7", got)
	}
	// The delete also drops the offset an open transaction commits.
	commitTxn := stageTxnOffset(t, c, cl, "txn", group, topic, 9)

	del := kmsg.NewPtrDeleteTopicsRequest()
	dt := kmsg.NewDeleteTopicsRequestTopic()
	dt.Topic = kmsg.StringPtr(topic)
	del.Topics = append(del.Topics, dt)
	dresp := faultReq(t, cl, 0, del).(*kmsg.DeleteTopicsResponse)
	if code := dresp.Topics[0].ErrorCode; code != 0 {
		t.Fatalf("delete answered %d", code)
	}
	create := kmsg.NewPtrCreateTopicsRequest()
	crt := kmsg.NewCreateTopicsRequestTopic()
	crt.Topic = topic
	crt.NumPartitions = 1
	crt.ReplicationFactor = 1
	create.Topics = append(create.Topics, crt)
	crresp := faultReq(t, cl, 0, create).(*kmsg.CreateTopicsResponse)
	if code := crresp.Topics[0].ErrorCode; code != 0 {
		t.Fatalf("create answered %d", code)
	}

	commitTxn()
	if got := fetched(); got != -1 {
		t.Fatalf("fetched %d after the recreate, want -1 (the commit should have been deleted with the topic)", got)
	}
}

// TestIssue1423 verifies commit and abort control records carry the
// EndTxnMarker value a real broker writes (an int16 version followed by
// the int32 coordinator epoch), both for the markers kfake writes as the
// coordinator on EndTxn and for markers written through WriteTxnMarkers.
// kfake previously wrote the control record key with an empty value, which
// consumers that decode the marker reject.
func TestIssue1423(t *testing.T) {
	t.Parallel()
	const topic = "issue-1423"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	txn := newPlainClient(t, c, kgo.TransactionalID("issue-1423"), kgo.DefaultProduceTopic(topic))
	for _, end := range []kgo.TransactionEndTry{kgo.TryCommit, kgo.TryAbort} {
		if err := txn.BeginTransaction(); err != nil {
			t.Fatal(err)
		}
		if err := txn.ProduceSync(ctx, kgo.StringRecord("v")).FirstErr(); err != nil {
			t.Fatal(err)
		}
		if err := txn.EndTransaction(ctx, end); err != nil {
			t.Fatal(err)
		}
	}

	// A marker written by admin tooling carries the request's coordinator
	// epoch. kfake does not check the pid here, so any pid will do.
	adm := kadm.NewClient(newPlainClient(t, c))
	written, err := adm.WriteTxnMarkers(ctx, kadm.TxnMarkers{
		ProducerID:       12345,
		ProducerEpoch:    3,
		Commit:           true,
		CoordinatorEpoch: 7,
		Topics:           kadm.TopicsSet{topic: {0: {}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	written.EachPartition(func(p kadm.TxnMarkersPartitionResponse) {
		if p.Err != nil {
			t.Fatalf("WriteTxnMarkers %s[%d]: %v", p.Topic, p.Partition, p.Err)
		}
	})

	// The log is: data, commit, data, abort, commit.
	want := []struct {
		typ              kmsg.ControlRecordKeyType
		coordinatorEpoch int32
	}{
		{kmsg.ControlRecordKeyTypeCommit, 0},
		{kmsg.ControlRecordKeyTypeAbort, 0},
		{kmsg.ControlRecordKeyTypeCommit, 7},
	}
	cl := newPlainClient(t, c, kgo.ConsumeTopics(topic), kgo.KeepControlRecords())
	var control []*kgo.Record
	for len(control) < len(want) {
		fs := cl.PollFetches(ctx)
		if err := fs.Err(); err != nil {
			t.Fatal(err)
		}
		fs.EachRecord(func(r *kgo.Record) {
			if r.Attrs.IsControl() {
				control = append(control, r)
			}
		})
	}
	for i, r := range control {
		var key kmsg.ControlRecordKey
		if err := key.ReadFrom(r.Key); err != nil {
			t.Fatalf("control record at offset %d: decoding key %x: %v", r.Offset, r.Key, err)
		}
		if key.Type != want[i].typ {
			t.Errorf("control record at offset %d: got type %v, want %v", r.Offset, key.Type, want[i].typ)
		}
		var marker kmsg.EndTxnMarker
		if err := marker.ReadFrom(r.Value); err != nil {
			t.Fatalf("control record at offset %d: decoding value %x as an EndTxnMarker: %v", r.Offset, r.Value, err)
		}
		if marker.Version != 0 || marker.CoordinatorEpoch != want[i].coordinatorEpoch {
			t.Errorf("control record at offset %d: got marker version %d coordinator epoch %d, want version 0 coordinator epoch %d",
				r.Offset, marker.Version, marker.CoordinatorEpoch, want[i].coordinatorEpoch)
		}
	}
}

// TestIssue1422 verifies ListOffsets with a timestamp answers the way a
// real broker does: the first batch (in offset order) whose max timestamp
// reaches the requested timestamp, then the first record in that batch at
// or after the timestamp and at or after the log start offset. kfake
// previously returned the last record at or before the timestamp, and it
// binary searched batches by each batch's own max timestamp even though
// client timestamps can go backwards from one batch to the next.
//
// The restart cases reload the partition from disk, once from a snapshot
// and once by replaying the segments, since the timestamps the search
// uses are recomputed on load.
//
// A segment's largest timestamp still counts records deleted from below the
// log start offset. If the first segment whose largest timestamp reaches the
// target has no record at or after both the target and the log start offset,
// the broker searches the later segments (KAFKA-21317), so the answer does
// not depend on where the segment boundaries fall.
func TestIssue1422(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		segBytes string
		restart  bool
		replay   bool
	}{
		{name: "one_segment"},
		{name: "segment_per_batch", segBytes: "1"},
		{name: "restart_snapshot", segBytes: "1", restart: true},
		{name: "restart_replay", segBytes: "1", restart: true, replay: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const topic = "issue-1422"
			opts := []Opt{NumBrokers(1)}
			if tc.segBytes != "" {
				opts = append(opts, BrokerConfigs(map[string]string{"log.segment.bytes": tc.segBytes}))
			}
			var dir string
			if tc.restart {
				dir = t.TempDir()
				opts = append(opts, DataDir(dir))
			}
			c := newCluster(t, append(opts, SeedTopics(1, topic))...)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			// One batch per inner slice. Timestamps go backwards
			// within batch 1 and from batch 1 to batch 2.
			batches := [][]int64{
				{10_000, 10_010, 10_010, 10_020}, // offsets 0-3
				{10_060, 10_050},                 // offsets 4-5
				{10_030, 10_040},                 // offsets 6-7
				{10_070},                         // offset 8
			}
			produceBatches(t, c, topic, batches)
			// The search binary searches the running max of the batch
			// max timestamps, which must be exact both as produced and
			// as reloaded.
			var wantRunning []int64
			for i, tss := range batches {
				running := slices.Max(tss)
				if i > 0 {
					running = max(running, wantRunning[i-1])
				}
				wantRunning = append(wantRunning, running)
			}
			var pd *partData
			segRunning := func() (got []int64) {
				for i := range pd.segments {
					got = append(got, pd.segments[i].maxEarlierTimestamp)
				}
				return got
			}
			checkIndex := func(when string) {
				t.Helper()
				if pd, _ = c.data.tps.getp(topic, 0); pd == nil {
					t.Fatalf("partition missing %s", when)
				}
				var gotRunning []int64
				pd.eachBatchMeta(func(_, _ int, m *batchMeta) bool {
					gotRunning = append(gotRunning, m.maxEarlierTimestamp)
					return true
				})
				if !slices.Equal(gotRunning, wantRunning) {
					t.Fatalf("batch running max timestamps %s: got %v, want %v", when, gotRunning, wantRunning)
				}
				// With one batch per segment, the segments' running max is
				// the same sequence; with one segment, it is the last value.
				wantSeg := wantRunning[len(wantRunning)-1:]
				if tc.segBytes != "" {
					wantSeg = wantRunning
				}
				if got := segRunning(); !slices.Equal(got, wantSeg) {
					t.Fatalf("segment running max timestamps %s: got %v, want %v", when, got, wantSeg)
				}
			}
			checkIndex("after producing")

			if tc.restart {
				c.Close()
				if tc.replay {
					if err := os.Remove(filepath.Join(partPath(t, dir, topic), "snapshot.json")); err != nil {
						t.Fatal(err)
					}
				}
				c = newCluster(t, opts...)
				checkIndex("after reload")
			}

			cl := newPlainClient(t, c)
			listAt := func(ts int64) kmsg.ListOffsetsResponseTopicPartition {
				t.Helper()
				req := kmsg.NewPtrListOffsetsRequest()
				rt := kmsg.NewListOffsetsRequestTopic()
				rt.Topic = topic
				rp := kmsg.NewListOffsetsRequestTopicPartition()
				rp.Timestamp = ts
				rt.Partitions = append(rt.Partitions, rp)
				req.Topics = append(req.Topics, rt)
				resp, err := req.RequestWith(ctx, cl)
				if err != nil {
					t.Fatalf("ListOffsets at %d: %v", ts, err)
				}
				if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
					t.Fatalf("ListOffsets at %d: missing partition response", ts)
				}
				p := resp.Topics[0].Partitions[0]
				if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
					t.Fatalf("ListOffsets at %d: %v", ts, err)
				}
				return p
			}
			check := func(ts, wantOffset, wantTimestamp int64) {
				t.Helper()
				if p := listAt(ts); p.Offset != wantOffset || p.Timestamp != wantTimestamp {
					t.Errorf("ListOffsets at %d: got offset %d timestamp %d, want offset %d timestamp %d",
						ts, p.Offset, p.Timestamp, wantOffset, wantTimestamp)
				} else if wantOffset != -1 && p.LeaderEpoch != pd.epoch {
					t.Errorf("ListOffsets at %d: got leader epoch %d, want %d", ts, p.LeaderEpoch, pd.epoch)
				}
			}

			check(9_999, 0, 10_000)
			check(10_000, 0, 10_000)
			check(10_005, 1, 10_010) // between two records of one batch
			check(10_010, 1, 10_010) // the first of two equal timestamps
			check(10_011, 3, 10_020)
			check(10_020, 3, 10_020)
			check(10_021, 4, 10_060) // next batch
			check(10_035, 4, 10_060) // batch 1 reaches it first, even though batch 2 has 10_040
			check(10_055, 4, 10_060)
			check(10_061, 8, 10_070) // batch 2's max timestamp is below, skip to batch 3
			check(10_070, 8, 10_070)
			check(10_071, -1, -1)

			// Delete the first two records, leaving a log start offset in the
			// middle of batch 0. The answer must not point below it.
			deleteTo := func(at int64) {
				t.Helper()
				if err := c.DeleteRecords(topic, 0, at); err != nil {
					t.Fatal(err)
				}
			}
			deleteTo(2)
			check(9_999, 2, 10_010)
			check(10_005, 2, 10_010)
			check(10_010, 2, 10_010)
			check(10_011, 3, 10_020)

			// Delete through offset 4, the 10_060 record that is batch 1's
			// max. Batch 1 still holds offset 5 at 10_050. A query at 10_055
			// first searches the segment holding batch 1, whose largest
			// timestamp is still 10_060. With one batch per segment, that
			// segment has no live record at or after 10_055, and the search
			// moves on to offset 8 at 10_070 in a later segment. With every
			// batch in one segment, the scan reaches offset 8 directly.
			deleteTo(5)
			// Segment 0 is gone with one batch per segment; segment 1's
			// max still counts its deleted 10_060 record.
			wantSeg := []int64{10_070}
			if tc.segBytes != "" {
				wantSeg = []int64{10_060, 10_060, 10_070}
			}
			if got := segRunning(); !slices.Equal(got, wantSeg) {
				t.Fatalf("segment running max timestamps after deleting to 5: got %v, want %v", got, wantSeg)
			}
			check(10_045, 5, 10_050)
			check(10_050, 5, 10_050)
			check(10_055, 8, 10_070)
			check(10_061, 8, 10_070)
		})
	}
}

// TestListOffsetsMaxTimestampFirstRecord verifies ListOffsets -3 (KIP-734)
// answers with the first record, in offset order, that carries the
// partition's max timestamp: a real broker picks the segment with the
// greatest max timestamp (the earliest on a tie), the first batch in it
// to reach that max, and the first record in that batch carrying it
// (UnifiedLog.fetchOffsetByTimestamp, RecordBatch.offsetOfMaxTimestamp).
// kfake previously answered with the last offset of the last batch that
// reached the max.
//
// The broker does not check the log start offset for -3, and a segment's
// max still counts records deleted from below it, so after DeleteRecords
// the answer can be a deleted record and depends on where the segment
// boundaries fall. The checks after the deletes expect that.
func TestListOffsetsMaxTimestampFirstRecord(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		segBytes string
	}{
		{"one_segment", ""},
		{"segment_per_batch", "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const topic = "list-offsets-max-ts"
			opts := []Opt{NumBrokers(1), SeedTopics(1, topic)}
			if tc.segBytes != "" {
				opts = append(opts, BrokerConfigs(map[string]string{"log.segment.bytes": tc.segBytes}))
			}
			c := newCluster(t, opts...)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			// One batch per inner slice. The max timestamp 30 first
			// appears at offset 1 and repeats at offsets 2 and 4.
			batches := [][]int64{
				{10, 30, 30}, // offsets 0-2
				{20, 30},     // offsets 3-4
				{25},         // offset 5
			}
			produceBatches(t, c, topic, batches)
			pd, _ := c.data.tps.getp(topic, 0)
			if pd.totalBatches() != len(batches) || (tc.segBytes != "" && len(pd.segments) != len(batches)) {
				t.Fatalf("produced %d batches in %d segments", pd.totalBatches(), len(pd.segments))
			}

			cl := newPlainClient(t, c)
			check := func(wantOffset int64) {
				t.Helper()
				req := kmsg.NewPtrListOffsetsRequest()
				rt := kmsg.NewListOffsetsRequestTopic()
				rt.Topic = topic
				rp := kmsg.NewListOffsetsRequestTopicPartition()
				rp.Timestamp = -3
				rt.Partitions = append(rt.Partitions, rp)
				req.Topics = append(req.Topics, rt)
				resp, err := req.RequestWith(ctx, cl)
				if err != nil {
					t.Fatal(err)
				}
				if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
					t.Fatal("missing partition response")
				}
				p := resp.Topics[0].Partitions[0]
				if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
					t.Fatal(err)
				}
				if p.Offset != wantOffset || p.Timestamp != 30 {
					t.Errorf("got offset %d timestamp %d, want offset %d timestamp 30", p.Offset, p.Timestamp, wantOffset)
				}
			}
			check(1)

			deleteTo := func(at int64) {
				t.Helper()
				if err := c.DeleteRecords(topic, 0, at); err != nil {
					t.Fatal(err)
				}
			}

			// Offsets 0 and 1 are deleted, but offset 1 is still the
			// first record at the max in its segment's file.
			deleteTo(2)
			check(1)

			// Batch 0 is fully deleted. With one batch per segment its
			// segment is gone, so the answer moves to offset 4 in the
			// next segment. With one segment, the file still holds
			// batch 0 and the answer stays at offset 1.
			deleteTo(3)
			if tc.segBytes != "" {
				check(4)
			} else {
				check(1)
			}
		})
	}
}

// readCountingFS counts file reads so a test can see how many batches a
// request pulled from a segment.
type readCountingFS struct {
	fs
	reads atomic.Int64
}

type readCountingFile struct {
	file
	c *readCountingFS
}

func (f *readCountingFS) OpenFile(name string, flag int, perm os.FileMode) (file, error) {
	fl, err := f.fs.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return &readCountingFile{fl, f}, nil
}

func (f *readCountingFile) Read(p []byte) (int, error) {
	f.c.reads.Add(1)
	return f.file.Read(p)
}

// TestListOffsetsTimestampSkipsDeletedBatches verifies a ListOffsets
// timestamp lookup after DeleteRecords and a restart does not read the
// deleted batches, which stay in the segment file until the whole segment
// goes. The snapshot load drops them from the index, as DeleteRecords did
// before the restart, and drops their bytes from the partition's size, so a
// later DeleteRecords does not subtract them again.
func TestListOffsetsTimestampSkipsDeletedBatches(t *testing.T) {
	t.Parallel()
	const topic, n = "list-offsets-skip-deleted", 200
	cfs := &readCountingFS{fs: newMemFS()}
	opts := []Opt{NumBrokers(1), DataDir(t.TempDir()), withFS(cfs)}
	c := newCluster(t, append(opts, SeedTopics(1, topic))...)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// One batch per record, all in one segment, timestamps increasing.
	pcl := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
	for i := range n {
		r := &kgo.Record{Value: []byte("v"), Timestamp: time.UnixMilli(int64(1000 + i))}
		if err := pcl.ProduceSync(ctx, r).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	if pd, _ := c.data.tps.getp(topic, 0); pd.totalBatches() != n || len(pd.segments) != 1 {
		t.Fatalf("produced %d batches in %d segments, want %d in 1", pd.totalBatches(), len(pd.segments), n)
	}

	// Delete all but the last record, then restart from the snapshot.
	if err := c.DeleteRecords(topic, 0, n-1); err != nil {
		t.Fatal(err)
	}
	pcl.Close()
	c.Close()
	c = newCluster(t, opts...)
	pd, _ := c.data.tps.getp(topic, 0)
	if pd == nil || pd.totalBatches() != 1 || pd.logStartOffset != n-1 || pd.nbytes != int64(pd.segments[0].index[0].nbytes) {
		t.Fatalf("after reload: want 1 index entry, its bytes, and log start offset %d, got %+v", n-1, pd)
	}

	// Every batch's max timestamp is at or after 0, so the scan starts
	// at the first index entry, which must be the live one.
	req := kmsg.NewPtrListOffsetsRequest()
	rt := kmsg.NewListOffsetsRequestTopic()
	rt.Topic = topic
	rp := kmsg.NewListOffsetsRequestTopicPartition()
	rp.Timestamp = 0
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	cfs.reads.Store(0)
	resp, err := req.RequestWith(ctx, newPlainClient(t, c))
	if err != nil {
		t.Fatal(err)
	}
	p := resp.Topics[0].Partitions[0]
	if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
		t.Fatal(err)
	}
	if p.Offset != n-1 || p.Timestamp != 1000+n-1 {
		t.Errorf("got offset %d timestamp %d, want offset %d timestamp %d", p.Offset, p.Timestamp, n-1, 1000+n-1)
	}
	if reads := cfs.reads.Load(); reads != 1 {
		t.Errorf("the lookup read %d times, want 1 (the one live batch)", reads)
	}

	if err := c.DeleteRecords(topic, 0, n); err != nil {
		t.Fatal(err)
	}
	var nbytes int64
	c.admin(func() { nbytes = pd.nbytes })
	if nbytes != 0 {
		t.Errorf("after deleting every record: got %d bytes, want 0", nbytes)
	}
}

// listOffsetsAt sends one ListOffsets partition through the given broker
// (or any broker when node is -1) and returns its response entry.
func listOffsetsAt(t *testing.T, cl *kgo.Client, node int, topic string, partition int32, ts int64, replicaID int32, isolation int8) kmsg.ListOffsetsResponseTopicPartition {
	t.Helper()
	req := kmsg.NewPtrListOffsetsRequest()
	req.ReplicaID = replicaID
	req.IsolationLevel = isolation
	rt := kmsg.NewListOffsetsRequestTopic()
	rt.Topic = topic
	rp := kmsg.NewListOffsetsRequestTopicPartition()
	rp.Partition = partition
	rp.Timestamp = ts
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)
	var (
		resp kmsg.Response
		err  error
	)
	if node < 0 {
		resp, err = req.RequestWith(context.Background(), cl)
	} else {
		resp, err = cl.Broker(node).Request(context.Background(), req)
	}
	if err != nil {
		t.Fatalf("ListOffsets at %d: %v", ts, err)
	}
	r := resp.(*kmsg.ListOffsetsResponse)
	if len(r.Topics) != 1 || len(r.Topics[0].Partitions) != 1 {
		t.Fatalf("ListOffsets at %d: missing partition response", ts)
	}
	return r.Topics[0].Partitions[0]
}

// TestListOffsetsBrokerChecks verifies the per-partition answers a broker
// gives before and around the offset lookup itself: a partition listed
// twice is INVALID_REQUEST, a negative timestamp the request version does
// not support is UNSUPPORTED_VERSION (checked before the topic is looked
// up), -4 answers like -2, -5 and -6 answer -1 with no tiered storage, an
// answer with no offset carries leader epoch -1, the debugging replica id
// is answered by a follower, a non-consumer replica id ignores the
// isolation level, a timestamp or -3 answer inside an open transaction is
// no answer under read_committed, and the LSO is never below the log start
// offset.
func TestListOffsetsBrokerChecks(t *testing.T) {
	t.Parallel()
	const topic = "list-offsets-checks"
	c := newCluster(t, NumBrokers(2), SeedTopics(1, topic))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pcl := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
	for _, ts := range []int64{1_000, 2_000} {
		if err := pcl.ProduceSync(ctx, &kgo.Record{Value: []byte("v"), Timestamp: time.UnixMilli(ts)}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	pd, _ := c.data.tps.getp(topic, 0)
	leader := pd.leader.node
	var follower int32 = -1
	for _, b := range c.bs {
		if b.node != leader {
			follower = b.node
		}
	}
	if follower < 0 {
		t.Fatal("no follower broker")
	}

	atVersion := func(v int16) *kgo.Client {
		vs := kversion.Stable()
		vs.SetMaxKeyVersion(int16(kmsg.ListOffsets), v)
		return newPlainClient(t, c, kgo.MaxVersions(vs))
	}
	cl := atVersion(10)

	// Duplicate partition: both entries are INVALID_REQUEST.
	{
		req := kmsg.NewPtrListOffsetsRequest()
		req.ReplicaID = -1
		rt := kmsg.NewListOffsetsRequestTopic()
		rt.Topic = topic
		for range 2 {
			rp := kmsg.NewListOffsetsRequestTopicPartition()
			rp.Timestamp = -1
			rt.Partitions = append(rt.Partitions, rp)
		}
		req.Topics = append(req.Topics, rt)
		resp, err := cl.Broker(int(leader)).Request(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		r := resp.(*kmsg.ListOffsetsResponse)
		if len(r.Topics) != 1 || len(r.Topics[0].Partitions) != 2 {
			t.Fatalf("duplicate partition: got %d topics, want 1 with 2 partitions", len(r.Topics))
		}
		for _, p := range r.Topics[0].Partitions {
			if p.ErrorCode != kerr.InvalidRequest.Code {
				t.Errorf("duplicate partition: got %v, want INVALID_REQUEST", kerr.ErrorForCode(p.ErrorCode))
			}
		}
	}

	type want struct {
		err               error
		offset, timestamp int64
		epoch             int32
	}
	check := func(what string, p kmsg.ListOffsetsResponseTopicPartition, w want) {
		t.Helper()
		if err := kerr.ErrorForCode(p.ErrorCode); !errors.Is(err, w.err) {
			t.Errorf("%s: got error %v, want %v", what, err, w.err)
			return
		}
		if w.err == nil && (p.Offset != w.offset || p.Timestamp != w.timestamp || p.LeaderEpoch != w.epoch) {
			t.Errorf("%s: got offset %d timestamp %d epoch %d, want offset %d timestamp %d epoch %d",
				what, p.Offset, p.Timestamp, p.LeaderEpoch, w.offset, w.timestamp, w.epoch)
		}
	}
	none := want{offset: -1, timestamp: -1, epoch: -1}

	// Special timestamps below the version that added them, and any
	// other negative timestamp, are UNSUPPORTED_VERSION, even for a
	// topic that does not exist.
	check("-7", listOffsetsAt(t, cl, int(leader), topic, 0, -7, -1, 0), want{err: kerr.UnsupportedVersion})
	check("-7 unknown topic", listOffsetsAt(t, cl, int(leader), "nope", 0, -7, -1, 0), want{err: kerr.UnsupportedVersion})
	check("-6 at v10", listOffsetsAt(t, cl, int(leader), topic, 0, -6, -1, 0), want{err: kerr.UnsupportedVersion})
	check("-6 at v11", listOffsetsAt(t, atVersion(11), int(leader), topic, 0, -6, -1, 0), none)
	check("-3 at v6", listOffsetsAt(t, atVersion(6), int(leader), topic, 0, -3, -1, 0), want{err: kerr.UnsupportedVersion})
	check("-3 at v7", listOffsetsAt(t, atVersion(7), int(leader), topic, 0, -3, -1, 0), want{offset: 1, timestamp: 2_000, epoch: pd.epoch})
	check("-4 at v7", listOffsetsAt(t, atVersion(7), int(leader), topic, 0, -4, -1, 0), want{err: kerr.UnsupportedVersion})
	check("-4 at v8", listOffsetsAt(t, atVersion(8), int(leader), topic, 0, -4, -1, 0), want{offset: 0, timestamp: -1, epoch: pd.epoch})
	check("-5 at v8", listOffsetsAt(t, atVersion(8), int(leader), topic, 0, -5, -1, 0), want{err: kerr.UnsupportedVersion})
	check("-5 at v9", listOffsetsAt(t, atVersion(9), int(leader), topic, 0, -5, -1, 0), none)

	// No record at or after the timestamp: no offset, no epoch.
	check("beyond the end", listOffsetsAt(t, cl, int(leader), topic, 0, 2_001, -1, 0), none)

	// A consumer must ask the leader; the debugging replica id may ask
	// any replica. A stale epoch is reported before leadership.
	check("consumer at follower", listOffsetsAt(t, cl, int(follower), topic, 0, -1, -1, 0), want{err: kerr.NotLeaderForPartition})
	check("debugging at follower", listOffsetsAt(t, cl, int(follower), topic, 0, -1, -2, 0), want{offset: 2, timestamp: -1, epoch: pd.epoch})
	{
		req := kmsg.NewPtrListOffsetsRequest()
		req.ReplicaID = -1
		rt := kmsg.NewListOffsetsRequestTopic()
		rt.Topic = topic
		rp := kmsg.NewListOffsetsRequestTopicPartition()
		rp.Timestamp = -1
		rp.CurrentLeaderEpoch = pd.epoch + 1
		rt.Partitions = append(rt.Partitions, rp)
		req.Topics = append(req.Topics, rt)
		resp, err := cl.Broker(int(follower)).Request(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		check("unknown epoch at follower", resp.(*kmsg.ListOffsetsResponse).Topics[0].Partitions[0], want{err: kerr.UnknownLeaderEpoch})
	}

	// Open a transaction: the LSO stays at 2 while the HWM moves to 3.
	// Only a consumer's read_committed request answers the LSO.
	txn := newPlainClient(t, c, kgo.DefaultProduceTopic(topic), kgo.TransactionalID("list-offsets-checks"))
	if err := txn.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := txn.ProduceSync(ctx, &kgo.Record{Value: []byte("v"), Timestamp: time.UnixMilli(3_000)}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	check("latest read_committed consumer", listOffsetsAt(t, cl, int(leader), topic, 0, -1, -1, 1), want{offset: 2, timestamp: -1, epoch: pd.epoch})
	check("latest read_committed replica 5", listOffsetsAt(t, cl, int(leader), topic, 0, -1, 5, 1), want{offset: 3, timestamp: -1, epoch: pd.epoch})
	check("latest read_uncommitted consumer", listOffsetsAt(t, cl, int(leader), topic, 0, -1, -1, 0), want{offset: 3, timestamp: -1, epoch: pd.epoch})

	// The record at 3_000 is at offset 2, at the LSO: a read_committed
	// timestamp or -3 lookup that resolves to it answers nothing, and
	// answers it once the transaction commits.
	inTxn := want{offset: 2, timestamp: 3_000, epoch: pd.epoch}
	check("3_000 read_committed open", listOffsetsAt(t, cl, int(leader), topic, 0, 3_000, -1, 1), none)
	check("3_000 read_uncommitted open", listOffsetsAt(t, cl, int(leader), topic, 0, 3_000, -1, 0), inTxn)
	check("-3 read_committed open", listOffsetsAt(t, cl, int(leader), topic, 0, -3, -1, 1), none)
	check("-3 read_uncommitted open", listOffsetsAt(t, cl, int(leader), topic, 0, -3, -1, 0), inTxn)
	if err := txn.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
	check("3_000 read_committed committed", listOffsetsAt(t, cl, int(leader), topic, 0, 3_000, -1, 1), inTxn)
	// The commit marker at offset 3 carries the coordinator's wall clock
	// timestamp, so it is now the max timestamp record; a broker does
	// not skip control batches here either.
	if p := listOffsetsAt(t, cl, int(leader), topic, 0, -3, -1, 1); p.ErrorCode != 0 || p.Offset != 3 || p.Timestamp <= 3_000 {
		t.Errorf("-3 read_committed committed: got error %v offset %d timestamp %d, want offset 3 at the marker's timestamp",
			kerr.ErrorForCode(p.ErrorCode), p.Offset, p.Timestamp)
	}

	// A new transaction holds the LSO at its record at offset 4, until
	// DeleteRecords moves the log start offset past it, to 5.
	if err := txn.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := txn.ProduceSync(ctx, &kgo.Record{Value: []byte("v"), Timestamp: time.UnixMilli(4_000)}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	check("latest read_committed open again", listOffsetsAt(t, cl, int(leader), topic, 0, -1, -1, 1), want{offset: 4, timestamp: -1, epoch: pd.epoch})
	if err := c.DeleteRecords(topic, 0, -1); err != nil {
		t.Fatal(err)
	}
	check("latest read_committed after delete", listOffsetsAt(t, cl, int(leader), topic, 0, -1, -1, 1), want{offset: 5, timestamp: -1, epoch: pd.epoch})
}

// TestListOffsetsNoTimestampSegments verifies the places where records
// with no timestamp at or above zero change an answer, as on a broker.
// A segment with no such record answers its file's modification time as
// its largest timestamp, so a timestamp lookup searches it and finds
// nothing, then moves on to a later segment with real timestamps. -3
// tracks a running max floored at -1 per
// segment, the earliest segment wins a tie, and the answer is the first
// batch at exactly the running max: a batch at -1 can answer, a batch at
// another negative timestamp cannot.
func TestListOffsetsNoTimestampSegments(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		segBytes string
	}{
		{"one_segment", ""},
		{"segment_per_batch", "1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const topic = "list-offsets-no-ts"
			opts := []Opt{NumBrokers(1), SeedTopics(1, topic)}
			if tc.segBytes != "" {
				opts = append(opts, BrokerConfigs(map[string]string{"log.segment.bytes": tc.segBytes}))
			}
			c := newCluster(t, opts...)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			perBatch := tc.segBytes != ""

			pcl := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
			produce := func(ts int64) {
				t.Helper()
				if err := pcl.ProduceSync(ctx, &kgo.Record{Value: []byte("v"), Timestamp: time.UnixMilli(ts)}).FirstErr(); err != nil {
					t.Fatal(err)
				}
			}
			cl := newPlainClient(t, c)
			check := func(what string, p kmsg.ListOffsetsResponseTopicPartition, wantOffset, wantTimestamp int64) {
				t.Helper()
				if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
					t.Fatalf("%s: %v", what, err)
				}
				if p.Offset != wantOffset || p.Timestamp != wantTimestamp {
					t.Errorf("%s: got offset %d timestamp %d, want offset %d timestamp %d", what, p.Offset, p.Timestamp, wantOffset, wantTimestamp)
				}
			}
			pd, _ := c.data.tps.getp(topic, 0)

			// A record at -5 at offset 0: the running max stays -1 and no
			// batch sits at -1, so -3 has no answer. The segment's largest
			// timestamp is its modification time.
			produce(-5)
			check("-3 with only -5", listOffsetsAt(t, cl, -1, topic, 0, -3, -1, 0), -1, -1)
			if got := pd.segments[0].largestTimestamp(); got != pd.segments[0].lastModified || got <= 0 {
				t.Fatalf("segment 0 largest timestamp %d, want its modification time %d", got, pd.segments[0].lastModified)
			}

			// A record at -1 at offset 1. In one segment it is the first
			// batch at the running max of -1, so -3 answers it. In its
			// own segment it ties with segment 0 at -1, segment 0 wins,
			// and segment 0 has no batch at -1.
			produce(-1)
			if perBatch {
				check("-3 with -5 then -1", listOffsetsAt(t, cl, -1, topic, 0, -3, -1, 0), -1, -1)
			} else {
				check("-3 with -5 then -1", listOffsetsAt(t, cl, -1, topic, 0, -3, -1, 0), 1, -1)
			}

			// A record at 5_000 at offset 2: -3 answers it. A lookup at
			// 5_000 or 0 scans past the first two batches to it. With one
			// batch per segment, the first two segments' largest
			// timestamps are their modification times, which are past
			// both targets, so both are searched and hold nothing. A
			// lookup past every modification time finds nothing.
			produce(5_000)
			check("-3 with a real timestamp", listOffsetsAt(t, cl, -1, topic, 0, -3, -1, 0), 2, 5_000)
			check("5_000", listOffsetsAt(t, cl, -1, topic, 0, 5_000, -1, 0), 2, 5_000)
			check("0", listOffsetsAt(t, cl, -1, topic, 0, 0, -1, 0), 2, 5_000)
			future := time.Now().Add(time.Hour).UnixMilli()
			check("future", listOffsetsAt(t, cl, -1, topic, 0, future, -1, 0), -1, -1)

			// Deleting offsets 0 and 1 leaves the lookup at 5_000 on
			// offset 2.
			if err := c.DeleteRecords(topic, 0, 2); err != nil {
				t.Fatal(err)
			}
			check("5_000 after delete", listOffsetsAt(t, cl, -1, topic, 0, 5_000, -1, 0), 2, 5_000)
		})
	}
}

// TestListOffsetsV0 verifies ListOffsets v0 answers OldStyleOffsets the
// way brokers that served v0 did (UnifiedLog.legacyFetchOffsetsBefore):
// the start offsets of the segments last modified at or before the
// timestamp plus the log end offset, descending, at most MaxNumOffsets
// of them; -1 lists from the end and -2 from the start.
func TestListOffsetsV0(t *testing.T) {
	t.Parallel()
	const topic = "list-offsets-v0"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic), BrokerConfigs(map[string]string{"log.segment.bytes": "1"}))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	vs := kversion.Stable()
	vs.SetMaxKeyVersion(int16(kmsg.ListOffsets), 0)
	cl := newPlainClient(t, c, kgo.MaxVersions(vs))
	list := func(ts int64, maxNum int32) []int64 {
		t.Helper()
		req := kmsg.NewPtrListOffsetsRequest()
		req.ReplicaID = -1
		rt := kmsg.NewListOffsetsRequestTopic()
		rt.Topic = topic
		rp := kmsg.NewListOffsetsRequestTopicPartition()
		rp.Timestamp = ts
		rp.MaxNumOffsets = maxNum
		rt.Partitions = append(rt.Partitions, rp)
		req.Topics = append(req.Topics, rt)
		resp, err := req.RequestWith(ctx, cl)
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.Topics) != 1 || len(resp.Topics[0].Partitions) != 1 {
			t.Fatal("missing partition response")
		}
		p := resp.Topics[0].Partitions[0]
		if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
			t.Fatalf("ListOffsets v0 at %d: %v", ts, err)
		}
		return p.OldStyleOffsets
	}
	check := func(what string, got, want []int64) {
		t.Helper()
		if !slices.Equal(got, want) {
			t.Errorf("%s: got %v, want %v", what, got, want)
		}
	}

	// An empty partition lists its start.
	check("empty -1", list(-1, 1), []int64{0})
	check("empty -2", list(-2, 1), []int64{0})

	// Three records, one segment each, at offsets 0, 1, 2.
	pcl := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
	for range 3 {
		if err := pcl.ProduceSync(ctx, kgo.StringRecord("v")).FirstErr(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Millisecond) // separate the segments' modification times
	}
	pd, _ := c.data.tps.getp(topic, 0)
	if len(pd.segments) != 3 {
		t.Fatalf("got %d segments, want 3", len(pd.segments))
	}

	check("-1", list(-1, 1), []int64{3})
	check("-1 all", list(-1, 10), []int64{3, 2, 1, 0})
	check("-1 two", list(-1, 2), []int64{3, 2})
	check("-2", list(-2, 10), []int64{0})
	check("before everything", list(0, 10), nil)
	check("after everything", list(time.Now().Add(time.Hour).UnixMilli(), 10), []int64{3, 2, 1, 0})

	adm := kadm.NewClient(cl)
	for _, test := range []struct {
		name string
		list func(context.Context, ...string) (kadm.ListedOffsets, error)
		want int64
	}{
		{"start", adm.ListStartOffsets, 0},
		{"end", adm.ListEndOffsets, 3},
		{"before everything", func(ctx context.Context, topics ...string) (kadm.ListedOffsets, error) {
			return adm.ListOffsetsAfterMilli(ctx, 0, topics...)
		}, 0},
		{"after everything", func(ctx context.Context, topics ...string) (kadm.ListedOffsets, error) {
			return adm.ListOffsetsAfterMilli(ctx, time.Now().Add(time.Hour).UnixMilli(), topics...)
		}, 3},
	} {
		listed, err := test.list(ctx, topic)
		if err != nil {
			t.Fatal(err)
		}
		if o, _ := listed.Lookup(topic, 0); o.Offset != test.want {
			t.Errorf("kadm %s: got offset %d, want %d", test.name, o.Offset, test.want)
		}
	}

	// A timestamp equal to segment 1's modification time lists from the
	// last segment modified at or before it down to the first.
	mid := pd.segments[1].lastModified
	last := len(pd.segments) - 1
	for last >= 0 && pd.segments[last].lastModified > mid {
		last--
	}
	var want []int64
	for i := last; i >= 0; i-- {
		want = append(want, pd.segments[i].base)
	}
	check("mid", list(mid, 10), want)

	// After deleting offset 0, segment 0 lists from the log start offset.
	if err := c.DeleteRecords(topic, 0, 1); err != nil {
		t.Fatal(err)
	}
	check("-1 all after delete", list(-1, 10), []int64{3, 2, 1})
	check("-2 after delete", list(-2, 10), []int64{1})
}

// TestTransactionLifecycle produces three records inside a transaction and
// reads them back at the given isolation level, before or after the
// transaction ends.
func TestTransactionLifecycle(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		end           kgo.TransactionEndTry
		endBeforeRead bool
		isolation     kgo.IsolationLevel
		nonTxnAfter   int // records produced outside the transaction after it ends
		wantRead      int
		wantLSO       bool // the last stable offset caught up to the high watermark
		rejectTxn     bool // the reader must never see a transactional record
	}{
		{
			name:          "commit-read-committed",
			end:           kgo.TryCommit,
			endBeforeRead: true,
			isolation:     kgo.ReadCommitted(),
			wantRead:      3,
		},
		{
			name:          "abort-read-committed",
			end:           kgo.TryAbort,
			endBeforeRead: true,
			isolation:     kgo.ReadCommitted(),
			nonTxnAfter:   2,
			wantRead:      2,
			wantLSO:       true,
			rejectTxn:     true,
		},
		{
			// Nothing has ended yet, and read_uncommitted sees the
			// records anyway.
			name:      "open-read-uncommitted",
			end:       kgo.TryAbort,
			isolation: kgo.ReadUncommitted(),
			wantRead:  3,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			topic := "txn-" + tc.name

			c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			consumer := newPlainClient(t, c,
				kgo.ConsumeTopics(topic),
				kgo.FetchIsolationLevel(tc.isolation),
			)
			producer := newPlainClient(t, c,
				kgo.DefaultProduceTopic(topic),
				kgo.TransactionalID("txnid-"+tc.name),
			)

			if err := producer.BeginTransaction(); err != nil {
				t.Fatalf("failed to begin transaction: %v", err)
			}
			for i := range 3 {
				if err := producer.ProduceSync(ctx, kgo.StringRecord("txn-"+strconv.Itoa(i))).FirstErr(); err != nil {
					t.Fatalf("failed to produce: %v", err)
				}
			}
			if tc.endBeforeRead {
				if err := producer.EndTransaction(ctx, tc.end); err != nil {
					t.Fatalf("failed to end transaction: %v", err)
				}
			}

			if tc.nonTxnAfter > 0 {
				plain := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
				for i := range tc.nonTxnAfter {
					if err := plain.ProduceSync(ctx, kgo.StringRecord("plain-"+strconv.Itoa(i))).FirstErr(); err != nil {
						t.Fatalf("failed to produce non-txn: %v", err)
					}
				}
			}
			if tc.wantLSO {
				pi := c.PartitionInfo(topic, 0)
				if pi.LastStableOffset != pi.HighWatermark {
					t.Errorf("LSO should equal HWM after abort, got LSO=%d HWM=%d", pi.LastStableOffset, pi.HighWatermark)
				}
			}

			var consumed int
			var values []string
			for consumed < tc.wantRead {
				fs := consumer.PollFetches(ctx)
				if errs := fs.Errors(); len(errs) > 0 {
					t.Fatalf("fetch errors: %v", errs)
				}
				fs.EachRecord(func(r *kgo.Record) { values = append(values, string(r.Value)) })
				consumed += fs.NumRecords()
			}
			if consumed != tc.wantRead {
				t.Errorf("expected %d messages, got %d", tc.wantRead, consumed)
			}
			if tc.rejectTxn {
				for _, v := range values {
					if strings.HasPrefix(v, "txn-") {
						t.Errorf("read_committed consumer saw aborted message: %s", v)
					}
				}
			}

			if !tc.endBeforeRead {
				if err := producer.EndTransaction(ctx, tc.end); err != nil {
					t.Fatalf("failed to end transaction: %v", err)
				}
			}
		})
	}
}

// If a PreCommitFnContext fn adds a topic without a TopicID to an offset
// commit, the whole request must pin to v9 and commit by name: a zero TopicID
// on a v10 wire commits to no topic. The pin is decided after the fn runs.
func TestOffsetCommitV10PinAfterPreCommitFn(t *testing.T) {
	t.Parallel()
	const (
		topic = "commit-v10pin"
		extra = "commit-v10pin-extra"
		group = "g-commit-v10pin"
	)
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic, extra))

	var version atomic.Int32
	var zeroID atomic.Bool
	c.ControlKey(int16(kmsg.OffsetCommit), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		req := kreq.(*kmsg.OffsetCommitRequest)
		version.Store(int32(req.Version))
		for _, rt := range req.Topics {
			if rt.TopicID == ([16]byte{}) {
				zeroID.Store(true)
			}
		}
		return nil, nil, false
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cl := newClient848(t, c,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.FetchMaxWait(250*time.Millisecond),
	)
	produceSync(t, cl, &kgo.Record{Topic: topic, Value: []byte("v")})
	for polled := 0; polled == 0; {
		fs := cl.PollFetches(ctx)
		if err := fs.Err0(); err != nil {
			t.Fatalf("poll: %v", err)
		}
		polled = fs.NumRecords()
	}

	commitCtx := kgo.PreCommitFnContext(ctx, func(req *kmsg.OffsetCommitRequest) error {
		rt := kmsg.NewOffsetCommitRequestTopic()
		rt.Topic = extra // deliberately no TopicID
		rp := kmsg.NewOffsetCommitRequestTopicPartition()
		rp.Partition = 0
		rp.Offset = 7
		rt.Partitions = append(rt.Partitions, rp)
		req.Topics = append(req.Topics, rt)
		return nil
	})
	if err := cl.CommitUncommittedOffsets(commitCtx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	if v := version.Load(); v != 9 {
		t.Errorf("OffsetCommit with an id-less topic went out at v%d, want pinned v9", v)
	}

	adm := kadm.NewClient(cl)
	os, err := adm.FetchOffsets(ctx, group)
	if err != nil {
		t.Fatalf("fetch offsets: %v", err)
	}
	if o, ok := os.Lookup(topic, 0); !ok || o.At != 1 {
		t.Errorf("committed offset for %s: got %+v (ok=%v), want offset 1", topic, o, ok)
	}
	if o, ok := os.Lookup(extra, 0); !ok || o.At != 7 {
		t.Errorf("committed offset for %s: got %+v (ok=%v), want offset 7", extra, o, ok)
	}
}

// Transaction markers are acquired but never returned, so the client acks
// them as gaps. Gaps and user acks for one partition must go out in offset
// order or the broker rejects the partition with INVALID_REQUEST.
func TestIssue1474(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		isolation string
		want      int
	}{
		{"read_uncommitted", 4},
		{"read_committed", 3}, // the aborted record is archived
	} {
		t.Run(tc.isolation, func(t *testing.T) {
			t.Parallel()
			const topic = "issue-1474"
			const group = "issue-1474-group"

			c := newCluster(t, SeedTopics(1, topic))
			c.SetGroupConfigs(group, map[string]string{
				"share.auto.offset.reset": "earliest",
				"share.isolation.level":   tc.isolation,
			})

			// 0 plain, 1 committed, 2 COMMIT marker, 3 aborted, 4 ABORT marker, 5 plain.
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			producer := newPlainClient(t, c, kgo.DefaultProduceTopic(topic))
			produce := func(cl *kgo.Client) {
				if err := cl.ProduceSync(ctx, kgo.StringRecord("v")).FirstErr(); err != nil {
					t.Fatal(err)
				}
			}
			produce(producer)
			for _, commit := range []bool{true, false} {
				txn := newPlainClient(t, c, kgo.DefaultProduceTopic(topic), kgo.TransactionalID(strconv.FormatBool(commit)))
				if err := txn.BeginTransaction(); err != nil {
					t.Fatal(err)
				}
				produce(txn)
				if err := txn.EndTransaction(ctx, kgo.TransactionEndTry(commit)); err != nil {
					t.Fatal(err)
				}
			}
			produce(producer)

			var acks shareAckCollector
			cl := newShareConsumer(t, c, topic, group, acks.opt())
			var n int
			for n < tc.want && ctx.Err() == nil {
				fetches := cl.PollFetches(ctx)
				for _, r := range fetches.Records() {
					r.Ack(kgo.AckAccept)
					n++
				}
			}
			if n != tc.want {
				t.Fatalf("got %d records, want %d", n, tc.want)
			}
			if err := cl.FlushAcks(ctx); err != nil {
				t.Fatal(err)
			}
			for _, r := range acks.snapshot() {
				if r.Err != nil {
					t.Errorf("ack %s/%d: %v", r.Topic, r.Partition, r.Err)
				}
			}
		})
	}
}

// Ensure an idempotent batch that fails after the broker appended it does not
// make the broker ack our next batch as its duplicate. A real broker can
// answer NOT_LEADER_OR_FOLLOWER after appending; the control appends A by
// resending A's request from another client, then fails A.
func TestIssue1484(t *testing.T) {
	t.Parallel()
	const topic = "foo"

	for _, tc := range []struct {
		name string
		err  error // what fails A: RecordRetries(0), or A's canceled context
	}{
		{"record_retries", kerr.NotLeaderForPartition},
		{"record_context", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
			opts := []kgo.Opt{
				kgo.DefaultProduceTopic(topic),
				kgo.ProducerLinger(0),
				kgo.RetryBackoffFn(func(int) time.Duration { return 10 * time.Millisecond }),
			}
			if tc.err != context.Canceled {
				opts = append(opts, kgo.RecordRetries(0))
			}
			cl := newPlainClient(t, c, opts...)
			raw := newPlainClient(t, c)

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			actx, acancel := context.WithCancel(ctx)
			defer acancel()

			produceSync(t, cl, kgo.StringRecord("W"))

			var calls atomic.Int32
			c.ControlKey(int16(kmsg.Produce), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
				if calls.Add(1) > 1 {
					return nil, nil, false // our resend of A
				}
				req := kreq.(*kmsg.ProduceRequest)
				resend := *req
				c.SleepControl(func() {
					if _, err := raw.Request(ctx, &resend); err != nil {
						t.Errorf("resending A: %v", err)
					}
				})
				if tc.err == context.Canceled {
					acancel()
				}
				resp := req.ResponseKind().(*kmsg.ProduceResponse)
				st := kmsg.NewProduceResponseTopic()
				st.Topic = req.Topics[0].Topic
				st.TopicID = req.Topics[0].TopicID
				sp := kmsg.NewProduceResponseTopicPartition()
				sp.ErrorCode = kerr.NotLeaderForPartition.Code
				st.Partitions = append(st.Partitions, sp)
				resp.Topics = append(resp.Topics, st)
				return resp, nil, true
			})

			if err := cl.ProduceSync(actx, kgo.StringRecord("A")).FirstErr(); !errors.Is(err, tc.err) {
				t.Fatalf("A: got %v, want %v", err, tc.err)
			}
			b, err := cl.ProduceSync(ctx, kgo.StringRecord("B")).First()
			if err != nil {
				t.Fatalf("B: %v", err)
			}
			if b.Offset != 2 {
				t.Fatalf("B acked at offset %d, want 2", b.Offset)
			}

			consumer := newPlainClient(t, c, kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
			var got []string
			for _, r := range consumeN(t, consumer, 3, 5*time.Second) {
				got = append(got, string(r.Value))
			}
			if want := []string{"W", "A", "B"}; !slices.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
}

// Ensure failing a written batch on one partition does not duplicate a batch
// another partition has in flight. The epoch bump must not move X to the new
// epoch at sequence 0: the broker cannot dedupe that against X's append under
// the old epoch.
func TestIssue1484OtherPartition(t *testing.T) {
	t.Parallel()
	const fail, keep = "fail", "keep"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, fail, keep))
	cl := newPlainClient(t, c,
		kgo.ManualFlushing(), // A and X go in one request
		kgo.RecordRetries(0),
		kgo.RetryBackoffFn(func(int) time.Duration { return 10 * time.Millisecond }),
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	flush := func(chs ...<-chan error) []error {
		if err := cl.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		var errs []error
		for _, ch := range chs {
			errs = append(errs, <-ch)
		}
		return errs
	}
	if err := errors.Join(flush(produceCh(ctx, cl, fail, "W"), produceCh(ctx, cl, keep, "W"))...); err != nil {
		t.Fatal(err)
	}

	// A is rejected and fails, which bumps the epoch. X is appended but
	// answered REQUEST_TIMED_OUT, so we resend it after the bump.
	c.Fault(
		Fault{Keys: []kmsg.Key{kmsg.Produce}, Topic: fail, Err: kerr.NotLeaderForPartition},
		Fault{Keys: []kmsg.Key{kmsg.Produce}, Topic: keep, Err: kerr.RequestTimedOut},
	)
	errs := flush(produceCh(ctx, cl, fail, "A"), produceCh(ctx, cl, keep, "X"))
	if !errors.Is(errs[0], kerr.NotLeaderForPartition) || errs[1] != nil {
		t.Fatalf("A, X: got %v, want %v, nil", errs, kerr.NotLeaderForPartition)
	}
	if err := flush(produceCh(ctx, cl, keep, "Y"))[0]; err != nil {
		t.Fatalf("Y: %v", err)
	}

	consumer := newPlainClient(t, c, kgo.ConsumeTopics(keep), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	var got []string
	for _, r := range consumeN(t, consumer, 3, 5*time.Second) {
		got = append(got, string(r.Value))
	}
	if want := []string{"W", "X", "Y"}; !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// TestIssue1485 verifies that an eager member does not keep consuming
// partitions that were revoked while fetchOffsets waited on its OffsetFetch,
// with and without an AdjustFetchOffsetsFn (#1485 used one). The broker holds
// member A's OffsetFetch until A's OnPartitionsRevoked releases it, and the
// callback returns only once fetchOffsets has the response or was canceled.
func TestIssue1485(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		opts []kgo.Opt
	}{
		{"no_adjust_fn", nil},
		{"adjust_fn", []kgo.Opt{kgo.AdjustFetchOffsetsFn(func(_ context.Context, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
			return offsets, nil
		})}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const (
				topic        = "issue-1485"
				group        = "issue-1485-g"
				partitions   = 4
				perPartition = 100
			)
			c := newCluster(t, SeedTopics(partitions, topic))

			producer := newPlainClient(t, c, kgo.RecordPartitioner(kgo.ManualPartitioner()))
			var records []*kgo.Record
			for i := range partitions * perPartition {
				records = append(records, &kgo.Record{Topic: topic, Partition: int32(i % partitions), Value: []byte("v" + strconv.Itoa(i))})
			}
			produceSync(t, producer, records...)

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			held, release := hold(c, kmsg.OffsetFetch, 0)
			logger := &fetchReturnedLogger{returned: make(chan struct{})}

			var (
				mu    sync.Mutex
				owned = make(map[int32]bool)
				first sync.Once
			)
			a := newPlainClient(t, c, append([]kgo.Opt{
				kgo.ConsumeTopics(topic),
				kgo.ConsumerGroup(group),
				kgo.Balancers(kgo.RoundRobinBalancer()),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
				kgo.DisableAutoCommit(),
				kgo.FetchMaxWait(50 * time.Millisecond),
				kgo.HeartbeatInterval(30 * time.Second), // a heartbeat would wait behind the held OffsetFetch
				kgo.WithLogger(logger),
				kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
					mu.Lock()
					defer mu.Unlock()
					for _, p := range m[topic] {
						owned[p] = true
					}
				}),
				kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, m map[string][]int32) {
					mu.Lock()
					for _, p := range m[topic] {
						delete(owned, p)
					}
					mu.Unlock()
					first.Do(func() {
						release()
						select {
						case <-logger.returned:
						case <-time.After(10 * time.Second):
							t.Error("fetchOffsets never got the released OffsetFetch")
						}
					})
				}),
			}, tc.opts...)...)

			// A joins alone, owns everything, and its OffsetFetch is now held.
			select {
			case <-held:
			case <-ctx.Done():
				t.Fatal("A never issued its OffsetFetch")
			}

			// B's join puts the group into PreparingRebalance; A then rejoins on
			// demand rather than on a heartbeat error.
			newPlainClient(t, c,
				kgo.ConsumeTopics(topic),
				kgo.ConsumerGroup(group),
				kgo.Balancers(kgo.RoundRobinBalancer()),
			)
			if _, err := c.WaitGroupInfo(ctx, group, func(g *GroupInfo) bool {
				return g != nil && g.State == "PreparingRebalance" && len(g.Members) == 2
			}); err != nil {
				t.Fatalf("group never prepared to rebalance with B joined: %v", err)
			}
			a.ForceRebalance()

			// Consume until A has every record of every partition it owns in the
			// new session. Any record outside the current assignment is a cursor
			// that survived the revoke.
			seen := make(map[int32]int)
			for {
				fs := a.PollFetches(ctx)
				mu.Lock()
				var stale []string
				fs.EachRecord(func(r *kgo.Record) {
					if !owned[r.Partition] {
						stale = append(stale, "p"+strconv.Itoa(int(r.Partition))+"@"+strconv.FormatInt(r.Offset, 10))
					}
					seen[r.Partition]++
				})
				done := len(owned) > 0 && len(owned) < partitions
				for p := range owned {
					if seen[p] < perPartition {
						done = false
					}
				}
				mu.Unlock()
				if len(stale) > 0 {
					t.Fatalf("A polled %d records for partitions it does not own, e.g. %v", len(stale), stale[:min(10, len(stale))])
				}
				if done {
					return
				}
				if ctx.Err() != nil {
					mu.Lock()
					t.Errorf("A owns %v but consumed %v", owned, seen)
					mu.Unlock()
					t.FailNow()
				}
			}
		})
	}
}

// fetchReturnedLogger closes returned the first time kgo logs that
// fetchOffsets has its OffsetFetch response, or that it was canceled while
// waiting for it.
type fetchReturnedLogger struct {
	returned chan struct{}
	once     sync.Once
}

func (*fetchReturnedLogger) Level() kgo.LogLevel { return kgo.LogLevelDebug }

func (l *fetchReturnedLogger) Log(_ kgo.LogLevel, msg string, _ ...any) {
	if msg == "fetch offsets returned" || msg == "fetch offsets failed due to context cancelation" {
		l.once.Do(func() { close(l.returned) })
	}
}

// Ensure a static member that closes after revoking a partition in a
// cooperative rebalance, but before the rejoin that lets the group assign
// it, leaves the group. Otherwise its restart takes back its old assignment
// with no rebalance, and nothing assigns the partition.
func TestIssue1483(t *testing.T) {
	t.Parallel()
	const (
		moving = "issue-1483-moving"
		other  = "issue-1483-other"
		group  = "issue-1483-group"
	)
	c := newCluster(t, SeedTopics(2, moving), SeedTopics(1, other))
	member := func(topic, instance string, opts ...kgo.Opt) *kgo.Client {
		return newPlainClient(t, c, append([]kgo.Opt{
			kgo.ConsumeTopics(topic),
			kgo.ConsumerGroup(group),
			kgo.InstanceID(instance),
			kgo.HeartbeatInterval(100 * time.Millisecond),
		}, opts...)...)
	}

	// The leader consumes another topic, so the partition that moves is
	// A's.
	member(other, "leader")
	waitStable(t, c, group, 1)

	// After A revokes the partition, its queued rejoin ends the session.
	// A blocks in that session-end revoke, so Close cancels the group
	// before A rejoins.
	var revoked atomic.Bool
	blocked := make(chan struct{}, 1)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	canceled := &canceledLogWatch{msg: "heartbeat errored again while waiting for user revoke to finish", seen: make(chan struct{}, 1)}
	a := member(moving, "a",
		kgo.WithLogger(canceled),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
			if len(lost) > 0 {
				revoked.Store(true)
				return
			}
			if revoked.Load() {
				select {
				case blocked <- struct{}{}:
				default:
				}
				<-release
			}
		}),
	)
	t.Cleanup(unblock) // runs before A's Close
	waitStable(t, c, group, 2)

	member(moving, "c") // takes one of A's partitions
	waitCh(t, blocked, "A never blocked revoking")

	closed := make(chan struct{})
	go func() {
		defer close(closed)
		a.Close()
	}()
	waitCh(t, canceled.seen, "A's session never saw the close")
	unblock()
	waitCh(t, closed, "A's Close never returned")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.WaitGroupInfo(ctx, group, func(g *GroupInfo) bool {
		return g != nil && g.State == "Stable" && g.NumAssigned() == 3
	}); err != nil {
		t.Fatalf("moved partition still unassigned: %+v", c.GroupInfo(group).Members)
	}
}

// canceledLogWatch signals seen when a client logs msg with a canceled
// context error.
type canceledLogWatch struct {
	msg  string
	seen chan struct{}
}

func (*canceledLogWatch) Level() kgo.LogLevel { return kgo.LogLevelInfo }

func (l *canceledLogWatch) Log(_ kgo.LogLevel, msg string, keyvals ...any) {
	if msg != l.msg {
		return
	}
	for i := 0; i+1 < len(keyvals); i += 2 {
		if err, ok := keyvals[i+1].(error); ok && errors.Is(err, context.Canceled) {
			select {
			case l.seen <- struct{}{}:
			default:
			}
		}
	}
}

// Ensure Close returns while every SyncGroup fails with
// REBALANCE_IN_PROGRESS: a member that is leaving must stop rejoining and
// leave.
func TestIssue1500(t *testing.T) {
	t.Parallel()
	const (
		topic = "issue-1500"
		group = "issue-1500-group"
	)
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))

	// Every SyncGroup answers that the group began another rebalance, so
	// the member rejoins after each sync and never gets an assignment.
	h := c.Fault(Fault{
		Keys:  []kmsg.Key{kmsg.SyncGroup},
		Group: group,
		Err:   kerr.RebalanceInProgress,
		Count: -1,
	})
	defer h.Remove() // let a hung Close finish during cleanup

	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
	)
	waitHits(t, h, 3, "the member never rejoined after a failed sync")

	closed := make(chan struct{})
	go func() {
		defer close(closed)
		cl.Close()
	}()
	waitCh(t, closed, "Close never returned while every sync failed")
	if g := c.GroupInfo(group); g == nil || len(g.Members) != 0 {
		t.Fatalf("member did not leave the group: %+v", g)
	}
}

// TestIssue1531 fails every request of one key to a partition's leader, as
// when the leader dies, so the client backs off and triggers a metadata
// update after each failure. With the backoff shorter than MetadataMinAge,
// every other trigger arrives inside the min age. The client must hold such
// a trigger until the min age passes: if it drops the trigger, metadata
// refreshes at twice the backoff instead of every MetadataMinAge, and the
// client finds a new leader that much later.
func TestIssue1531(t *testing.T) {
	const (
		topic   = "issue-1531"
		minAge  = time.Second
		backoff = 800 * time.Millisecond
	)
	for _, test := range []struct {
		key    kmsg.Key
		client func(*testing.T, *Cluster, ...kgo.Opt) *kgo.Client
	}{
		{kmsg.Fetch, func(t *testing.T, c *Cluster, opts ...kgo.Opt) *kgo.Client {
			return newPlainClient(t, c, append(opts, kgo.ConsumeTopics(topic))...)
		}},
		{kmsg.ShareFetch, func(t *testing.T, c *Cluster, opts ...kgo.Opt) *kgo.Client {
			c.SetGroupConfigs(topic, map[string]string{"share.auto.offset.reset": "earliest"})
			return newShareConsumer(t, c, topic, topic, opts...)
		}},
	} {
		t.Run(kmsg.NameForKey(int16(test.key)), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var stack VirtualNetwork
				c := newCluster(t, NumBrokers(2), Ports(19531, 19532), ListenFn(stack.Listen), SeedTopics(1, topic))
				if err := c.MoveTopicPartition(topic, 0, 0); err != nil {
					t.Fatal(err)
				}

				var (
					mu    sync.Mutex
					down  bool
					metas []time.Time
				)
				c.Control(func(kreq kmsg.Request) (kmsg.Response, error, bool) {
					c.KeepControl()
					mu.Lock()
					defer mu.Unlock()
					switch {
					case !down:
					case kreq.Key() == int16(kmsg.Metadata):
						metas = append(metas, time.Now())
					case kreq.Key() == int16(test.key) && c.CurrentNode() == 0:
						return nil, errors.New("leader down"), true // closes the connection
					}
					return nil, nil, false
				})

				cl := test.client(t, c,
					kgo.Dialer(stack.DialContext),
					kgo.DefaultProduceTopic(topic),
					kgo.MetadataMinAge(minAge),
					kgo.RetryBackoffFn(func(int) time.Duration { return backoff }),
				)
				if err := cl.ProduceSync(context.Background(), kgo.StringRecord("v")).FirstErr(); err != nil {
					t.Fatal(err)
				}
				// A consumer that has consumed a record keeps fetching
				// from the leader.
				consumeN(t, cl, 1, 5*time.Second)

				mu.Lock()
				down = true
				mu.Unlock()
				time.Sleep(10 * minAge)

				mu.Lock()
				defer mu.Unlock()
				var gaps []time.Duration
				for i := 1; i < len(metas); i++ {
					gaps = append(gaps, metas[i].Sub(metas[i-1]))
				}
				// A dropped trigger leaves a gap of 2*backoff, and an
				// update that does not wait out the min age leaves a gap
				// of backoff.
				if len(gaps) < 3 || slices.ContainsFunc(gaps, func(gap time.Duration) bool { return gap < minAge || gap >= 2*backoff }) {
					t.Errorf("metadata requests %v apart while the leader is down, want every %v (MetadataMinAge)", gaps, minAge)
				}
			})
		})
	}
}

// Ensure DescribeAllLogDirs and AlterAllReplicaLogDirs keep every broker's
// results when a shard is retried. kgo reshards the retried request to every
// replica of its partitions, so a broker that already answered can answer
// again, and kadm previously replaced the broker's first response.
func TestKadmLogDirsRetriedShard(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(3))
	adm := kadm.NewClient(newPlainClient(t, c, kgo.RetryBackoffFn(func(int) time.Duration { return 10 * time.Millisecond })))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Partition 0 is on brokers 0 and 1, and partition 1 is on brokers 1
	// and 2. Failing broker 0 once reshards partition 0 to brokers 0 and
	// 1, and broker 1 answers again with partition 0 alone.
	if _, err := adm.CreateTopics(ctx, 2, 2, nil, "t"); err != nil {
		t.Fatal(err)
	}
	for p := range int32(2) {
		if err := c.MoveTopicPartition("t", p, p); err != nil {
			t.Fatal(err)
		}
	}
	s := kadm.TopicsSet{"t": {0: {}, 1: {}}}
	// Open the connection to broker 0 first, so the EOF from the close
	// below is not on that connection's first read.
	dirs, err := adm.DescribeAllLogDirs(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	var alter kadm.AlterReplicaLogDirsReq
	alter.Add(dirs.Sorted()[0].Dir, s)

	for _, test := range []struct {
		key kmsg.Key
		run func() (int, error) // replicas in the result
	}{
		{kmsg.DescribeLogDirs, func() (int, error) {
			ds, err := adm.DescribeAllLogDirs(ctx, s)
			var n int
			for _, d := range ds {
				d.EachPartition(func(kadm.DescribedLogDirPartition) { n++ })
			}
			return n, err
		}},
		{kmsg.AlterReplicaLogDirs, func() (int, error) {
			rs, err := adm.AlterAllReplicaLogDirs(ctx, alter)
			return len(rs.Sorted()), err
		}},
	} {
		c.ControlKey(int16(test.key), func(kmsg.Request) (kmsg.Response, error, bool) {
			if c.CurrentNode() != 0 {
				return nil, nil, false
			}
			return nil, errors.New("broker down"), true // closes the connection
		})
		if n, err := test.run(); err != nil || n != 4 {
			t.Errorf("%s with a retried shard: %d replicas, err %v; want 4", test.key.Name(), n, err)
		}
	}
}

// Ensure sharded requests retry if FindCoordinator fails, if a cached
// coordinator or leader is down or removed, or if a coordinator moved.
func TestShardedRequestsRetry(t *testing.T) {
	t.Parallel()
	names := []string{"a", "b", "c"}

	offsetFetch := kmsg.NewPtrOffsetFetchRequest()
	addToTxn := kmsg.NewPtrAddPartitionsToTxnRequest()
	shareOffsets := kmsg.NewPtrDescribeShareGroupOffsetsRequest()
	for _, name := range names {
		g := kmsg.NewOffsetFetchRequestGroup()
		g.Group = name
		offsetFetch.Groups = append(offsetFetch.Groups, g)
		x := kmsg.NewAddPartitionsToTxnRequestTransaction()
		x.TransactionalID = name
		x.Topics = []kmsg.AddPartitionsToTxnRequestTransactionTopic{{Topic: "t", Partitions: []int32{0}}}
		addToTxn.Transactions = append(addToTxn.Transactions, x)
		s := kmsg.NewDescribeShareGroupOffsetsRequestGroup()
		s.GroupID = name
		s.Topics = []kmsg.DescribeShareGroupOffsetsRequestGroupTopic{{Topic: "t", Partitions: []int32{0}}}
		shareOffsets.Groups = append(shareOffsets.Groups, s)
	}
	describe := kmsg.NewPtrDescribeGroupsRequest()
	describe.Groups = names
	del := kmsg.NewPtrDeleteGroupsRequest()
	del.Groups = names
	describeTxns := kmsg.NewPtrDescribeTransactionsRequest()
	describeTxns.TransactionalIDs = names
	describe848 := kmsg.NewPtrConsumerGroupDescribeRequest()
	describe848.Groups = names
	describeShare := kmsg.NewPtrShareGroupDescribeRequest()
	describeShare.GroupIDs = names

	issue := func(cl *kgo.Client, req kmsg.Request) (err error) {
		for _, shard := range cl.RequestSharded(context.Background(), req) {
			err = errors.Join(err, shard.Err)
		}
		return err
	}
	retryFast := kgo.RetryBackoffFn(func(int) time.Duration { return 10 * time.Millisecond })
	find := []kmsg.Key{kmsg.FindCoordinator}

	for _, req := range []kmsg.Request{offsetFetch, addToTxn, shareOffsets, describe, del, describeTxns, describe848, describeShare} {
		t.Run(kmsg.NameForKey(req.Key()), func(t *testing.T) {
			t.Parallel()
			c := newCluster(t, NumBrokers(3))

			// The retry loads all three coordinators with one FindCoordinator.
			c.Fault(Fault{Keys: find, Err: kerr.CoordinatorNotAvailable, Count: 1})
			finds := c.Fault(Fault{Keys: find, Observe: true, Count: -1})
			cl := newPlainClient(t, c, retryFast)
			if err := issue(cl, req); err != nil || finds.Hits() != 1 {
				t.Errorf("after a retryable FindCoordinator error: err %v and %d more FindCoordinator requests, want no error and 1", err, finds.Hits())
			}

			if err := c.RemoveNode(c.CoordinatorFor(names[0])); err != nil {
				t.Fatal(err)
			}
			if err := issue(cl, req); err != nil {
				t.Errorf("after a cached coordinator died: %v", err)
			}

			denied := c.Fault(Fault{Keys: find, Err: kerr.GroupAuthorizationFailed, Count: -1})
			if err := issue(newPlainClient(t, c, retryFast), req); !errors.Is(err, kerr.GroupAuthorizationFailed) || denied.Hits() != 1 {
				t.Errorf("after a non-retryable FindCoordinator error: err %v and %d FindCoordinator requests, want GROUP_AUTHORIZATION_FAILED and 1", err, denied.Hits())
			}

			// The broker answers NOT_COORDINATOR for "b" and "c", and the
			// next FindCoordinator fails with an EOF. The retry loads both
			// coordinators with one FindCoordinator.
			c = newCluster(t, NumBrokers(1))
			cl = newPlainClient(t, c, retryFast)
			if err := issue(cl, req); err != nil {
				t.Fatal(err)
			}
			key := []kmsg.Key{kmsg.Key(req.Key())}
			var moved []Fault
			for _, name := range names[1:] {
				moved = append(moved, Fault{Keys: key, Group: name, Err: kerr.NotCoordinator}, Fault{Keys: key, TxnID: name, Err: kerr.NotCoordinator})
			}
			movedHits := c.Fault(moved...)
			c.ControlKey(int16(kmsg.FindCoordinator), func(kmsg.Request) (kmsg.Response, error, bool) {
				return nil, errors.New("close the connection"), true
			})
			finds = c.Fault(Fault{Keys: find, Observe: true, Count: -1})
			sent := c.Fault(Fault{Keys: key, Observe: true, Count: -1})
			wantSent := 3
			if _, ok := req.(*kmsg.DeleteGroupsRequest); ok {
				wantSent = 2 // we do not send "a" again
			}
			if err := issue(cl, req); err != nil || movedHits.Hits() == 0 || finds.Hits() != 1 || sent.Hits() != wantSent {
				t.Errorf(`after the coordinators for "b" and "c" moved: err %v, %d NOT_COORDINATOR, %d FindCoordinator, and sent %d times; want no error, at least 1 NOT_COORDINATOR, 1 FindCoordinator, and sent %d times`, err, movedHits.Hits(), finds.Hits(), sent.Hits(), wantSent)
			}
		})
	}

	// The broker deletes "a" in the first try and "b" in the second. If we
	// sent "a" again, "a" would fail with GROUP_ID_NOT_FOUND.
	t.Run("DeleteGroups, one coordinator moved", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		c := newCluster(t, NumBrokers(1), SeedTopics(1, "t"))
		adm := kadm.NewClient(newPlainClient(t, c, retryFast))
		for _, group := range names[:2] {
			var os kadm.Offsets
			os.AddOffset("t", 0, 1, -1)
			if err := adm.CommitAllOffsets(ctx, group, os); err != nil {
				t.Fatal(err)
			}
		}
		c.Fault(Fault{Keys: []kmsg.Key{kmsg.DeleteGroups}, Group: "b", Err: kerr.NotCoordinator, Count: 1})
		rs, err := adm.DeleteGroups(ctx, "a", "b")
		if err != nil || len(rs) != 2 || rs.Error() != nil {
			t.Errorf("responses %v, err %v; want both groups deleted", rs, err)
		}
	})

	deleteRecords := kmsg.NewPtrDeleteRecordsRequest()
	deleteRecords.Topics = []kmsg.DeleteRecordsRequestTopic{{Topic: "t", Partitions: []kmsg.DeleteRecordsRequestTopicPartition{{}}}}
	leaderEpoch := kmsg.NewPtrOffsetForLeaderEpochRequest()
	leaderEpoch.Topics = []kmsg.OffsetForLeaderEpochRequestTopic{{Topic: "t", Partitions: []kmsg.OffsetForLeaderEpochRequestTopicPartition{{CurrentLeaderEpoch: -1}}}}
	producers := kmsg.NewPtrDescribeProducersRequest()
	producers.Topics = []kmsg.DescribeProducersRequestTopic{{Topic: "t", Partitions: []int32{0}}}
	markers := kmsg.NewPtrWriteTxnMarkersRequest()
	markers.Markers = []kmsg.WriteTxnMarkersRequestMarker{{ProducerID: 1, Topics: []kmsg.WriteTxnMarkersRequestMarkerTopic{{Topic: "t", Partitions: []int32{0}}}}}
	for _, req := range []kmsg.Request{listOffsetsReq("t", 0), deleteRecords, leaderEpoch, producers, markers} {
		t.Run(kmsg.NameForKey(req.Key()), func(t *testing.T) {
			t.Parallel()
			c := newCluster(t, NumBrokers(3), SeedTopics(1, "t"))
			cl := newPlainClient(t, c, retryFast)
			if err := issue(cl, req); err != nil { // cache the leader
				t.Fatal(err)
			}
			if err := c.RemoveNode(c.LeaderFor("t", 0)); err != nil {
				t.Fatal(err)
			}
			if err := issue(cl, req); err != nil {
				t.Errorf("after the leader died: %v", err)
			}

			// A metadata update can remove the leader from the client's
			// brokers after the sharder loads the leader. The Metadata
			// response below has the same effect: the response names
			// leader 99, and the response's brokers do not include 99.
			c = newCluster(t, NumBrokers(3), SeedTopics(1, "t"))
			metaReq := kmsg.NewPtrMetadataRequest()
			metaReq.Topics = []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr("t")}}
			meta, err := metaReq.RequestWith(context.Background(), newPlainClient(t, c))
			if err != nil {
				t.Fatal(err)
			}
			meta.Topics[0].Partitions[0].Leader = 99
			c.ControlKey(int16(kmsg.Metadata), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
				if len(kreq.(*kmsg.MetadataRequest).Topics) == 0 {
					return nil, nil, false
				}
				meta.Version = kreq.GetVersion()
				return meta, nil, true
			})
			if err := issue(newPlainClient(t, c, retryFast), req); err != nil {
				t.Errorf("after the leader was removed: %v", err)
			}
		})
	}

	// ListGroups asks each broker for that broker's groups. No other broker
	// can answer for a broker that is down, so we do not retry.
	t.Run("ListGroups, broker down", func(t *testing.T) {
		t.Parallel()
		c := newCluster(t, NumBrokers(3))
		var dials atomic.Int32
		cl := newPlainClient(t, c, retryFast, kgo.SeedBrokers(c.ListenAddrs()[1]), kgo.Dialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
			if addr == c.ListenAddrs()[0] {
				dials.Add(1)
				return nil, &net.OpError{Op: "dial", Net: network, Err: syscall.ECONNREFUSED}
			}
			return new(net.Dialer).DialContext(ctx, network, addr)
		}))
		if err := issue(cl, kmsg.NewPtrListGroupsRequest()); err == nil || dials.Load() != 1 {
			t.Errorf("err %v after %d dials, want an error after 1", err, dials.Load())
		}
	})

	// The error names the group. We must still retry groups that have the
	// same unknown coordinator with one FindCoordinator.
	t.Run("DescribeGroups, unknown coordinator", func(t *testing.T) {
		t.Parallel()
		c := newCluster(t, NumBrokers(1))
		var finds atomic.Int32
		c.ControlKey(int16(kmsg.FindCoordinator), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
			c.KeepControl()
			finds.Add(1)
			resp := kreq.ResponseKind().(*kmsg.FindCoordinatorResponse)
			for _, key := range kreq.(*kmsg.FindCoordinatorRequest).CoordinatorKeys {
				resp.Coordinators = append(resp.Coordinators, kmsg.FindCoordinatorResponseCoordinator{Key: key, NodeID: 99})
			}
			return resp, nil, true
		})
		if err := issue(newPlainClient(t, c, retryFast, kgo.RequestRetries(2)), describe); err == nil || finds.Load() != 3 {
			t.Errorf("err %v after %d FindCoordinator requests, want an error after 3", err, finds.Load())
		}
	})

	// Kafka before 3.0 supports one group per OffsetFetch. If we learn that
	// the broker is too old, we must split the OffsetFetch, even after
	// several FindCoordinator requests failed.
	t.Run("OffsetFetch, old broker", func(t *testing.T) {
		t.Parallel()
		versions := kversion.V3_0_0()
		versions.SetMaxKeyVersion(int16(kmsg.OffsetFetch), 7)
		c := newCluster(t, NumBrokers(1), MaxVersions(versions))
		c.Fault(Fault{Keys: find, Err: kerr.CoordinatorNotAvailable, Count: 4})
		if err := issue(newPlainClient(t, c, retryFast), offsetFetch); err != nil {
			t.Error(err)
		}
	})
}

// TestRequestRefusedBeforeWrite verifies that the client refuses a request
// larger than BrokerMaxWriteBytes, or with a field too long to encode,
// instead of writing it. No other test covers the client's write limit, and
// kgo's own tests have no broker to reach these checks.
func TestRequestRefusedBeforeWrite(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(1), SeedTopics(200, "many"))
	cl := newPlainClient(t, c, kgo.ProducerBatchMaxBytes(512), kgo.BrokerMaxWriteBytes(1<<10))

	req := kmsg.NewPtrMetadataRequest()
	for i := range 100 { // over 1KiB of topic names
		rt := kmsg.NewMetadataRequestTopic()
		rt.Topic = kmsg.StringPtr("topic-" + strconv.Itoa(i))
		req.Topics = append(req.Topics, rt)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := req.RequestWith(ctx, cl); err == nil || !strings.Contains(err.Error(), "exceeds BrokerMaxWriteBytes") {
		t.Fatalf("got error %v, want one saying the request exceeds BrokerMaxWriteBytes", err)
	}

	// A string too long for its length prefix is refused on every path to a
	// broker, at a flexible version and at a classic one: through the
	// client, through a chosen broker, and for a request the client pins
	// to an old version.
	long := strings.Repeat("a", math.MaxInt16+1)
	big := newPlainClient(t, c) // the default BrokerMaxWriteBytes, so only the string's length refuses
	v := kversion.Stable()
	v.SetMaxKeyVersion(int16(kmsg.IncrementalAlterConfigs), 0)
	pinned := newPlainClient(t, c, kgo.MaxVersions(v))
	offsetDelete := kmsg.NewPtrOffsetDeleteRequest() // never flexible
	offsetDelete.Group = "g"
	odt := kmsg.NewOffsetDeleteRequestTopic()
	odt.Topic = long
	offsetDelete.Topics = append(offsetDelete.Topics, odt)
	alter := kmsg.NewPtrIncrementalAlterConfigsRequest() // classic only at v0
	ar := kmsg.NewIncrementalAlterConfigsRequestResource()
	ar.ResourceType, ar.ResourceName = kmsg.ConfigResourceTypeTopic, "many"
	ac := kmsg.NewIncrementalAlterConfigsRequestResourceConfig()
	ac.Name, ac.Value = "retention.ms", &long
	ar.Configs = append(ar.Configs, ac)
	alter.Resources = append(alter.Resources, ar)
	for name, fn := range map[string]func() error{
		"Client.Request": func() error { _, err := big.Request(ctx, offsetDelete); return err },
		"Broker.Request": func() error { _, err := discoverBroker(t, big).Request(ctx, offsetDelete); return err },
		"flexible":       func() error { _, err := big.Request(ctx, alter); return err },
		"pinned classic": func() error { _, err := pinned.Request(ctx, alter); return err },
	} {
		if err := fn(); err == nil || !strings.Contains(err.Error(), "too long to encode") {
			t.Errorf("%s: got error %v, want one saying a field is too long to encode", name, err)
		}
	}

	// A fetch of 200 partitions is over 1KiB as well. The poller gets the
	// error, rather than a consumer that stalls. The first fetch can go
	// out before every partition is assigned and fit in 1KiB, so a short
	// FetchMaxWait ends that fetch well before our context ends.
	offsets := make(map[int32]kgo.Offset)
	for p := range int32(200) {
		offsets[p] = kgo.NewOffset().At(0)
	}
	consumer := newPlainClient(t, c, kgo.ProducerBatchMaxBytes(512), kgo.BrokerMaxWriteBytes(1<<10), kgo.FetchMaxWait(250*time.Millisecond), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{"many": offsets}))
	if err := consumer.PollFetches(ctx).Err0(); err == nil || !strings.Contains(err.Error(), "exceeds BrokerMaxWriteBytes") {
		t.Errorf("poll got error %v, want one saying the request exceeds BrokerMaxWriteBytes", err)
	}
}

// TestPausedTopicSplitAcrossFetchEntries verifies that pausing a topic whose
// partitions a fetch response carries in two entries keeps the cursors of the
// later entry (#1592). Like Kafka, we answer an incremental fetch in session
// order and move a partition that returned records to the end. Once b/0 and
// then a/1 return records, the order is a/0, b/0, a/1, so a fetch of all
// three splits topic "a". A fetch of only a/0 and a/1 does not: we drop the
// unchanged b/0 before we group partitions into entries.
func TestPausedTopicSplitAcrossFetchEntries(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(1), SeedTopics(2, "a"), SeedTopics(1, "b"))
	cl := newPlainClient(t, c, kgo.ConsumeTopics("a", "b"))
	producer := newPlainClient(t, c, kgo.RecordPartitioner(kgo.ManualPartitioner()))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// toEnd moves each partition, in turn, to the end of the session order.
	toEnd := func(tps ...tp) {
		for _, tp := range tps {
			produceSync(t, producer, &kgo.Record{Topic: tp.t, Partition: tp.p})
			consumeN(t, cl, 1, 5*time.Second)
		}
	}
	// produce sends one request, so that one fetch response has every
	// partition, and waits for the client to buffer that response.
	produce := func(tps ...tp) {
		t.Helper()
		req := kmsg.NewProduceRequest()
		req.Acks = -1
		req.TimeoutMillis = 5000
		for _, tp := range tps {
			rt := kmsg.NewProduceRequestTopic()
			rt.Topic, rt.TopicID = tp.t, c.TopicInfo(tp.t).TopicID
			rp := kmsg.NewProduceRequestTopicPartition()
			rp.Partition = tp.p
			rp.Records = rawBatch(0, -1, -1, -1, kvRecord())
			rt.Partitions = append(rt.Partitions, rp)
			req.Topics = append(req.Topics, rt)
		}
		resp, err := req.RequestWith(ctx, producer)
		if err != nil {
			t.Fatal(err)
		}
		for _, rt := range resp.Topics {
			for _, rp := range rt.Partitions {
				if err := kerr.ErrorForCode(rp.ErrorCode); err != nil {
					t.Fatalf("produce to %s/%d: %v", rt.Topic, rp.Partition, err)
				}
			}
		}
		waitFor(t, 5*time.Second, "the client did not buffer the produced records", func() bool {
			return cl.BufferedFetchRecords() >= int64(len(tps))
		})
	}

	toEnd(tp{"a", 0}, tp{"b", 0}, tp{"a", 1})
	produce(tp{"a", 0}, tp{"a", 1})
	var entries int
	for _, f := range cl.PollFetches(ctx) {
		entries += len(f.Topics)
	}
	if entries != 1 {
		t.Errorf("a fetch of a/0 and a/1 has %d topic entries, want 1", entries)
	}

	// The fetch above moved a/0 and a/1 to the end: b/0, a/0, a/1.
	toEnd(tp{"b", 0}, tp{"a", 1})
	produce(tp{"a", 0}, tp{"a", 1}, tp{"b", 0})

	// With "a" paused, the poll strips a/0 and takes b/0's record,
	// leaving a/1's entry buffered.
	cl.PauseFetchTopics("a")
	if fs := cl.PollRecords(ctx, 1); fs.NumRecords() != 1 || fs.Records()[0].Topic != "b" {
		t.Fatalf("first poll got %v, want one record from b", fs.Records())
	}
	cl.ResumeFetchTopics("a")
	if fs := cl.PollRecords(ctx, 10); fs.NumRecords() != 1 || fs.Records()[0].Partition != 1 {
		t.Errorf("second poll got %v, want one record from a/1", fs.Records())
	}
}

// Ensure a JoinGroup answered REBALANCE_IN_PROGRESS (Kafka converting the
// group to a consumer group) rejoins without losing partitions.
func TestClassicJoinRebalanceInProgressRejoins(t *testing.T) {
	t.Parallel()
	const topic, group = "join-rip", "join-rip-g"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))

	assigned := make(chan struct{}, 1)
	var lost atomic.Int32
	cl := newPlainClient(t, c,
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.OnPartitionsAssigned(func(context.Context, *kgo.Client, map[string][]int32) {
			select {
			case assigned <- struct{}{}:
			default:
			}
		}),
		kgo.OnPartitionsLost(func(context.Context, *kgo.Client, map[string][]int32) { lost.Add(1) }),
	)
	waitCh(t, assigned, "the member never joined")

	// The first join after ForceRebalance is answered REBALANCE_IN_PROGRESS,
	// and the second is the rejoin.
	rejoined := make(chan struct{})
	var joins int
	c.ControlKey(int16(kmsg.JoinGroup), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		joins++
		if joins == 2 {
			close(rejoined)
			return nil, nil, false
		}
		c.KeepControl()
		resp := kreq.ResponseKind().(*kmsg.JoinGroupResponse)
		resp.ErrorCode = kerr.RebalanceInProgress.Code
		return resp, nil, true
	})
	cl.ForceRebalance()
	waitCh(t, rejoined, "the member never rejoined")
	if n := lost.Load(); n != 0 {
		t.Errorf("OnPartitionsLost ran %d time(s), want 0", n)
	}
}

// A by-time lookup finds nothing on an empty partition. If a matching
// record then arrives before the end lookup, falling back to that end
// skips the record and the first fetch returns only the later one.
func TestIssue1679(t *testing.T) {
	t.Parallel()
	const topic = "start-by-time"
	start := time.Now().UnixMilli()
	for _, test := range []struct {
		name       string
		offset     kgo.Offset
		older      bool
		wantOffset int64
		wantValue  string
	}{
		{"AfterMilli", kgo.NewOffset().AfterMilli(start), false, 0, "during"},
		{"LookbackOffset", kgo.LookbackOffset(time.Minute), false, 0, "during"},
		{"no match", kgo.NewOffset().AfterMilli(start), true, 1, "after"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
			prod := newPlainClient(t, c)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			produce := func(value string) {
				r := &kgo.Record{Topic: topic, Timestamp: time.Now(), Value: []byte(value)}
				if err := prod.ProduceSync(ctx, r).FirstErr(); err != nil {
					t.Errorf("producing %q: %v", value, err)
				}
			}
			if test.older {
				produceSync(t, prod, &kgo.Record{Topic: topic, Timestamp: time.UnixMilli(start - 1), Value: []byte("old")})
			} else {
				// Ignore the lookback's max timestamp probe. Count the
				// remaining requests so the append lands between the two
				// lookups whichever order the client issues them in.
				var lists int
				c.ControlKey(int16(kmsg.ListOffsets), func(req kmsg.Request) (kmsg.Response, error, bool) {
					if req.(*kmsg.ListOffsetsRequest).Topics[0].Partitions[0].Timestamp == -3 {
						return nil, nil, false
					}
					lists++
					if lists == 2 {
						c.SleepControl(func() { produce("during") })
					}
					return nil, nil, false
				})
			}
			// The first fetch means the client has chosen its offset.
			c.ControlKey(int16(kmsg.Fetch), func(kmsg.Request) (kmsg.Response, error, bool) {
				c.DropControl()
				c.SleepControl(func() { produce("after") })
				return nil, nil, false
			})
			cl := newPlainClient(t, c,
				kgo.ConsumeTopics(topic),
				kgo.ConsumeStartOffset(test.offset),
				kgo.FetchMaxWait(250*time.Millisecond),
			)
			r := consumeN(t, cl, 1, 2*time.Second)[0]
			if r.Offset != test.wantOffset || string(r.Value) != test.wantValue {
				t.Fatalf("first record at offset %d = %q, want offset %d = %q", r.Offset, r.Value, test.wantOffset, test.wantValue)
			}
		})
	}
}

func TestIssue1679MixedOffsets(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const topic = "mixed-offsets"
		var stack VirtualNetwork
		c := newCluster(t, NumBrokers(1), ListenFn(stack.Listen), SeedTopics(2, topic))
		prod := newPlainClient(t, c, kgo.Dialer(stack.DialContext), kgo.RecordPartitioner(kgo.ManualPartitioner()))
		start := time.Now()
		produceSync(t, prod,
			&kgo.Record{Topic: topic, Partition: 0, Timestamp: start.Add(-time.Second)},
			&kgo.Record{Topic: topic, Partition: 0, Timestamp: start},
			&kgo.Record{Topic: topic, Partition: 1},
			&kgo.Record{Topic: topic, Partition: 1},
			&kgo.Record{Topic: topic, Partition: 1},
		)

		// With metadata already loaded, At(2) sets the cursor directly.
		// Miss both partitions on the first metadata request so both
		// offsets are listed together when the client retries.
		c.Fault(Fault{Keys: []kmsg.Key{kmsg.Metadata}, Topic: topic, Err: kerr.LeaderNotAvailable})
		var mixed atomic.Bool
		c.ControlKey(int16(kmsg.ListOffsets), func(req kmsg.Request) (kmsg.Response, error, bool) {
			if len(req.(*kmsg.ListOffsetsRequest).Topics[0].Partitions) == 2 {
				mixed.Store(true)
			}
			return nil, nil, false
		})
		cl := newPlainClient(t, c, kgo.Dialer(stack.DialContext),
			kgo.MetadataMinAge(10*time.Millisecond),
			kgo.FetchMaxWait(250*time.Millisecond),
			kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: {
				0: kgo.NewOffset().AfterMilli(start.UnixMilli()),
				1: kgo.NewOffset().At(2),
			}}),
		)
		got := consumeN(t, cl, 2, 3*time.Second)
		if !mixed.Load() {
			t.Fatal("expected both partitions in the same ListOffsets request")
		}
		want := map[int32]int64{0: 1, 1: 2}
		for _, r := range got {
			if offset, ok := want[r.Partition]; !ok || r.Offset != offset {
				t.Fatalf("unexpected partition %d offset %d, remaining offsets %v", r.Partition, r.Offset, want)
			}
			delete(want, r.Partition)
		}
	})
}

// A record produced with an already canceled context is failed rather than
// buffered, even while an earlier batch for its partition is in flight.
func TestIssue1632(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(1), SeedTopics(1, "foo"))
	// The hook replaces Context, as kotel does.
	cl := newPlainClient(t, c, kgo.DefaultProduceTopic("foo"), kgo.ProducerLinger(0),
		kgo.WithHooks(onBuffered(func(r *kgo.Record) { r.Context = context.WithValue(r.Context, issue1632Key{}, true) })))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	canceled, cancelNow := context.WithCancel(ctx)
	cancelNow()

	// We send a second batch behind an unanswered one only after the
	// partition's first success.
	produceSync(t, cl, kgo.StringRecord("warm"))

	inflight, release := make(chan struct{}), make(chan struct{})
	c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		c.DropControl()
		close(inflight)
		c.SleepControl(func() { <-release })
		return nil, nil, false
	})

	cl.Produce(ctx, kgo.StringRecord("first"), nil)
	select {
	case <-inflight:
	case <-ctx.Done():
		t.Fatal("the first record did not reach the broker")
	}

	var canceledErr error
	canceledRec := kgo.StringRecord("canceled")
	cl.Produce(canceled, canceledRec, func(_ *kgo.Record, err error) { canceledErr = err })
	if n := cl.BufferedProduceRecords(); n != 1 {
		t.Errorf("%d records are buffered after the canceled Produce, want only the first", n)
	}
	live := kgo.StringRecord("live")
	cl.Produce(ctx, live, nil)

	close(release)
	if err := cl.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(canceledErr, context.Canceled) {
		t.Errorf("canceled record: got err %v, want %v", canceledErr, context.Canceled)
	}
	if live.Offset != 2 {
		t.Errorf("live record: got offset %d, want 2", live.Offset)
	}

	// Producing the record again with a live context must not fail with the
	// canceled context's error.
	produceSync(t, cl, canceledRec)
}

type issue1632Key struct{}

type onBuffered func(*kgo.Record)

func (fn onBuffered) OnProduceRecordBuffered(r *kgo.Record) { fn(r) }

// RecordDeliveryTimeout counts from when a record is buffered, not from the
// record's Timestamp, which the caller can set to any time. A record that waits
// longer than the timeout fails.
func TestRecordDeliveryTimeoutFromBuffering(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var stack VirtualNetwork
		c := newCluster(t, NumBrokers(1), Ports(19633), ListenFn(stack.Listen), SeedTopics(1, "foo"))
		cl := newPlainClient(t, c,
			kgo.Dialer(stack.DialContext),
			kgo.DefaultProduceTopic("foo"),
			kgo.RecordDeliveryTimeout(time.Second),
			kgo.MetadataMinAge(10*time.Millisecond),
			kgo.RetryBackoffFn(func(int) time.Duration { return 10 * time.Millisecond }),
		)

		old := kgo.StringRecord("old")
		old.Timestamp = time.Now().Add(-time.Hour)
		produceSync(t, cl, old)

		c.Fault(Fault{Keys: []kmsg.Key{kmsg.Produce}, Err: kerr.NotLeaderForPartition, Count: -1})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := cl.ProduceSync(ctx, kgo.StringRecord("waits")).FirstErr(); !errors.Is(err, kgo.ErrRecordTimeout) {
			t.Errorf("record that waits: got err %v, want %v", err, kgo.ErrRecordTimeout)
		}
	})
}

// With ManualFlushing, records are sent only while a Flush is running. In both
// cases, a drain loop is still running when Flush returns. In "flush context
// ends", the loop waits for the response to "a". In "flush finishes", the
// request for "a" times out, aborting finishes every record, and the loop
// waits for a backoff to end.
//
// The first Flush starts before the topic loads. Both "a" records wait for the
// load, and must be sent in one request.
func TestIssue1676(t *testing.T) {
	for _, test := range []struct {
		name     string
		cancel   bool // end the Flush early, rather than aborting what it waits for
		buffered int  // records buffered before the last Flush
	}{
		{name: "flush finishes", buffered: 1},
		{name: "flush context ends", cancel: true, buffered: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var stack VirtualNetwork
				c := newCluster(t, NumBrokers(1), Ports(19676), ListenFn(stack.Listen), SeedTopics(1, "foo"))
				c.ControlKey(int16(kmsg.Metadata), func(kmsg.Request) (kmsg.Response, error, bool) {
					c.SleepControl(func() { time.Sleep(time.Second) }) // fake time: Flush is waiting once this returns
					return nil, nil, false
				})
				respond := make(chan struct{})
				c.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
					c.SleepControl(func() { <-respond })
					return nil, nil, false
				})
				produces := c.Fault(Fault{Keys: []kmsg.Key{kmsg.Produce}, Observe: true, Count: -1})
				cl := newPlainClient(t, c,
					kgo.Dialer(stack.DialContext),
					kgo.DefaultProduceTopic("foo"),
					kgo.ManualFlushing(),
					kgo.DisableIdempotentWrite(),
					kgo.MaxProduceRequestsInflightPerBroker(1),
					kgo.RetryBackoffFn(func(int) time.Duration { return 5 * time.Second }), // "c" is buffered before a backoff ends
					kgo.RecordPartitioner(kgo.BasicConsistentPartitioner(func(string) func(*kgo.Record, int) int {
						return func(*kgo.Record, int) int {
							time.Sleep(time.Second) // let a drain loop run between two records
							return 0
						}
					})),
				)

				// We produce "b" while a drain loop waits for the request
				// for "a" to end. The loop looks for more records to send
				// after that.
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				flushed := make(chan error, 1)
				cl.Produce(context.Background(), kgo.StringRecord("a"), nil)
				cl.Produce(context.Background(), kgo.StringRecord("a"), nil)
				go func() { flushed <- cl.Flush(ctx) }()
				time.Sleep(5 * time.Second) // the topic loads, and "a" is sent
				cl.Produce(context.Background(), kgo.StringRecord("b"), nil)
				var want error
				if test.cancel {
					cancel()
					want = context.Canceled
				} else if err := cl.AbortBufferedRecords(context.Background()); err != nil {
					t.Fatal(err)
				}
				if err := <-flushed; !errors.Is(err, want) {
					t.Fatalf("first Flush: got err %v, want %v", err, want)
				}
				cl.Produce(context.Background(), kgo.StringRecord("c"), nil)
				close(respond)
				time.Sleep(time.Minute) // fake time
				if n := cl.BufferedProduceRecords(); n != int64(test.buffered) {
					t.Errorf("%d records are buffered before the last Flush, want %d", n, test.buffered)
				}
				if n := produces.Hits(); n != 1 {
					t.Errorf("got %d produce requests before the last Flush, want 1", n)
				}
				if err := cl.Flush(context.Background()); err != nil {
					t.Fatal(err)
				}
				if n := produces.Hits(); n != 2 {
					t.Errorf("got %d produce requests, want 2", n)
				}
			})
		})
	}
}

// pollDelay delays a poll that took records from the buffer, before the poll
// returns: unbuffered hooks run there.
type pollDelay struct{}

func (pollDelay) OnFetchRecordUnbuffered(_ *kgo.Record, polled bool) {
	if polled {
		time.Sleep(time.Second)
	}
}

// With strict pull (MaxConcurrentFetches(0), or ShareMaxRecordsStrict for a
// share group), nothing is fetched once a poll has records to return, and two
// concurrent polls both get records. Each fetch returns one record. In a share
// group, the next poll accepts the records of both polls.
func TestStrictPullFetchesOnlyWhilePolling(t *testing.T) {
	for _, test := range []struct {
		name       string
		share      bool
		concurrent bool
	}{
		{name: "classic"},
		{name: "classic concurrent polls", concurrent: true},
		{name: "share", share: true},
		{name: "share concurrent polls", share: true, concurrent: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var stack VirtualNetwork
				c := newCluster(t, NumBrokers(1), Ports(19676), ListenFn(stack.Listen), SeedTopics(1, "foo"))
				c.SetGroupConfigs("g", map[string]string{"share.auto.offset.reset": "earliest"})
				opts := []kgo.Opt{kgo.Dialer(stack.DialContext), kgo.DefaultProduceTopic("foo"), kgo.ConsumeTopics("foo")}
				if test.share {
					opts = append(opts, kgo.ShareGroup("g"), kgo.ShareMaxRecords(1), kgo.ShareMaxRecordsStrict())
				} else {
					opts = append(opts, kgo.MaxConcurrentFetches(0), kgo.FetchMaxPartitionBytes(1))
				}
				if !test.concurrent { // a delay would hide a stall of the other poll
					opts = append(opts, kgo.WithHooks(pollDelay{}))
				}
				cl := newPlainClient(t, c, opts...)
				for range 5 {
					produceSync(t, cl, kgo.StringRecord("v"))
				}

				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				got := make(chan int, 2)
				poll := func() { got <- cl.PollFetches(ctx).NumRecords() }
				if test.concurrent {
					go poll()
					go poll()
				} else {
					poll()
					if n := cl.BufferedFetchRecords(); n != 0 {
						t.Errorf("%d records are buffered after the poll returned, want 0", n)
					}
					poll()
				}
				if a, b := <-got, <-got; a != 1 || b != 1 {
					t.Errorf("two polls got %d and %d records, want 1 in each", a, b)
				}
				if test.share {
					cl.PollFetches(ctx) // accepts the two, and returns a third
					if err := cl.FlushAcks(ctx); err != nil {
						t.Fatal(err)
					}
					cl.Close() // releases the third
					var next []int64
					for _, r := range newPlainClient(t, c, opts...).PollFetches(ctx).Records() {
						next = append(next, r.Offset)
					}
					if !slices.Equal(next, []int64{2}) {
						t.Errorf("the next member got offsets %d, want only 2", next)
					}
				}
			})
		})
	}
}
