package kfake

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Regression tests for consumer.go + consumer_direct.go. Each TestAudit*
// below fails before its corresponding kgo fix.

// fenceNextFetch fails exactly one fetch of partition 0 of the topic with
// FENCED_LEADER_EPOCH. The client marks the cursor unusable and queues an
// OffsetForLeaderEpoch validation. Only that validation re-enables the
// cursor.
func fenceNextFetch(c *Cluster, topic string) {
	c.Fault(Fault{
		Keys:       []kmsg.Key{kmsg.Fetch},
		Topic:      topic,
		Partitions: []int32{0},
		Err:        kerr.FencedLeaderEpoch,
		Count:      1,
	})
}

// failNextOFLE fails exactly one OffsetForLeaderEpoch request with a
// retryable NOT_LEADER_FOR_PARTITION. The client schedules a reload and
// keeps the validation load pending, so the load exists but has not
// completed.
func failNextOFLE(c *Cluster) *FaultHandle {
	return c.Fault(Fault{
		Keys: []kmsg.Key{kmsg.OffsetForLeaderEpoch},
		Err:  kerr.NotLeaderForPartition,
	})
}

// TestAuditSetOffsetsNotClobberedByPendingLoad verifies that SetOffsets wins
// over an offset load pending for the partition, with and without a cursor
// in use. Pre-fix, assignSetMatching kept the load and set nothing when the
// partition had no cursor in use yet; the load completed in the new session
// and the consumer silently started at the load's offset.
// The test also verifies that UncommittedOffsets reports the set offset, so
// the next commit commits the seek, and that a negative offset is skipped.
func TestAuditSetOffsetsNotClobberedByPendingLoad(t *testing.T) {
	t.Parallel()

	const (
		topic = "setoffsets-clobber"
		group = "setoffsets-clobber-g"
		msgs  = 10
		seek  = int64(1)
	)

	newConsumer := func(t *testing.T, c *Cluster) *kgo.Client {
		return newPlainClient(t, c,
			kgo.ConsumeTopics(topic),
			kgo.ConsumerGroup(group),
			kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
			kgo.DisableAutoCommit(),
			kgo.DisableFetchSessions(),
			kgo.FetchMaxWait(100*time.Millisecond),
		)
	}

	for _, tt := range []struct {
		name   string
		direct bool // no group: UncommittedOffsets has nothing to report
		// load is the request key of partition 0's pending offset load,
		// or OffsetFetch for the group's own offset fetch, which the test
		// holds at the broker rather than failing.
		load kmsg.Key
		// pend returns a consumer with partition 0's offset load pending.
		pend func(*testing.T, *Cluster) *kgo.Client
	}{
		{"direct, first load", true, kmsg.ListOffsets, func(t *testing.T, c *Cluster) *kgo.Client {
			// A direct consumer's first load lists the start offset.
			return newPlainClient(t, c,
				kgo.ConsumeTopics(topic),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
				kgo.DisableFetchSessions(),
				kgo.FetchMaxWait(100*time.Millisecond),
			)
		}},

		{"reload after consuming", false, kmsg.OffsetForLeaderEpoch, func(t *testing.T, c *Cluster) *kgo.Client {
			// Consume everything so the cursor sits at the log end with
			// a non-negative last consumed epoch, then fence the next
			// fetch so the client validates offset 10.
			cl := newConsumer(t, c)
			consumeN(t, cl, msgs, 8*time.Second)
			fenceNextFetch(c, topic)
			return cl
		}},

		{"first load", false, kmsg.OffsetForLeaderEpoch, func(t *testing.T, c *Cluster) *kgo.Client {
			// Commit offset 3 at epoch 0 so that the consumer's first
			// load validates it. The partition has no cursor in use
			// until that load finishes.
			commitOffset(t, c, group, topic, 3)
			return newConsumer(t, c)
		}},

		{"no commit", false, kmsg.ListOffsets, func(t *testing.T, c *Cluster) *kgo.Client {
			// No commit and a non-absolute reset: the first load lists
			// the start offset, and the group tracks nothing for the
			// partition until the seek.
			return newConsumer(t, c)
		}},

		{"during the offset fetch", false, kmsg.OffsetFetch, func(t *testing.T, c *Cluster) *kgo.Client {
			// The group's offset fetch is pending: the partition has
			// no cursor and no load, and the seek is kept for the
			// fetch to start the partition at.
			return newConsumer(t, c)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
			produceN(t, c, topic, msgs)

			// Fail every load retryably until the seek is in, so the
			// load is still pending when SetOffsets runs. The group's
			// offset fetch is held at the broker instead.
			var (
				cl      *kgo.Client
				release func()
			)
			if tt.load == kmsg.OffsetFetch {
				var held <-chan struct{}
				held, release = hold(c, kmsg.OffsetFetch, 0)
				cl = tt.pend(t, c)
				select {
				case <-held:
				case <-time.After(15 * time.Second):
					t.Fatal("the offset fetch was never issued")
				}
			} else {
				load := c.Fault(Fault{
					Keys:  []kmsg.Key{tt.load},
					Err:   kerr.NotLeaderForPartition,
					Count: -1,
				})
				cl = tt.pend(t, c)
				waitHits(t, load, 1, "the offset load was never issued")
				release = load.Remove
			}

			cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{
				topic: {0: {Epoch: -1, Offset: seek}},
			})
			release()
			// A negative offset is not an offset: skipped.
			cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{
				topic: {0: {Epoch: -1, Offset: -1}},
			})
			if got := cl.UncommittedOffsets()[topic][0].Offset; !tt.direct && got != seek {
				t.Fatalf("BUG REPRODUCED: uncommitted offset after SetOffsets(%d) is %d; the next commit would not commit the seek", seek, got)
			}

			got := consumeN(t, cl, 1, 8*time.Second)
			if got[0].Offset != seek {
				t.Fatalf("BUG REPRODUCED: first record after SetOffsets(%d) has offset %d; the pending epoch validation overwrote the seek", seek, got[0].Offset)
			}
		})
	}
}

// TestAuditStopSessionPromptWhilePendingReload verifies that stopping a
// consumer session (here via SetOffsets; equally any revoke, leave, or
// close) returns promptly while an offset load is in a retriable-error
// reload cycle. Pre-fix, the dying session busy-looped: with metadata
// fresher than MetadataMinAge there is no metadata wait, so the reload was
// re-issued on the dead context, failed instantly, and re-entered itself -
// burning CPU and holding the session stop (and the consumer lock) for the
// full MetadataMinAge.
func TestAuditStopSessionPromptWhilePendingReload(t *testing.T) {
	t.Parallel()

	const (
		topic = "stopsession-spin"
		msgs  = 5
	)

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	produceN(t, c, topic, msgs)

	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableFetchSessions(),
		kgo.FetchMaxWait(100*time.Millisecond),
		kgo.MetadataMinAge(10*time.Second), // widen the pre-fix spin so the assert is unambiguous
	)
	consumeN(t, cl, msgs, 8*time.Second)

	ofle := failNextOFLE(c)
	fenceNextFetch(c, topic)
	waitHits(t, ofle, 1, "the epoch validation load was never issued")

	// The epoch validation is now reload-looping. Stopping the session
	// must park the pending load, not spin until MetadataMinAge.
	start := time.Now()
	cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{
		topic: {0: {Epoch: -1, Offset: 0}},
	})
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("BUG REPRODUCED: SetOffsets (a session stop) took %v; the dying session busy-looped its pending reload until MetadataMinAge", took)
	}
}

// TestAuditPendingReloadSurvivesPartitionRevoke verifies that an offset load
// caught mid-reload is carried into the next session when the session is stopped
// by a revoke that RETAINS the loading partition - the cooperative-rebalance
// shape (assignInvalidateMatching), driven deterministically here via
// RemoveConsumePartitions on a direct consumer with explicit partitions.
//
// The dying-session guard in listOrEpoch returns early once the session context
// is dead, but only AFTER the loads were parked in the session's waiting set;
// the reload goroutine still re-parks its loads on cancellation too. stopSession
// returns that waiting set to the next session, which re-issues the load. Were
// the guard instead to DROP the reload (return without re-parking it, as a more
// targeted "do not requeue on a dead session" fix would), the retained
// partition would have no cursor and no pending load in the new session - and
// because these are explicit ConsumePartitions, nothing re-lists it, so it would
// never consume again. The kept topic's records arriving proves the reload
// survived the revoke; if it were dropped, this test hangs to its deadline.
func TestAuditPendingReloadSurvivesPartitionRevoke(t *testing.T) {
	t.Parallel()

	const (
		kept    = "reload-survive-kept"
		dropped = "reload-survive-dropped"
		msgs    = 5
	)

	c := newCluster(t, NumBrokers(1), SeedTopics(1, kept, dropped))
	produceN(t, c, kept, msgs)
	produceN(t, c, dropped, msgs)

	// Fail offset listing with a retryable error. Both topics stay in a
	// reload loop until we remove the fault.
	failLoads := c.Fault(Fault{
		Keys:  []kmsg.Key{kmsg.ListOffsets},
		Err:   kerr.NotLeaderForPartition,
		Count: -1,
	})

	cl := newPlainClient(t, c,
		kgo.FetchMaxWait(100*time.Millisecond),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			kept:    {0: kgo.NewOffset().AtStart()},
			dropped: {0: kgo.NewOffset().AtStart()},
		}),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	recs := make(chan *kgo.Record, msgs)
	go func() {
		for ctx.Err() == nil {
			fs := cl.PollFetches(ctx)
			fs.EachRecord(func(r *kgo.Record) {
				select {
				case recs <- r:
				case <-ctx.Done():
				}
			})
		}
	}()

	// Wait for the kept partition to enter its retryable reload loop. Firing
	// the revoke now lands while the reload is in flight or in its backoff.
	waitHits(t, failLoads, 1, "kept partition never entered the offset reload loop")

	// Stop the session by revoking the OTHER partition. kept is retained, so
	// its in-flight reload must be carried into the new session.
	cl.RemoveConsumePartitions(map[string][]int32{dropped: {0}})

	// We gave dropped up before it had an offset. It is not being consumed,
	// so SetOffsets must skip it.
	cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{dropped: {0: {Epoch: -1, Offset: 0}}})

	// Let kept's listing succeed. It only resumes if the reload survived the
	// stop; if it was dropped, kept has no cursor and never lists again.
	failLoads.Remove()

	got := 0
	deadline := time.After(15 * time.Second)
	for got < msgs {
		select {
		case r := <-recs:
			if r.Topic == dropped {
				t.Fatal("BUG REPRODUCED: SetOffsets started a partition that was removed")
			}
			got++
		case <-deadline:
			t.Fatalf("BUG: kept consumed %d/%d records after another partition was revoked; its pending offset load was dropped by the session stop", got, msgs)
		}
	}
}

// TestAuditSetOffsetsWhileCommitInFlight verifies that a SetOffsets below a
// commit that is in flight, or below a commit that has read its offsets and
// not yet built its request, is committed by the next commit. The commit
// response moves head forward to the committed offset; pre-fix, the
// response also moved the seek's head forward, and the next commit saw
// nothing to commit. AutoCommitMarks keeps head where the response left
// head (default autocommit moves head to dirty on the next poll), so the
// test uses AutoCommitMarks. The test holds a commit at the broker; the
// SetOffsets table test above is about pending offset loads and did not fit.
func TestAuditSetOffsetsWhileCommitInFlight(t *testing.T) {
	t.Parallel()

	const (
		topic = "setoffsets-inflight"
		group = "setoffsets-inflight-g"
		msgs  = 10
		seek  = int64(5)
	)

	for _, tt := range []struct {
		name string
		// commit starts the commits the seek must survive and returns a
		// wait for them, once the first commit is held at the broker.
		// seen receives once per commit that has read its offsets and
		// entered CommitOffsetsSync.
		commit func(t *testing.T, cl *kgo.Client, ctx context.Context, held, seen <-chan struct{}) func() error
	}{
		{"in flight", func(t *testing.T, cl *kgo.Client, ctx context.Context, held, _ <-chan struct{}) func() error {
			// The commit of msgs is at the broker when the seek runs.
			wait := commitAsync(ctx, t, cl, map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: msgs}}})
			waitCh(t, held, "the commit never reached the broker")
			return wait
		}},

		{"read, not yet built", func(t *testing.T, cl *kgo.Client, ctx context.Context, held, seen <-chan struct{}) func() error {
			// A sync commit of 3 is at the broker. CommitMarkedOffsets
			// then reads head, msgs, and waits behind the sync commit
			// to build its request: the seek runs between its read
			// and its build.
			cl.MarkCommitOffsets(map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: msgs}}})
			syncDone := make(chan struct{})
			go func() {
				defer close(syncDone)
				cl.CommitOffsetsSync(ctx, map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: 3}}}, nil)
			}()
			waitCh(t, held, "the sync commit never reached the broker")
			waitCh(t, seen, "the sync commit never read its offsets")
			errs := make(chan error, 1)
			go func() { errs <- cl.CommitMarkedOffsets(ctx) }()
			waitCh(t, seen, "CommitMarkedOffsets never read its offsets")
			return func() error { <-syncDone; return <-errs }
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
			produceN(t, c, topic, msgs)
			held, release := hold(c, kmsg.OffsetCommit, 0) // the first commit, until the seek is in
			defer release()

			logger := &msgLogger{msg: "in CommitOffsetsSync", seen: make(chan struct{}, 8)}
			cl := newPlainClient(t, c,
				kgo.ConsumeTopics(topic),
				kgo.ConsumerGroup(group),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
				kgo.AutoCommitMarks(),
				kgo.AutoCommitInterval(time.Hour), // only the manual commits below
				kgo.FetchMaxWait(100*time.Millisecond),
				kgo.WithLogger(logger),
			)
			consumeN(t, cl, msgs, 8*time.Second)

			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			wait := tt.commit(t, cl, ctx, held, logger.seen)

			cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: seek}}})
			release()
			if err := wait(); err != nil {
				t.Fatalf("commit failed: %v", err)
			}

			if got := cl.MarkedOffsets()[topic][0].Offset; got != seek {
				t.Fatalf("BUG REPRODUCED: marked offset after the commit response is %d, want the seek %d", got, seek)
			}
			if err := cl.CommitMarkedOffsets(ctx); err != nil {
				t.Fatal(err)
			}
			if got := groupCommits(c, group)[topic][0].Offset; got != seek {
				t.Fatalf("BUG REPRODUCED: the group's offset after the next commit is %d; the seek to %d was not committed", got, seek)
			}
		})
	}
}

// msgLogger sends on seen each time kgo logs msg.
type msgLogger struct {
	msg  string
	seen chan struct{}
}

func (*msgLogger) Level() kgo.LogLevel { return kgo.LogLevelDebug }

func (l *msgLogger) Log(_ kgo.LogLevel, msg string, _ ...any) {
	if msg == l.msg {
		select {
		case l.seen <- struct{}{}:
		default:
		}
	}
}

// TestAuditSetOffsetsReenablesFatalCursorWithPendingLoad verifies that
// SetOffsets re-enables a cursor stopped by a batch over
// MaxDecompressBatchBytes when the cursor also has a pending offset load,
// here an epoch validation from a leader move. Pre-fix, assignPartitions
// dropped the load and skipped clearing the fatal flag, so allowUsable did
// nothing and the partition was never fetched again. The pending-load table
// test above has no stopped cursor, and a stopped cursor fetches nothing, so
// a fence cannot queue its load; neither fit.
func TestAuditSetOffsetsReenablesFatalCursorWithPendingLoad(t *testing.T) {
	t.Parallel()

	const (
		topic = "setoffsets-fatal-load"
		small = 3 // records before the batch over the limit
	)

	c := newCluster(t, NumBrokers(2), SeedTopics(1, topic))
	producer := newPlainClient(t, c,
		kgo.DefaultProduceTopic(topic),
		kgo.ProducerBatchCompression(kgo.GzipCompression()),
	)
	for range small {
		produceSync(t, producer, kgo.StringRecord("v"))
	}

	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.MaxDecompressBatchBytes(1<<10),
		kgo.MetadataMinAge(50*time.Millisecond), // the leader move below is seen by a refresh
		kgo.MetadataMaxAge(100*time.Millisecond),
		kgo.DisableFetchSessions(),
		kgo.FetchMaxWait(100*time.Millisecond),
	)
	consumeN(t, cl, small, 8*time.Second) // the cursor now has an epoch to validate

	// A record over the limit stops the cursor; a poll returns the error.
	produceSync(t, producer, &kgo.Record{Value: make([]byte, 4<<10)})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var tooLarge *kgo.ErrDecompressTooLarge
	for ctx.Err() == nil && tooLarge == nil {
		for _, e := range cl.PollFetches(ctx).Errors() {
			var ok bool
			if tooLarge, ok = errors.AsType[*kgo.ErrDecompressTooLarge](e.Err); !ok {
				t.Fatalf("poll error: %v", e.Err)
			}
		}
	}
	if tooLarge == nil {
		t.Fatal("the batch over MaxDecompressBatchBytes never surfaced")
	}
	produceSync(t, producer, kgo.StringRecord("after"))

	// Move the leader: the metadata refresh queues an epoch validation
	// for the stopped cursor, and the fault keeps the validation pending.
	ofle := c.Fault(Fault{
		Keys:  []kmsg.Key{kmsg.OffsetForLeaderEpoch},
		Err:   kerr.NotLeaderForPartition,
		Count: -1,
	})
	if err := c.MoveTopicPartition(topic, 0, 1-c.LeaderFor(topic, 0)); err != nil {
		t.Fatal(err)
	}
	waitHits(t, ofle, 1, "the epoch validation was never issued")

	cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: tooLarge.NextOffset}}})
	ofle.Remove()
	got := consumeN(t, cl, 1, 8*time.Second)
	if got[0].Offset != tooLarge.NextOffset {
		t.Fatalf("BUG REPRODUCED: first record after SetOffsets(%d) has offset %d", tooLarge.NextOffset, got[0].Offset)
	}
}

// Polls must return the error for a batch over MaxDecompressBatchBytes exactly
// once, even if the client first drops the fetch that has the error.
func TestDecompressTooLargeAfterDroppedFetch(t *testing.T) {
	const topic = "too-large-dropped"
	for _, tc := range []struct {
		name string
		drop func(*Cluster, *kgo.Client)
		want []string
	}{
		{"pause", func(_ *Cluster, cl *kgo.Client) {
			cl.PauseFetchTopics(topic)
			cl.PollFetches(nil) // drops what is buffered
			cl.ResumeFetchTopics(topic)
		}, []string{"too large"}},
		{"leader move", func(c *Cluster, _ *kgo.Client) {
			if err := c.MoveTopicPartition(topic, 0, 1-c.LeaderFor(topic, 0)); err != nil {
				t.Error(err)
			}
		}, []string{"too large"}},
		{"SetOffsets of another partition", func(_ *Cluster, cl *kgo.Client) {
			cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{topic: {1: {Epoch: -1}}})
		}, []string{"too large"}},
		// An error that did not wait for a poll to take the fetch would be
		// returned twice here.
		{"SetOffsets before the batch", func(_ *Cluster, cl *kgo.Client) {
			cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1}}})
		}, []string{"0", "too large"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var stack VirtualNetwork
				dial := kgo.Dialer(stack.DialContext)
				c := newCluster(t, NumBrokers(2), Ports(19635, 19636), ListenFn(stack.Listen), SeedTopics(2, topic))
				producer := newPlainClient(t, c, dial, kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.ProducerBatchCompression(kgo.GzipCompression()))
				for _, n := range []int{1, 100 << 10, 1} {
					produceSync(t, producer, &kgo.Record{Topic: topic, Value: make([]byte, n)})
				}
				cl := newPlainClient(t, c, dial,
					kgo.ConsumeTopics(topic),
					kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
					kgo.MaxDecompressBatchBytes(10<<10),
					kgo.MetadataMinAge(50*time.Millisecond),
					kgo.MetadataMaxAge(100*time.Millisecond),
				)
				consumeN(t, cl, 1, 10*time.Second)
				time.Sleep(10 * time.Second) // the next fetch buffers the error
				tc.drop(c, cl)
				time.Sleep(10 * time.Second)

				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				var got []string
				for ctx.Err() == nil {
					fs := cl.PollFetches(ctx)
					fs.EachRecord(func(r *kgo.Record) { got = append(got, strconv.FormatInt(r.Offset, 10)) })
					for _, e := range fs.Errors() {
						if _, ok := errors.AsType[*kgo.ErrDecompressTooLarge](e.Err); ok {
							got = append(got, "too large")
						} else if !errors.Is(e.Err, context.DeadlineExceeded) {
							got = append(got, e.Err.Error())
						}
					}
				}
				if !slices.Equal(got, tc.want) {
					t.Errorf("got %q, want %q", got, tc.want)
				}
			})
		})
	}
}

// commitOffset commits offset at leader epoch 0 for partition 0 of topic in
// the group through kadm, as a prior member would have.
func commitOffset(t *testing.T, c *Cluster, group, topic string, offset int64) {
	t.Helper()
	var os kadm.Offsets
	os.AddOffset(topic, 0, offset, 0)
	if err := kadm.NewClient(newPlainClient(t, c)).CommitAllOffsets(context.Background(), group, os); err != nil {
		t.Fatal(err)
	}
}

// TestAuditUncommitOrigins checks every way the group starts tracking a
// partition's offsets against every reader of those offsets. The origins:
// nothing tracked, a fetched commit, a fetched commit AdjustFetchOffsetsFn
// adjusted, the first poll, a SetOffsets before the first poll, and a mark
// before the first poll. The readers: UncommittedOffsets, MarkedOffsets,
// CommittedOffsets, then the group's offset at the broker after
// CommitMarkedOffsets and after CommitUncommittedOffsets. Pre-fix,
// CommittedOffsets reported an absolute ConsumeResetOffset (AfterMilli's
// millisecond included) before the first poll and 0 after the first poll,
// a mark before the first poll recorded the partition with dirty and committed
// at 0, and an exact adjusted offset was recorded as the group's commit.
// The pending-load table test above polls every partition, and the abort
// table test below polls before the rewind, so neither fit.
func TestAuditUncommitOrigins(t *testing.T) {
	t.Parallel()

	const (
		topic = "uncommit-origins"
		group = "uncommit-origins-g"
		msgs  = 10
		none  = int64(-1) // the reader omits the partition, or the group has no commit
	)

	start := kgo.NewOffset().AtStart()
	// adjust returns an AdjustFetchOffsetsFn applying fn to every fetched offset.
	adjust := func(fn func(kgo.Offset) kgo.Offset) func(context.Context, map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
		return func(_ context.Context, fetched map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
			for _, ps := range fetched {
				for p, o := range ps {
					ps[p] = fn(o)
				}
			}
			return fetched, nil
		}
	}
	kept := map[string]map[int32]kgo.Offset{topic: {0: kgo.NewOffset().At(5)}} // an AdjustFetchOffsetsFn returns this and keeps it
	for _, tt := range []struct {
		name  string
		reset kgo.Offset
		// load is the request key the partition first needs records
		// through. The test fails the request retryably so that the
		// partition is never polled; 0 polls every record instead.
		load     kmsg.Key
		before   func(*testing.T, *Cluster) // before the consumer starts
		assigned func(*kgo.Client)          // in OnPartitionsAssigned, before the offset fetch
		adjust   func(context.Context, map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error)
		after    func(*testing.T, *kgo.Client) // once the offset fetch is done

		uncommitted, marked, committed int64 // before any commit
		afterMarked, afterUncommitted  int64 // the broker's offset after each commit, in that order
	}{
		{"nothing tracked", kgo.NewOffset().AfterMilli(time.Now().UnixMilli()), kmsg.ListOffsets, nil, nil, nil, nil,
			none, none, none, none, none},

		{"fetched commit", start, kmsg.OffsetForLeaderEpoch, func(t *testing.T, c *Cluster) {
			commitOffset(t, c, group, topic, 3)
		}, nil, nil, nil, none, none, 3, 3, 3},

		{"fetched commit, adjusted relative", start, 0, func(t *testing.T, c *Cluster) {
			commitOffset(t, c, group, topic, 3)
		}, nil, adjust(func(o kgo.Offset) kgo.Offset { return o.Relative(-2) }), func(t *testing.T, cl *kgo.Client) {
			consumeN(t, cl, msgs-1, 8*time.Second) // from 1
		}, msgs, none, none, 3, msgs},

		{"a partition the fn added", start, kmsg.OffsetForLeaderEpoch, func(t *testing.T, c *Cluster) {
			commitOffset(t, c, group, topic, 3)
		}, nil, func(_ context.Context, fetched map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
			fetched[topic][1] = kgo.NewOffset().At(7)
			return fetched, nil
		}, func(t *testing.T, cl *kgo.Client) {
			if o, ok := cl.UncommittedOffsets()[topic][1]; ok {
				t.Errorf("BUG REPRODUCED: a partition the fn added reads as a seek to %d", o.Offset)
			}
		}, none, none, 3, 3, 3},

		{"fetched commit, adjusted to the start", start, 0, func(t *testing.T, c *Cluster) {
			commitOffset(t, c, group, topic, 3)
		}, nil, adjust(func(o kgo.Offset) kgo.Offset { return o.AtStart() }), func(t *testing.T, cl *kgo.Client) {
			consumeN(t, cl, msgs, 8*time.Second)
		}, msgs, none, none, 3, msgs},

		{"fetched commit, adjusted AfterMilli", start, 0, func(t *testing.T, c *Cluster) {
			commitOffset(t, c, group, topic, 3)
		}, nil, adjust(func(o kgo.Offset) kgo.Offset { return o.AfterMilli(3) }), func(t *testing.T, cl *kgo.Client) {
			consumeN(t, cl, msgs, 8*time.Second)
		}, msgs, none, none, 3, msgs},

		{"fetched commit, adjusted epoch", start, kmsg.Fetch, func(t *testing.T, c *Cluster) {
			commitOffset(t, c, group, topic, 3)
		}, nil, adjust(func(o kgo.Offset) kgo.Offset { return o.WithEpoch(-1) }), nil,
			none, none, 3, 3, 3},

		{"fetched commit, adjusted exact", start, 0, func(t *testing.T, c *Cluster) {
			commitOffset(t, c, group, topic, 3)
		}, nil, adjust(func(o kgo.Offset) kgo.Offset { return o.At(5) }), func(t *testing.T, cl *kgo.Client) {
			consumeN(t, cl, msgs-5, 8*time.Second) // from 5
		}, msgs, none, none, 3, msgs},

		{"first poll", start, 0, nil, nil, nil, func(t *testing.T, cl *kgo.Client) {
			consumeN(t, cl, msgs, 8*time.Second)
		}, msgs, none, none, none, msgs},

		{"first poll, then a mark", start, 0, nil, nil, nil, func(t *testing.T, cl *kgo.Client) {
			consumeN(t, cl, msgs, 8*time.Second)
			cl.MarkCommitOffsets(map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: 4}}})
		}, msgs, 4, none, 4, msgs},

		{"SetOffsets before the first poll", start, kmsg.ListOffsets, nil, nil, nil, func(t *testing.T, cl *kgo.Client) {
			cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: 5}}})
		}, 5, 5, none, 5, 5},

		{"SetOffsets with no commit under AtCommitted", kgo.NewOffset().AtCommitted(), 0, nil, nil, nil, func(t *testing.T, cl *kgo.Client) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			if errs := cl.PollFetches(ctx).Errors(); len(errs) != 1 || errs[0].Partition != 0 {
				t.Fatalf("got errors %v, want one for the partition with no commit", errs)
			}
			cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: 7}}})
			consumeN(t, cl, msgs-7, 8*time.Second)
		}, msgs, 7, none, 7, msgs},

		{"SetOffsets in OnPartitionsAssigned", start, 0, nil, func(cl *kgo.Client) {
			cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: 7}}})
		}, nil, func(t *testing.T, cl *kgo.Client) {
			consumeN(t, cl, msgs-7, 8*time.Second) // from 7, the seek, not the start
		}, msgs, 7, none, 7, msgs},

		{"SetOffsets in OnPartitionsAssigned, over a commit and the fn", start, 0, func(t *testing.T, c *Cluster) {
			commitOffset(t, c, group, topic, 3)
		}, func(cl *kgo.Client) {
			cl.SetOffsets(map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: 7}}})
		}, func(context.Context, map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
			return kept, nil
		}, func(t *testing.T, cl *kgo.Client) {
			consumeN(t, cl, msgs-7, 8*time.Second) // from 7, the seek, not the commit nor the fn's 5
			if got, want := kept[topic][0], kgo.NewOffset().At(5); got != want {
				t.Errorf("BUG REPRODUCED: the map the fn returned was changed to %v, want %v", got, want)
			}
		}, msgs, 7, 3, 7, msgs},

		{"a mark before the first poll", start, kmsg.ListOffsets, nil, nil, nil, func(t *testing.T, cl *kgo.Client) {
			// The partition is not being consumed yet: the mark is dropped.
			cl.MarkCommitOffsets(map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: 7}}})
		}, none, none, none, none, none},

		{"a mark, then SetOffsets, before the first poll", start, kmsg.ListOffsets, nil, nil, nil, func(t *testing.T, cl *kgo.Client) {
			seek := map[string]map[int32]kgo.EpochOffset{topic: {0: {Epoch: -1, Offset: 7}}}
			cl.MarkCommitOffsets(seek)
			cl.SetOffsets(seek)
		}, 7, 7, none, 7, 7},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
			produceN(t, c, topic, msgs)
			if tt.before != nil {
				tt.before(t, c)
			}
			var load *FaultHandle
			if tt.load != 0 {
				load = c.Fault(Fault{Keys: []kmsg.Key{tt.load}, Err: kerr.NotLeaderForPartition, Count: -1})
			}
			opts := []kgo.Opt{
				kgo.ConsumeTopics(topic),
				kgo.ConsumerGroup(group),
				kgo.ConsumeResetOffset(tt.reset),
				kgo.AdjustFetchOffsetsFn(tt.adjust),
				kgo.AutoCommitMarks(),
				kgo.AutoCommitInterval(time.Hour), // only the manual commits below
				kgo.DisableFetchSessions(),
				kgo.FetchMaxWait(100 * time.Millisecond),
			}
			if tt.assigned != nil {
				opts = append(opts, kgo.OnPartitionsAssigned(func(_ context.Context, cl *kgo.Client, _ map[string][]int32) { tt.assigned(cl) }))
			}
			cl := newPlainClient(t, c, opts...)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			if load != nil {
				// A poll joins the group. Once the load is issued, the
				// group's offset fetch is done, and the poll is stopped
				// so that nothing drains records a SetOffsets fetches.
				pollCtx, pollCancel := context.WithCancel(ctx)
				pollDone := make(chan struct{})
				go func() {
					defer close(pollDone)
					cl.PollFetches(pollCtx)
				}()
				waitHits(t, load, 1, "the offset load was never issued")
				pollCancel()
				<-pollDone
			}
			if tt.after != nil {
				tt.after(t, cl)
			}

			// value returns the partition's offset in a reader's map, or none.
			value := func(m map[string]map[int32]kgo.EpochOffset) int64 {
				if o, ok := m[topic][0]; ok {
					return o.Offset
				}
				return none
			}
			if got := value(cl.UncommittedOffsets()); got != tt.uncommitted {
				t.Errorf("UncommittedOffsets reports %d, want %d", got, tt.uncommitted)
			}
			if got := value(cl.MarkedOffsets()); got != tt.marked {
				t.Errorf("MarkedOffsets reports %d, want %d", got, tt.marked)
			}
			if got := value(cl.CommittedOffsets()); got != tt.committed {
				t.Errorf("CommittedOffsets reports %d, want %d", got, tt.committed)
			}
			if tt.committed == none && cl.CommittedOffsets() != nil {
				t.Errorf("CommittedOffsets with no commit is non-nil")
			}

			// broker returns the group's offset for the partition at the broker, or none.
			broker := func() int64 {
				if gc, ok := groupCommits(c, group)[topic][0]; ok {
					return gc.Offset
				}
				return none
			}
			if err := cl.CommitMarkedOffsets(ctx); err != nil {
				t.Fatal(err)
			}
			if got := broker(); got != tt.afterMarked {
				t.Errorf("BUG REPRODUCED: the group's offset after CommitMarkedOffsets is %d, want %d", got, tt.afterMarked)
			}
			if err := cl.CommitUncommittedOffsets(ctx); err != nil {
				t.Fatal(err)
			}
			if got := broker(); got != tt.afterUncommitted {
				t.Errorf("BUG REPRODUCED: the group's offset after CommitUncommittedOffsets is %d, want %d", got, tt.afterUncommitted)
			}
			if got := value(cl.CommittedOffsets()); got != tt.afterUncommitted {
				t.Errorf("CommittedOffsets after the commits reports %d, want %d", got, tt.afterUncommitted)
			}
		})
	}
}

// TestAuditTxnAbortRewindNotClobberedByPendingLoad verifies the
// GroupTransactSession abort path: End(TryAbort) rewinds consumption to the
// committed offsets via setOffsets so the aborted records are re-consumed.
// Pre-fix, a pending epoch validation (queued here by a fenced fetch; in
// production by any leader move, which is exactly when aborts cluster)
// survived the rewind and reset the cursor back to the pre-abort position:
// the aborted records were never re-consumed and the next transaction
// committed past them - an exactly-once violation.
//
// The "no commit" row verifies that a partition the group has no commit for
// rewinds to where the transaction started reading, and that CommittedOffsets
// omits the partition before the abort. Pre-fix, the first poll recorded
// offset 0 as committed, and the abort rewound to 0. The "commit changed by
// the fn" row verifies that End records what the TxnOffsetCommit carried
// after a PreTxnCommitFnContext fn changed it, so the abort rewinds to the
// offset the broker holds.
func TestAuditTxnAbortRewindNotClobberedByPendingLoad(t *testing.T) {
	t.Parallel()

	const (
		topic = "txn-rewind-clobber"
		group = "txn-rewind-g"
		msgs  = 10
	)

	const none = int64(-1)
	for _, tt := range []struct {
		name      string
		reset     kgo.Offset
		precommit int   // records consumed and committed in a first transaction; 0 for none
		fnOffset  int64 // when non-zero, the first transaction's fn rewrites its commit to this offset
		committed int64 // CommittedOffsets before the abort, or none
		from      int64 // where the aborted transaction starts reading
		rewind    int64 // where the abort rewinds to
	}{
		{"after a commit", kgo.NewOffset().AtStart(), 2, 0, 2, 2, 2},
		{"no commit", kgo.NewOffset().AtEnd().Relative(-5), 0, 0, none, 5, 5},
		{"commit changed by the fn", kgo.NewOffset().AtStart(), 2, 1, 1, 2, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
			produceN(t, c, topic, msgs)

			s, err := kgo.NewGroupTransactSession(
				kgo.SeedBrokers(c.ListenAddrs()...),
				kgo.ConsumeTopics(topic),
				kgo.ConsumerGroup(group),
				kgo.TransactionalID("txn-rewind-id"),
				kgo.ConsumeResetOffset(tt.reset),
				kgo.DisableFetchSessions(),
				kgo.FetchMaxWait(100*time.Millisecond),
			)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			pollN := func(n int) []*kgo.Record {
				t.Helper()
				var records []*kgo.Record
				for ctx.Err() == nil && len(records) < n {
					fetches := s.PollRecords(ctx, n-len(records))
					if err := fetches.Err0(); err != nil {
						t.Fatalf("poll error: %v", err)
					}
					records = append(records, fetches.Records()...)
				}
				if len(records) < n {
					t.Fatalf("polled %d/%d records", len(records), n)
				}
				return records
			}

			if tt.precommit > 0 {
				if err := s.Begin(); err != nil {
					t.Fatal(err)
				}
				pollN(tt.precommit)
				endCtx := ctx
				if tt.fnOffset != 0 {
					endCtx = kgo.PreTxnCommitFnContext(ctx, func(req *kmsg.TxnOffsetCommitRequest) error {
						for i := range req.Topics {
							for j := range req.Topics[i].Partitions {
								req.Topics[i].Partitions[j].Offset = tt.fnOffset
							}
						}
						return nil
					})
				}
				if ok, err := s.End(endCtx, kgo.TryCommit); !ok || err != nil {
					t.Fatalf("commit failed: ok=%v err=%v", ok, err)
				}
			}

			// Consume the rest, then abort while an epoch validation
			// for the cursor's position is pending.
			if err := s.Begin(); err != nil {
				t.Fatal(err)
			}
			pollN(msgs - int(tt.from))
			got, ok := s.Client().CommittedOffsets()[topic][0]
			if want := tt.committed != none; ok != want || ok && got.Offset != tt.committed {
				t.Fatalf("committed offset before the abort is %v (present %v), want %d (present %v)", got, ok, tt.committed, want)
			}

			ofle := failNextOFLE(c)
			fenceNextFetch(c, topic)
			waitHits(t, ofle, 1, "the epoch validation load was never issued")

			if _, err := s.End(ctx, kgo.TryAbort); err != nil {
				t.Fatalf("abort failed: %v", err)
			}

			// The abort rewound us to start; the aborted records must be
			// re-consumed from there.
			if err := s.Begin(); err != nil {
				t.Fatal(err)
			}
			re := pollN(msgs - int(tt.rewind))
			if _, err := s.End(ctx, kgo.TryAbort); err != nil {
				t.Fatalf("cleanup abort failed: %v", err)
			}
			if re[0].Offset != tt.rewind {
				t.Fatalf("BUG REPRODUCED: first record after abort rewind has offset %d, want %d", re[0].Offset, tt.rewind)
			}
		})
	}
}

// TestAuditShareAddConsumeTopics verifies AddConsumeTopics and
// GetConsumeTopics work for share consumers. Pre-fix, both functions'
// early-return guards excluded exactly the share consumer (the only consumer
// kind where c.g and c.d are both nil), so AddConsumeTopics was a silent
// no-op and GetConsumeTopics returned nil - the share arms in their bodies
// were dead code.
func TestAuditShareAddConsumeTopics(t *testing.T) {
	t.Parallel()

	const (
		t1    = "share-add-t1"
		t2    = "share-add-t2"
		group = "share-add-g"
		msgs  = 3
	)

	c := newCluster(t,
		NumBrokers(1),
		SeedTopics(1, t1, t2),
		BrokerConfigs(map[string]string{
			"group.share.heartbeat.interval.ms": "100",
		}),
	)
	produceShareN(t, c, t1, group, msgs)

	cl := newShareConsumer(t, c, t1, group)
	consumeN(t, cl, msgs, 8*time.Second)

	cl.AddConsumeTopics(t2)

	topics := cl.GetConsumeTopics()
	var sawT2 bool
	for _, topic := range topics {
		sawT2 = sawT2 || topic == t2
	}
	if !sawT2 {
		t.Fatalf("BUG REPRODUCED: GetConsumeTopics after AddConsumeTopics(%q) = %v; AddConsumeTopics/GetConsumeTopics are no-ops for share consumers", t2, topics)
	}

	produceShareN(t, c, t2, group, msgs)
	records := consumeN(t, cl, msgs, 8*time.Second)
	for _, r := range records {
		if r.Topic != t2 {
			t.Fatalf("expected only %q records after consuming %q fully, got one from %q", t2, t1, r.Topic)
		}
	}
}

// TestAuditNegativeListOffsetsRejected verifies that a ListOffsets success
// response carrying a negative offset - which no legitimate listing produces
// - is rejected as a per-partition load error. Pre-fix, the client clamped
// the offset to 0 and silently re-consumed the partition from the start.
func TestAuditNegativeListOffsetsRejected(t *testing.T) {
	t.Parallel()

	const (
		topic = "negative-list-offsets"
		msgs  = 5
	)

	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))
	produceN(t, c, topic, msgs)

	var once atomic.Bool
	c.ControlKey(int16(kmsg.ListOffsets), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
		c.KeepControl()
		if once.Swap(true) {
			return nil, nil, false // serve later listings for real
		}
		req := kreq.(*kmsg.ListOffsetsRequest)
		resp := req.ResponseKind().(*kmsg.ListOffsetsResponse)
		for _, rt := range req.Topics {
			st := kmsg.NewListOffsetsResponseTopic()
			st.Topic = rt.Topic
			for _, rp := range rt.Partitions {
				sp := kmsg.NewListOffsetsResponseTopicPartition()
				sp.Partition = rp.Partition
				sp.ErrorCode = 0
				sp.Timestamp = -1
				sp.Offset = -42 // protocol violation: negative offset, no error
				st.Partitions = append(st.Partitions, sp)
			}
			resp.Topics = append(resp.Topics, st)
		}
		return resp, nil, true
	})

	cl := newPlainClient(t, c,
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		kgo.FetchMaxWait(100*time.Millisecond),
	)

	// Poll for a while: we must see the negative-offset error surfaced and
	// no records (consuming at the end). Pre-fix, the clamp to offset 0
	// re-consumes the whole partition instead.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var sawNegativeErr bool
	for ctx.Err() == nil {
		fetches := cl.PollFetches(ctx)
		if records := fetches.Records(); len(records) > 0 {
			t.Fatalf("BUG REPRODUCED: consumed record at offset %d; a negative ListOffsets offset was clamped to 0 and re-consumed the partition", records[0].Offset)
		}
		fetches.EachError(func(_ string, _ int32, err error) {
			if strings.Contains(err.Error(), "negative offset") {
				sawNegativeErr = true
			}
		})
	}
	if !sawNegativeErr {
		t.Fatal("expected the negative ListOffsets offset to surface as a poll error")
	}
}
