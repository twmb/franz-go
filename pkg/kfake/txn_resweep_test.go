package kfake

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

// TestAuditTxnEndTxnUnknownServerErrorNotFalseCommit verifies that an
// UNKNOWN_SERVER_ERROR from EndTxn during a GroupTransactSession commit is NOT
// reported as a successful commit.
//
// GroupTransactSession.End does not resend an EndTxn answered with
// UNKNOWN_SERVER_ERROR: End returns the error, and a second End returns the
// same error without sending anything.
//
// Some brokers (e.g. Redpanda in certain versions) return UNKNOWN_SERVER_ERROR
// from EndTxn; conformant Kafka / kfake does not emit it on their own, so the
// test injects it via a fault.
//
// Before KIP-447, after a group timeout, End stops resending a commit that
// sent offsets. A commit that sent no offsets, and an abort, have no limit,
// and End does not sleep 500ms after a commit that sent no offsets.
//
// Close cancels an End that is resending EndTxn. A LeaveGroup with no Close
// waits, and End resends until the commit succeeds.
func TestAuditTxnEndTxnUnknownServerErrorNotFalseCommit(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name          string
		err           *kerr.Error   // what the faulted EndTxn requests get
		faults        int           // EndTxn requests that get err; -1 is every one
		pre447        bool          // pin TxnOffsetCommit below KIP-447
		rebalance     time.Duration // if non-zero, the rebalance timeout
		session       time.Duration // if non-zero, the session timeout
		noOffsets     bool          // the transaction produces a record and consumes nothing
		offsetErr     *kerr.Error   // if non-nil, the TxnOffsetCommit gets this answer, and End aborts and returns no error
		closeMidEnd   bool          // End has context.Background(), and Close runs once End has resent an EndTxn
		leaveMidEnd   bool          // LeaveGroup runs once End has resent an EndTxn, and the fault is removed one EndTxn later
		wantCommitted bool
	}{
		{name: "every-end", err: kerr.UnknownServerError, faults: -1},
		{name: "one-end", err: kerr.UnknownServerError, faults: 1}, // a resent commit would succeed
		{name: "pre447-not-coordinator", err: kerr.NotCoordinator, faults: -1, pre447: true, rebalance: time.Second},
		{name: "pre447-session-timeout", err: kerr.NotCoordinator, faults: -1, pre447: true, session: time.Second},
		{name: "close-mid-end", err: kerr.CoordinatorLoadInProgress, faults: -1, closeMidEnd: true},
		{name: "leave-mid-end", err: kerr.CoordinatorLoadInProgress, faults: -1, leaveMidEnd: true, wantCommitted: true},
		// The resend waits a retry backoff of at least 200ms, which is
		// past the rebalance timeout of these two rows.
		{name: "no-offsets-past-rebalance-timeout", err: kerr.NotCoordinator, faults: 1, rebalance: 100 * time.Millisecond, noOffsets: true, wantCommitted: true},
		{name: "pre447-abort-past-rebalance-timeout", err: kerr.NotCoordinator, faults: 1, pre447: true, rebalance: 100 * time.Millisecond, offsetErr: kerr.RebalanceInProgress},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			const (
				topic = "audit-endtxn-use"
				group = "audit-endtxn-use-g"
				msgs  = 4
			)

			c := newCluster(t, NumBrokers(1), SeedTopics(1, topic), GroupMinSessionTimeout(time.Second))
			produceN(t, c, topic, msgs)
			inits := c.Fault(Fault{Keys: []kmsg.Key{kmsg.InitProducerID}, Observe: true, Count: -1})

			opts := []kgo.Opt{
				kgo.SeedBrokers(c.ListenAddrs()...),
				kgo.ConsumeTopics(topic),
				kgo.ConsumerGroup(group),
				kgo.TransactionalID("audit-endtxn-use-id"),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
				kgo.FetchMaxWait(100 * time.Millisecond),
			}
			if test.pre447 {
				v := kversion.Stable()
				v.SetMaxKeyVersion(int16(kmsg.TxnOffsetCommit), 2)
				opts = append(opts, kgo.MaxVersions(v))
			}
			if test.rebalance != 0 {
				opts = append(opts, kgo.RebalanceTimeout(test.rebalance))
			}
			if test.session != 0 {
				opts = append(opts, kgo.SessionTimeout(test.session), kgo.HeartbeatInterval(test.session/10))
			}
			// End logs this line when it keeps the session's rebalance
			// callbacks waiting for 500ms after a commit.
			slept := &msgLogger{msg: "sleeping 500ms before allowing a rebalance to continue to give the brokers a chance to write txn markers and avoid duplicates", seen: make(chan struct{}, 1)}
			if test.noOffsets {
				opts = append(opts, kgo.WithLogger(slept))
			}
			s, err := kgo.NewGroupTransactSession(opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			// Consume all records so the commit has real offsets to
			// advance. A noOffsets row produces instead. Unless a row pins
			// TxnOffsetCommit below KIP-447, the TxnOffsetCommit negotiates
			// KIP-447, and End skips its pre-447 sleep.
			if err := s.Begin(); err != nil {
				t.Fatal(err)
			}
			polls := msgs
			if test.noOffsets {
				polls = 0
				if err := s.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("v")}).FirstErr(); err != nil {
					t.Fatal(err)
				}
			}
			var got int
			for ctx.Err() == nil && got < polls {
				fetches := s.PollRecords(ctx, polls-got)
				if err := fetches.Err0(); err != nil {
					t.Fatalf("poll error: %v", err)
				}
				got += len(fetches.Records())
			}
			if got < polls {
				t.Fatalf("polled %d/%d records", got, polls)
			}

			// The observer goes in first: a faulted request hits every
			// fault it matches, and only the erroring fault answers.
			sent := c.Fault(Fault{Keys: []kmsg.Key{kmsg.EndTxn}, Observe: true, Count: -1})
			endtxns := c.Fault(Fault{
				Keys:  []kmsg.Key{kmsg.EndTxn},
				Err:   test.err,
				Count: test.faults,
			})
			if test.offsetErr != nil {
				c.Fault(Fault{Keys: []kmsg.Key{kmsg.TxnOffsetCommit}, Err: test.offsetErr})
			}

			endCtx := ctx
			if test.closeMidEnd {
				endCtx = context.Background()
			}
			type endResult struct {
				committed bool
				err       error
			}
			ended := make(chan endResult, 1)
			go func() {
				committed, err := s.End(endCtx, kgo.TryCommit)
				ended <- endResult{committed, err}
			}()
			if test.closeMidEnd || test.leaveMidEnd {
				if err := endtxns.Wait(ctx, 2); err != nil {
					endtxns.Remove() // End can now finish, and with it the deferred Close
					t.Fatalf("End resent no EndTxn (%d sent): %v", sent.Hits(), err)
				}
			}
			if test.leaveMidEnd {
				left := make(chan struct{})
				go func() {
					defer close(left)
					s.Client().LeaveGroup()
				}()
				wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
				werr := endtxns.Wait(wctx, endtxns.Hits()+1)
				wcancel()
				select {
				case <-left:
					t.Error("LeaveGroup returned before End returned")
				default:
				}
				endtxns.Remove() // End can now commit, and the leave finishes after End returns
				if werr != nil {
					t.Errorf("End stopped resending EndTxn after LeaveGroup (%d sent): %v", sent.Hits(), werr)
				}
			}
			if test.closeMidEnd {
				closed := make(chan struct{})
				go func() {
					defer close(closed)
					s.Close()
				}()
				select {
				case <-closed:
				case <-time.After(5 * time.Second):
					t.Errorf("Close did not return within 5s while End resends EndTxn: %d EndTxn sent, End returned: %v", sent.Hits(), len(ended) == 1)
					endtxns.Remove() // End can now finish, and Close after it
					<-closed
				}
			}
			res := <-ended
			committed, err := res.committed, res.err
			if endtxns.Hits() == 0 {
				t.Fatalf("expected the EndTxn fault to fire at least once, got 0 (err=%v)", err)
			}
			wantErr := !test.wantCommitted && test.offsetErr == nil
			if committed != test.wantCommitted || (err != nil) != wantErr {
				t.Fatalf("End returned committed=%v err=%v, want committed=%v and an error %v", committed, err, test.wantCommitted, wantErr)
			}
			if len(slept.seen) > 0 {
				t.Error("End kept the rebalance callbacks waiting for 500ms after a commit that sent no offsets")
			}
			if test.err == kerr.UnknownServerError && (sent.Hits() != 1 || !errors.Is(err, test.err)) {
				t.Errorf("End sent %d EndTxn and returned %v, want UNKNOWN_SERVER_ERROR after one EndTxn", sent.Hits(), err)
			}
			if test.pre447 && ctx.Err() != nil {
				t.Fatal("End was still resending EndTxn when the test's 30s context ended")
			}
			if wantErr {
				endtxns.Remove()
				pre, preSent := inits.Hits(), sent.Hits()
				if committed2, err2 := s.End(ctx, kgo.TryCommit); committed2 || err2 == nil || !errors.Is(err, err2) || inits.Hits() != pre || sent.Hits() != preSent {
					t.Fatalf("second End: got committed=%v err=%v after %d InitProducerID and %d EndTxn, want %v after none", committed2, err2, inits.Hits()-pre, sent.Hits()-preSent, err)
				}
			}
		})
	}
}
