package kgo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func checkSessionCallbackLock(t *testing.T, s *GroupTransactSession) {
	t.Helper()
	if s.failMu.TryLock() {
		s.failMu.Unlock()
		t.Error("callback ran without failMu held")
	}
}

func TestGroupTransactSessionRevoked(t *testing.T) {
	t.Parallel()
	for _, b := range []GroupBalancer{CooperativeStickyBalancer(), RangeBalancer()} {
		t.Run(b.ProtocolName(), func(t *testing.T) {
			logs := newRingLogger(new(nopLogger), 32)
			var s *GroupTransactSession
			var got []int
			s, err := NewGroupTransactSession(
				ConsumerGroup("g"), TransactionalID("txn"), WithLogger(logs),
				OnPartitionsRevoked(func(_ context.Context, _ *Client, rev map[string][]int32) {
					checkSessionCallbackLock(t, s)
					got = append(got, len(rev["t"]))
				}),
			)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			cl := s.Client()
			cl.consumer.g.cooperative.Store(b.IsCooperative())
			ch := s.revokedCh
			for i, rev := range []map[string][]int32{nil, {"t": {0}}, nil, {"t": {1, 2}}} {
				cl.cfg.onRevoked(t.Context(), cl, rev)
				want := !b.IsCooperative() || i > 0
				if s.revoked != want || closed(ch) != want || s.revokedCh != ch {
					t.Fatalf("revoke %d: revoked = %v, channel closed = %v, want both %v on the original channel", i, s.revoked, closed(ch), want)
				}
			}
			if !slices.Equal(got, []int{0, 1, 0, 2}) {
				t.Errorf("revoked partition counts = %v, want [0 1 0 2]", got)
			}

			// Only the first empty cooperative revoke can allow a commit.
			logs.mu.Lock()
			defer logs.mu.Unlock()
			var allowed int
			for _, entry := range logs.buf {
				if strings.Contains(entry.msg, "allowing next commit") {
					allowed++
				}
			}
			want := 0
			if b.IsCooperative() {
				want = 1
			}
			if allowed != want {
				t.Errorf("logged allowing next commit %d times, want %d", allowed, want)
			}
		})
	}
}

func TestGroupTransactSessionLost(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"OnPartitionsLost", "OnPartitionsRevoked"} {
		t.Run(name, func(t *testing.T) {
			var s *GroupTransactSession
			var got []int32
			record := func(_ context.Context, _ *Client, lost map[string][]int32) {
				checkSessionCallbackLock(t, s)
				got = append(got, lost["t"]...)
			}
			opts := []Opt{ConsumerGroup("g"), TransactionalID("txn")}
			if name == "OnPartitionsLost" {
				opts = append(opts, OnPartitionsLost(record), OnPartitionsRevoked(func(context.Context, *Client, map[string][]int32) {
					t.Error("called OnPartitionsRevoked despite an explicit OnPartitionsLost")
				}))
			} else {
				opts = append(opts, OnPartitionsRevoked(record))
			}
			s, err := NewGroupTransactSession(opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			cl := s.Client()
			ch := s.lostCh
			for _, p := range []int32{0, 1} {
				cl.cfg.onLost(t.Context(), cl, map[string][]int32{"t": {p}})
				if !s.lost || !closed(ch) || s.lostCh != ch || s.revoked {
					t.Fatalf("loss %d: lost = %v, channel closed = %v, revoked = %v", p, s.lost, closed(ch), s.revoked)
				}
			}
			if !slices.Equal(got, []int32{0, 1}) {
				t.Errorf("lost partitions = %v, want [0 1]", got)
			}
		})
	}
}

// This test is identical to TestGroupETL but based around transactions.
func TestTxnEtl(t *testing.T) {
	t.Parallel()

	topic1, topic1Cleanup := tmpTopic(t)
	t.Cleanup(topic1Cleanup)

	body := []byte(randsha()) // a small body so we do not flood RAM

	////////////////////
	// PRODUCER START //
	////////////////////

	go func() {
		cl, err := newTestClient(
			WithLogger(BasicLogger(os.Stderr, testLogLevel, func() string {
				return time.Now().UTC().Format("15:04:05.999") + " "
			})),
			TransactionalID("p"+randsha()),
			TransactionTimeout(2*time.Minute),
			MaxBufferedRecords(10000),
			StreamingCompression(),
			UnknownTopicRetries(-1), // see comment below
		)
		if err != nil {
			panic(err)
		}

		defer cl.Close()

		offsets := make(map[int32]int64)
		partsUsed := make(map[int32]struct{})

		if err := cl.BeginTransaction(); err != nil {
			t.Errorf("unable to begin transaction: %v", err)
		}
		defer func() {
			if err := cl.Flush(context.Background()); err != nil {
				t.Errorf("unable to flush: %v", err)
			}
			if err := cl.EndTransaction(context.Background(), true); err != nil {
				t.Errorf("unable to end transaction: %v", err)
			}
		}()
		var safeUnsafe bool
		for i := range testRecordLimit {
			// We start with a transaction, and every 10k records
			// we commit and begin a new one.
			if i > 0 && i%10000 == 0 {
				how := EndBeginTxnSafe
				if safeUnsafe && allowUnsafe {
					how = EndBeginTxnUnsafe
				}
				safeUnsafe = !safeUnsafe
				if err := cl.EndAndBeginTransaction(context.Background(), how, TryCommit, func(_ context.Context, err error) error {
					if err != nil {
						t.Errorf("unable to end transaction: %v", err)
					}
					return err
				}); err != nil {
					t.Errorf("unable to begin transaction: %v", err)
				}
			}

			myKey := []byte(strconv.Itoa(i))
			cl.Produce(
				context.Background(),
				&Record{
					Topic: topic1,
					Key:   myKey,
					Value: body,
				},
				func(r *Record, err error) {
					if err != nil {
						t.Errorf("unexpected produce err: %v", err)
					}
					if !bytes.Equal(r.Key, myKey) {
						t.Errorf("unexpected out of order key; got %s != exp %v", r.Key, myKey)
					}

					// ensure the offsets for this partition are monotonically increasing
					current, ok := offsets[r.Partition]
					if ok && r.Offset <= current {
						t.Errorf("partition %d produced offsets out of order, got %d != exp %d", r.Partition, r.Offset, current+1)
					}
					offsets[r.Partition] = r.Offset
					partsUsed[r.Partition] = struct{}{}
				},
			)
		}
	}()

	////////////////////////////
	// CONSUMER CHAINING TEST //
	////////////////////////////

	tcs := []struct {
		name       string
		balancer   GroupBalancer
		enable848  bool
		instanceID string
	}{
		{"range", RangeBalancer(), false, ""},
		{"cooperative-sticky", CooperativeStickyBalancer(), false, ""},
		{"range/848", RangeBalancer(), true, ""},
		{"sticky/848", StickyBalancer(), true, ""},
		{"cooperative-sticky/static", CooperativeStickyBalancer(), false, "static"},
		{"sticky/848/static", StickyBalancer(), true, "static"},
	}

	var wg sync.WaitGroup
	for _, tc := range tcs {
		etlSem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			t.Run(tc.name, func(t *testing.T) {
				defer func() { <-etlSem }()
				testChainETL(
					t,
					topic1,
					body,
					true,
					tc.balancer,
					tc.enable848,
					tc.instanceID,
				)
			})
		}()
	}
	wg.Wait()
}

func (c *testConsumer) goTransact(txnsBeforeQuit int) {
	c.wg.Add(1)
	go c.transact(txnsBeforeQuit)
}

func (c *testConsumer) transact(txnsBeforeQuit int) {
	defer c.wg.Done()

	txid := randsha()
	// Under -race with full-suite parallel load on a single broker, an
	// otherwise-fast commit can take longer than the default 60s,
	// triggering the broker's TransactionTimeout and bumping the
	// producer epoch -- the next TxnOffsetCommit then fails with
	// InvalidProducerEpoch (which is fatal post-KIP-890 and rightly
	// fails the test). Give more slack under -race.
	txnTimeout := 60 * time.Second
	if testIsRace {
		txnTimeout = 3 * time.Minute
	}
	opts := []Opt{
		// Kraft sometimes returns success from topic creation, and
		// then returns UnknownTopicXyz for a while in metadata loads.
		// It also returns NotLeaderXyz; we handle both problems.
		UnknownTopicRetries(-1),
		TransactionalID(txid),
		TransactionTimeout(txnTimeout),
		// Transactional tests use an instance ID (below) so member
		// death leaves the session dangling until the session timeout.
		// The broker default (up to 45s) keeps partitions locked long
		// enough that the test deadline can fire before the next
		// consumer joins, so cap to 20s explicitly.
		SessionTimeout(20 * time.Second),
		WithLogger(testLogger()),
		// Control records have their own unique offset, so for testing,
		// we keep the record to ensure we do not doubly consume control
		// records (unless aborting).
		KeepControlRecords(),
		ConsumerGroup(c.group),
		ConsumeTopics(c.consumeFrom),
		FetchIsolationLevel(ReadCommitted()),
		Balancers(c.balancer),
		MaxBufferedRecords(10000),
		WithPools(new(primitivePool)),
	}
	var myInstanceID string
	if c.instanceID != "" {
		myInstanceID = fmt.Sprintf("%s-%s-%d", c.instanceID, c.group, c.instanceIDCounter.Add(1))
		opts = append(opts, InstanceID(myInstanceID))
	}
	if c.enable848 {
		opts = append(opts, ServerSideBalancer())
	}
	opts = append(opts, testClientOpts()...)

	txnSess, _ := NewGroupTransactSession(opts...)
	defer c.leaveGroupStatic(adm(), myInstanceID)
	defer txnSess.Close()

	ntxns := 0 // for if txnsBeforeQuit is non-negative

	for {
		// We poll with a short timeout so that we do not hang waiting
		// at the end if another consumer hit the limit.
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		fetches := txnSess.PollFetches(ctx)
		cancel()
		if err := fetches.Err(); err == context.DeadlineExceeded || err == context.Canceled || err == ErrClientClosed {
			if consumed := int(c.consumed.Load()); consumed == testRecordLimit {
				return
			} else if consumed > testRecordLimit {
				c.mu.Lock()
				npo := len(c.partOffsets)
				c.mu.Unlock()
				panic(fmt.Sprintf("invalid: consumed too much from %s (at %d, uniq_part_offsets %d, group %s, tx %s)", c.consumeFrom, consumed, npo, c.group, txid))
			}
			continue
		}

		if fetchErrs := fetches.Errors(); len(fetchErrs) > 0 {
			c.sendErr(fmt.Errorf("poll got unexpected errs: %v", fetchErrs))
		}

		if err := txnSess.Begin(); err != nil {
			c.sendErr(fmt.Errorf("BeginTransaction unexpected err: %v", err))
		}

		// We save everything we consume in fetchRecs and only account
		// for the consumption if our transaction is successful.
		type fetchRec struct {
			offset  int64
			num     int // key num
			control bool
		}
		fetchRecs := make(map[int32][]fetchRec)

		for iter := fetches.RecordIter(); !iter.Done(); {
			r := iter.Next()

			if r.Attrs.IsControl() {
				fetchRecs[r.Partition] = append(fetchRecs[r.Partition], fetchRec{offset: r.Offset, control: true})
				continue
			}
			keyNum, err := strconv.Atoi(string(r.Key))
			if err != nil {
				c.sendErr(err)
			}
			if !bytes.Equal(r.Value, c.expBody) {
				c.sendErr(fmt.Errorf("body not what was expected"))
			}
			fetchRecs[r.Partition] = append(fetchRecs[r.Partition], fetchRec{offset: r.Offset, num: keyNum})

			txnSess.Produce(
				context.Background(),
				&Record{
					Topic: c.produceTo,
					Key:   slices.Clone(r.Key),
					Value: slices.Clone(r.Value),
				},
				func(_ *Record, err error) {
					if err != nil && !errors.Is(err, ErrAborting) {
						c.sendErr(fmt.Errorf("unexpected transactional produce err: %v", err))
					}
				},
			)
			r.Recycle() // we take care above to copy necessary fields
		}

		wantCommit := txnsBeforeQuit < 0 || ntxns < txnsBeforeQuit

		committed, err := txnSess.End(context.Background(), TransactionEndTry(wantCommit))
		if err != nil {
			// Any err here means kgo's txn.go isAbortableCommitErr
			// did NOT absorb this error -- either it's a genuinely
			// fatal condition (producer fence, auth failure) or a
			// new transient case kgo should be teaching to absorb.
			// Either way the test should fail so we notice. We
			// still `continue` so the background ETL goroutines
			// don't over-count fetchRecs (the records aren't
			// durably consumed) before the test exit path fires.
			c.sendErr(fmt.Errorf("flush unexpected err: %v", err))
			continue
		} else if !committed {
			if !wantCommit {
				return
			}
			continue
		}

		ntxns++

		c.mu.Lock()

		for part, recs := range fetchRecs {
			for _, rec := range recs {
				po := partOffset{part, rec.offset}
				if _, exists := c.partOffsets[po]; exists {
					c.sendErr(fmt.Errorf("saw double offset t %s p%do%d (txn #%d, txid %s)", c.consumeFrom, po.part, po.offset, ntxns, txid))
				}
				c.partOffsets[po] = struct{}{}

				if !rec.control {
					c.part2key[part] = append(c.part2key[part], rec.num)
					c.consumed.Add(1)
				}
			}
		}
		c.mu.Unlock()
	}
}
