package kfake

// Round 18 of the FRANZ_AUDIT.md program: scenario "client shutdown and
// context cancellation, everywhere" (shutdown-cancel-scenario). Tests whose
// fatal message starts with BUG REPRODUCED fail against the pre-fix client and
// flip to passing with the round-18 fixes.

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// A Produce to an already-known topic, issued after Close, was silently
// orphaned: close() cancels cl.ctx and then sweeps every recBuf exactly once
// via failBufferedRecords, but the record buffering path (recBuf.bufferRecord)
// had no closed-client guard, so a record buffered into the (now drainerless)
// recBuf after the sweep was never failed. Its promise never fired, and
// BufferedProduceRecords never returned to zero, so a later Flush would hang.
// This violates the documented ErrClientClosed contract ("for producing,
// records are failed with this error"). The unknown-topic sibling path already
// honored the contract (waitUnknownTopic selects on cl.ctx.Done), so this was
// a guard present on one path-class and missing on its sibling.
func TestAuditProduceAfterCloseFailsKnownTopic(t *testing.T) {
	t.Parallel()
	const topic = "audit-produce-after-close"
	c := newCluster(t, NumBrokers(1), SeedTopics(1, topic))

	cl := newPlainClient(t, c)

	// Produce once so the topic's partitions load and a recBuf is created:
	// this is what makes the topic "known" and routes the post-close produce
	// through bufferRecord rather than the unknown-topic wait path.
	if err := cl.ProduceSync(context.Background(), &kgo.Record{Topic: topic, Value: []byte("v1")}).FirstErr(); err != nil {
		t.Fatalf("initial ProduceSync: %v", err)
	}

	cl.Close()

	ch := make(chan error, 1)
	cl.Produce(context.Background(), &kgo.Record{Topic: topic, Value: []byte("v2")}, func(_ *kgo.Record, err error) {
		ch <- err
	})

	select {
	case err := <-ch:
		if !errors.Is(err, kgo.ErrClientClosed) {
			t.Errorf("promise fired with %v, want ErrClientClosed", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("BUG REPRODUCED: promise for a known-topic Produce after Close never fired; the record was orphaned in a drainerless recBuf, contradicting the ErrClientClosed contract")
	}

	// With the record failed, the buffer count returns to zero, so a Flush
	// does not hang (pre-fix the orphan pinned BufferedProduceRecords above
	// zero forever). The count decrements AFTER the promise fires, so poll
	// briefly rather than racing that bookkeeping.
	deadline := time.Now().Add(2 * time.Second)
	for cl.BufferedProduceRecords() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if n := cl.BufferedProduceRecords(); n != 0 {
		t.Errorf("BufferedProduceRecords = %d after the failed promise, want 0", n)
	}
}

// Control: a Produce to an UNKNOWN topic after Close already honored the
// ErrClientClosed contract before the round-18 fix, because the unknown-topic
// wait path (waitUnknownTopic) selects on cl.ctx.Done. This passes both pre-
// and post-fix and pins the sibling whose guard the known-topic path was
// missing.
func TestAuditProduceAfterCloseFailsUnknownTopic(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(1))

	cl := newPlainClient(t, c)
	cl.Close()

	ch := make(chan error, 1)
	cl.Produce(context.Background(), &kgo.Record{Topic: "audit-never-seen-topic", Value: []byte("v")}, func(_ *kgo.Record, err error) {
		ch <- err
	})

	select {
	case err := <-ch:
		if !errors.Is(err, kgo.ErrClientClosed) {
			t.Errorf("promise fired with %v, want ErrClientClosed", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("promise for an unknown-topic Produce after Close never fired")
	}
}

// A logger and hooks that fail the test if the client calls any of them once
// `done` is set.
type lateCalls struct {
	t    *testing.T
	done atomic.Bool
}

func (d *lateCalls) check(what string) {
	if d.done.Load() {
		d.t.Errorf("client called %s after Wait returned", what)
	}
}

func (*lateCalls) Level() kgo.LogLevel                        { return kgo.LogLevelDebug }
func (d *lateCalls) Log(_ kgo.LogLevel, msg string, _ ...any) { d.check("Log: " + msg) }
func (d *lateCalls) OnProduceRecordUnbuffered(*kgo.Record, error) {
	d.check("OnProduceRecordUnbuffered")
}
func (d *lateCalls) OnBrokerDisconnect(kgo.BrokerMetadata, net.Conn) { d.check("OnBrokerDisconnect") }

// waitClient waits for cl, failing the test if that takes too long.
func waitClient(t *testing.T, cl *kgo.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := cl.Wait(ctx); err != nil {
		t.Fatalf("Wait: %v", err)
	}
}

// Ensure the client calls no logger, hook, or promise once Wait returns, at
// many points of the client's startup and with records still buffered.
func TestWait(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(3), SeedTopics(6, "t"))

	for _, test := range []struct {
		name string
		opt  kgo.Opt
	}{
		{"direct", kgo.ConsumeTopics("t")},
		{"group", kgo.ConsumerGroup("g")},
		{"share", kgo.ShareGroup("s")},
	} {
		t.Run(test.name, func(t *testing.T) {
			for i := range 20 {
				d := &lateCalls{t: t}
				// Not newPlainClient: its cleanup closes the client
				// again, and a second Close can log.
				cl, err := kgo.NewClient(
					kgo.SeedBrokers(c.ListenAddrs()...),
					kgo.ConsumeTopics("t"),
					test.opt,
					kgo.FetchMaxWait(10*time.Millisecond),
					kgo.WithLogger(d),
					kgo.WithHooks(d),
				)
				if err != nil {
					t.Fatal(err)
				}
				for range 20 {
					cl.Produce(context.Background(), &kgo.Record{Topic: "t"}, func(*kgo.Record, error) { d.check("a promise") })
				}
				cl.Produce(context.Background(), &kgo.Record{Topic: "t"}, kgo.AbortingFirstErrPromise(cl).Promise())
				time.Sleep(time.Duration(i) * time.Millisecond)
				cl.Close()
				waitClient(t, cl)
				d.done.Store(true)
			}
			time.Sleep(20 * time.Millisecond) // time for a late call to happen
		})
	}
}

// Runs when the client reads a DescribeCluster response.
type describeReadHook func()

func (h describeReadHook) OnBrokerRead(_ kgo.BrokerMetadata, key int16, _ int, _, _ time.Duration, _ error) {
	if key == int16(kmsg.DescribeCluster) {
		h()
	}
}

type disconnectHook func()

func (h disconnectHook) OnBrokerDisconnect(kgo.BrokerMetadata, net.Conn) { h() }

// Ensure that while a client goroutine is blocked in a dialer, hook, callback,
// or promise, Close returns and Wait waits, and that Wait returns once the
// goroutine finishes.
func TestWaitWhileBlocked(t *testing.T) {
	t.Parallel()
	c := newCluster(t, NumBrokers(1), SeedTopics(1, "t"))
	ctx := context.Background()

	for _, test := range []struct {
		name  string
		opts  func(block func()) []kgo.Opt
		start func(cl *kgo.Client, block func())
	}{
		{
			name: "dial",
			opts: func(block func()) []kgo.Opt {
				return []kgo.Opt{kgo.ConsumeTopics("t"), kgo.Dialer(func(context.Context, string, string) (net.Conn, error) {
					block()
					return nil, errors.New("dial failed")
				})}
			},
		},
		{
			name: "read hook",
			opts: func(block func()) []kgo.Opt { return []kgo.Opt{kgo.WithHooks(describeReadHook(block))} },
			start: func(cl *kgo.Client, _ func()) {
				go cl.Request(ctx, kmsg.NewPtrDescribeClusterRequest())
			},
		},
		{
			name: "commit callback",
			opts: func(func()) []kgo.Opt {
				return []kgo.Opt{kgo.ConsumeTopics("t"), kgo.ConsumerGroup("g"), kgo.DisableAutoCommit()}
			},
			start: func(cl *kgo.Client, block func()) {
				cl.CommitOffsets(ctx, map[string]map[int32]kgo.EpochOffset{"t": {0: {Offset: 1}}}, func(*kgo.Client, *kmsg.OffsetCommitRequest, *kmsg.OffsetCommitResponse, error) {
					block()
				})
			},
		},
		{
			name: "another Close",
			opts: func(block func()) []kgo.Opt { return []kgo.Opt{kgo.WithHooks(disconnectHook(block))} },
			start: func(cl *kgo.Client, _ func()) {
				cl.Ping(ctx)
				go cl.Close()
			},
		},
		{
			name: "promise that calls Close",
			start: func(cl *kgo.Client, block func()) {
				cl.Produce(ctx, &kgo.Record{Topic: "t"}, func(*kgo.Record, error) {
					block()
					cl.Close()
				})
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			var once sync.Once
			entered, release := make(chan struct{}), make(chan struct{})
			block := func() {
				once.Do(func() { close(entered) })
				<-release
			}
			var opts []kgo.Opt
			if test.opts != nil {
				opts = test.opts(block)
			}
			cl := newPlainClient(t, c, opts...)
			if test.start != nil {
				test.start(cl, block)
			}
			waitCh(t, entered, "no client goroutine blocked")
			cl.Close()
			short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
			defer cancel()
			if err := cl.Wait(short); err == nil {
				t.Error("Wait returned while a client goroutine was still blocked")
			}
			close(release)
			waitClient(t, cl)
		})
	}
}
