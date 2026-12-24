package kfake

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Kafka tracks acquired records by member, so a member can ack the records it
// holds after it opens a new share session. INVALID_SHARE_SESSION_EPOCH leaves
// the records acquired, so their acks must go out in the new session. With
// SHARE_SESSION_NOT_FOUND, the broker already released the records, so the
// acks must fail.
func TestShareGroupAckAfterSessionReset(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		code   int16
		expErr error
	}{
		{"records still acquired", kerr.InvalidShareSessionEpoch.Code, nil},
		{"records released", kerr.ShareSessionNotFound.Code, kerr.InvalidShareSessionEpoch},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			const (
				topic = "share-ack-after-reset"
				group = "share-ack-after-reset-group"
				total = 10
			)
			c := newCluster(t, SeedTopics(1, topic))
			produceShareN(t, c, topic, group, total)

			var (
				inject   atomic.Bool
				injected = make(chan struct{})
				mu       sync.Mutex
				results  []error
			)
			c.ControlKey(int16(kmsg.ShareFetch), func(kreq kmsg.Request) (kmsg.Response, error, bool) {
				c.KeepControl()
				req := kreq.(*kmsg.ShareFetchRequest)
				if req.ShareSessionEpoch > 0 && inject.CompareAndSwap(true, false) {
					close(injected)
					resp := req.ResponseKind().(*kmsg.ShareFetchResponse)
					resp.ErrorCode = test.code
					return resp, nil, true
				}
				return nil, nil, false
			})

			cl := newShareConsumer(t, c, topic, group,
				kgo.FetchMaxWait(100*time.Millisecond),
				kgo.ShareAckCallback(func(_ *kgo.Client, rs kgo.ShareAckResults) {
					mu.Lock()
					defer mu.Unlock()
					for _, r := range rs {
						results = append(results, r.Err)
					}
				}),
			)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			var held []*kgo.Record
			for len(held) < total {
				fs := cl.PollFetches(ctx)
				if err := fs.Err0(); err != nil {
					t.Fatalf("polled %d of %d records: %v", len(held), total, err)
				}
				held = append(held, fs.Records()...)
			}

			// The client's next fetch loses the session while we hold
			// every record.
			inject.Store(true)
			select {
			case <-injected:
			case <-ctx.Done():
				t.Fatal("client sent no fetch in an open session")
			}
			for _, r := range held {
				r.Ack(kgo.AckAccept)
			}
			if err := cl.FlushAcks(ctx); err != nil {
				t.Fatalf("unable to flush acks: %v", err)
			}

			mu.Lock()
			defer mu.Unlock()
			if len(results) == 0 {
				t.Fatal("no ack results")
			}
			for _, err := range results {
				if !errors.Is(err, test.expErr) {
					t.Errorf("got ack error %v, exp %v", err, test.expErr)
				}
			}
		})
	}
}
