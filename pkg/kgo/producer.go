package kgo

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo/internal/xsync"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type producer struct {
	// mu and c are used for flush and drain notifications; mu is used for
	// a few other tight locks.
	mu xsync.Mutex
	c  *sync.Cond

	bufferedRecords int64
	bufferedBytes   int64

	// mergeOff is set if a merged batch ever exceeds its limit, which
	// means the merge bound is wrong for some codec; see mergeSpan.
	mergeOff atomic.Bool

	cl *Client

	topicsMu xsync.Mutex // locked to prevent concurrent updates; reads are always atomic
	topics   *topicsPartitions

	// Hooks exist behind a pointer because likely they are not used.
	// We only take up one byte vs. 6.
	hooks *struct {
		buffered    []HookProduceRecordBuffered
		partitioned []HookProduceRecordPartitioned
		unbuffered  []HookProduceRecordUnbuffered
	}

	// unknownTopics buffers all records for topics that are not loaded.
	// The map is to a pointer to a slice for reasons documented in
	// waitUnknownTopic.
	//
	// storePartitionsUpdate keeps unknownTopicsMu locked while it buffers
	// a new topic's records and then stores the topic's partitions. A
	// reader of topics that must not miss those partitions locks
	// unknownTopicsMu first.
	unknownTopicsMu xsync.Mutex
	unknownTopics   map[string]*unknownTopicProduces

	// The topics removeUnloadedTopics checks; guarded by unknownTopicsMu.
	failedUnknownTopics map[string]struct{}

	id           atomic.Value
	producingTxn atomic.Bool

	// recreatedInTxn holds topics the current transaction produced to
	// before they were deleted and recreated. The transaction cannot
	// commit; see EndTransaction. BeginTransaction clears it.
	recreatedInTxnMu xsync.Mutex
	recreatedInTxn   map[string]struct{}

	// We must have a producer field for flushing; we cannot just have a
	// field on recBufs that is toggled on flush. If we did, then a new
	// recBuf could be created and records sent to while we are flushing.
	flushing     atomic.Int32 // >0 if flushing, can Flush many times concurrently
	blocked      atomic.Int32 // >0 if over max recs or bytes
	blockedBytes int64

	aborting atomic.Int32 // >0 if aborting, can abort many times concurrently

	idMu      xsync.Mutex
	idVersion int16

	batchPromises ring[batchPromise] // we never call die() on it

	// onBatchPromiseBroadcast, if non-nil, is invoked from finishPromises
	// immediately before the per-batch p.c.Broadcast() fires, with moreQueued
	// reporting whether further promise elements are still queued in the ring
	// (i.e. the broadcast is firing mid-drain rather than at ring exit). It
	// exists purely so tests can observe the broadcast deterministically at
	// its source instead of racing a woken goroutine; it is always nil in
	// production.
	onBatchPromiseBroadcast func(moreQueued bool)

	txnMu xsync.Mutex
	inTxn bool
	// endUnconfirmed is what an EndTxn sent, while we do not know whether
	// that EndTxn happened: ctx ended or the client closed before an answer
	// with an outcome, or the broker answered UNKNOWN_SERVER_ERROR.
	// EndTransaction restores the transaction state it consumed, and a later
	// EndTransaction with the same TransactionEndTry resends the same EndTxn.
	//
	// producerID loads the producer ID, then endUnconfirmed, and does not
	// reload the producer ID while endUnconfirmed is set. EndTransaction
	// sets endUnconfirmed before EndTransaction fails the producer ID for
	// reload, and before EndTransaction sends EndTxn(abort) at a producer
	// ID that needs recovery. EndTransaction clears endUnconfirmed only
	// after EndTransaction replaces the producer ID, or once the
	// coordinator has no open transaction for the producer ID, so a
	// producerID call running at the same time does not reload the
	// producer ID while the coordinator may still have our transaction
	// open.
	endUnconfirmed atomic.Pointer[sentEndTxn]
	tx890p2        atomic.Bool

	// producedInTxn is set when a record is buffered within the current
	// transaction and reset by BeginTransaction. EndTransaction consults
	// it under KIP-890 part 2, where produce requests implicitly add
	// partitions broker-side before the data append: a transaction whose
	// every produce FAILED still needs an EndTxn abort even though no
	// partition was marked addedToTxn client-side (marking happens only
	// on produce success).
	producedInTxn atomic.Bool

	// addUnconfirmed tells EndTransaction to abort a transaction that nothing
	// was confirmed as added to, because Kafka may have begun the transaction
	// without telling us. We set addUnconfirmed if we lose the reply to an
	// AddPartitionsToTxn or an AddOffsetsToTxn, or if Kafka replies with an
	// error that Kafka can return after beginning the transaction.
	// BeginTransaction resets addUnconfirmed.
	addUnconfirmed atomic.Bool

	// addingToTxn counts built AddPartitionsToTxn requests that have not
	// finished. Flush waits for it: a metadata load error can fail the
	// batches of an add that is still retrying. We increment under the
	// batch's recBuf.mu and decrement under mu.
	addingToTxn atomic.Int32
}

// BufferedProduceRecords returns the number of records currently buffered for
// producing within the client.
//
// This can be used as a gauge to determine how far behind the client is for
// flushing records produced by your client (which can help determine network /
// cluster health).
func (cl *Client) BufferedProduceRecords() int64 {
	cl.producer.mu.Lock()
	defer cl.producer.mu.Unlock()
	return cl.producer.bufferedRecords + int64(cl.producer.blocked.Load())
}

// BufferedProduceBytes returns the number of bytes currently buffered for
// producing within the client. This is the sum of all keys, values, and header
// keys/values. See the related [BufferedProduceRecords] for more information.
func (cl *Client) BufferedProduceBytes() int64 {
	cl.producer.mu.Lock()
	defer cl.producer.mu.Unlock()
	return cl.producer.bufferedBytes + cl.producer.blockedBytes
}

// EnsureProduceConnectionIsOpen attempts to open a produce connection to all
// specified brokers, or all brokers if `brokers` is empty or contains -1.
// Broker IDs less than -1 are ignored.
//
// This can be used in an attempt to reduce the latency when producing if your
// application produces infrequently: you can force open a produce connection a
// bit earlier than you intend to produce, rather than at the moment you
// produce. In rare circumstances, it is possible that a connection that was
// ensured to be open may close before you produce.
//
// This returns an errors.Join'd error that merges a message for all brokers
// that failed to be opened as well as why.
func (cl *Client) EnsureProduceConnectionIsOpen(ctx context.Context, brokers ...int32) error {
	var (
		keep = make([]int32, 0, len(brokers)) // not brokers[:0], which would rewrite the caller's slice
		all  bool
		wg   sync.WaitGroup
		mu   xsync.Mutex
		errs []error
	)
	for _, b := range brokers {
		switch {
		case b < -1:
		case b == -1:
			all = true
		case b > -1:
			keep = append(keep, b)
		}
	}
	var toOpen []*broker
	if all || len(brokers) == 0 {
		// A KIP-951 move sorts cl.brokers in place after we unlock.
		cl.brokersMu.RLock()
		toOpen = slices.Clone(cl.brokers)
		if len(toOpen) == 0 {
			cl.brokersMu.RUnlock()
			if err := cl.fetchBrokerMetadata(ctx); err != nil {
				return err
			}
			cl.brokersMu.RLock()
			toOpen = slices.Clone(cl.brokers)
		}
		cl.brokersMu.RUnlock()
	} else {
		for _, b := range keep {
			wg.Add(1)
			go func() {
				defer wg.Done()

				br, err := cl.brokerOrErr(ctx, b, errUnknownBroker)

				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					errs = append(errs, fmt.Errorf("%d: %w", b, err))
					return
				}
				toOpen = append(toOpen, br)
			}()
		}
		wg.Wait()
	}

	waits := make([]*respWaiter, len(toOpen))
	for i, br := range toOpen {
		waits[i] = br.issue(ctx, &forceOpenReq{new(kmsg.ProduceRequest)})
	}
	for i, w := range waits {
		if _, err := w.wait(); err != nil {
			errs = append(errs, fmt.Errorf("%d: %w", toOpen[i].meta.NodeID, err))
		}
	}

	return errors.Join(errs...)
}

type unknownTopicProduces struct {
	buffered []promisedRec
	wait     chan error // load errors
	fatal    chan error // must-signal quit errors; capacity 1
}

func (p *producer) init(cl *Client) {
	p.cl = cl
	p.topics = newTopicsPartitions()
	p.unknownTopics = make(map[string]*unknownTopicProduces)
	p.idVersion = -1
	p.id.Store(&producerID{
		id:    -1,
		epoch: -1,
		err:   errReloadProducerID,
	})
	p.c = sync.NewCond(&p.mu)
	p.batchPromises.initMaxLen(max(int(cl.cfg.maxBufferedRecords), 8192))

	inithooks := func() {
		if p.hooks == nil {
			p.hooks = &struct {
				buffered    []HookProduceRecordBuffered
				partitioned []HookProduceRecordPartitioned
				unbuffered  []HookProduceRecordUnbuffered
			}{}
		}
	}

	cl.cfg.hooks.each(func(h Hook) {
		if h, ok := h.(HookProduceRecordBuffered); ok {
			inithooks()
			p.hooks.buffered = append(p.hooks.buffered, h)
		}
		if h, ok := h.(HookProduceRecordPartitioned); ok {
			inithooks()
			p.hooks.partitioned = append(p.hooks.partitioned, h)
		}
		if h, ok := h.(HookProduceRecordUnbuffered); ok {
			inithooks()
			p.hooks.unbuffered = append(p.hooks.unbuffered, h)
		}
	})
}

func (p *producer) purgeTopics(topics []string) {
	p.topicsMu.Lock()
	defer p.topicsMu.Unlock()

	// We sweep unknown-topic waiters and store the cleaned topics map
	// while unknownTopicsMu is held. The store must not happen after the
	// mu is released: partitionsForTopicProduce re-checks the topic's
	// presence in p.topics under this mu before (re)creating an
	// unknown-topic waiter, so holding the mu across both steps means a
	// concurrent produce either sees the topic still present - and its
	// just-added waiter is then swept by us - or sees it gone and
	// re-registers the topic properly. If we instead released the mu
	// between the sweep and the store (old behavior), a produce could
	// land in that window: it saw the topic in p.topics, re-created a
	// waiter, and we then removed the topic from the map - orphaning the
	// waiter, which no metadata update would ever notify (the request set
	// is built from p.topics), silently hanging the record forever. This
	// mirrors storePartitionsUpdate's store-before-unlock requirement.
	p.unknownTopicsMu.Lock()
	for _, topic := range topics {
		if unknown, exists := p.unknownTopics[topic]; exists {
			delete(p.unknownTopics, topic)
			close(unknown.wait)
			p.promiseBatch(batchPromise{
				recs: unknown.buffered,
				err:  errPurged,
			})
		}
	}
	toStore := p.topics.clone()
	var purged []*topicPartitionsData
	for _, topic := range topics {
		d := toStore.loadTopic(topic)
		if d == nil {
			continue
		}
		delete(toStore, topic)
		purged = append(purged, d)
	}
	p.topics.storeData(toStore)
	p.unknownTopicsMu.Unlock()

	for _, d := range purged {
		for _, p := range d.partitions {
			p.records.abandon(errPurged)
		}
	}
}

func (p *producer) isAborting() bool { return p.aborting.Load() > 0 }

// noteRecreatedInTxn records that the current transaction produced to a
// topic that was then recreated. A partition counts if it was added to the
// transaction or has a request in flight: the buffer is abandoned, so the
// response can no longer mark it added.
func (p *producer) noteRecreatedInTxn(topic string, partitions []*topicPartition) {
	for _, tp := range partitions {
		recBuf := tp.records
		recBuf.mu.Lock()
		inflight := recBuf.inflight > 0
		recBuf.mu.Unlock()
		if !inflight && !recBuf.addedToTxn.Load() {
			continue
		}
		p.recreatedInTxnMu.Lock()
		if p.recreatedInTxn == nil {
			p.recreatedInTxn = make(map[string]struct{})
		}
		p.recreatedInTxn[topic] = struct{}{}
		p.recreatedInTxnMu.Unlock()
		return
	}
}

func (p *producer) topicsRecreatedInTxn() []string {
	p.recreatedInTxnMu.Lock()
	defer p.recreatedInTxnMu.Unlock()
	return slices.Sorted(maps.Keys(p.recreatedInTxn))
}

func (p *producer) clearRecreatedInTxn() {
	p.recreatedInTxnMu.Lock()
	p.recreatedInTxn = nil
	p.recreatedInTxnMu.Unlock()
}

func noPromise(*Record, error) {}

// ProduceResult is the result of producing a record in a synchronous manner.
type ProduceResult struct {
	// Record is the produced record. It is always non-nil.
	//
	// If this record was produced successfully, its attrs / offset / id /
	// epoch / etc. fields are filled in on return if possible (i.e. when
	// producing with acks required).
	Record *Record

	// Err is a potential produce error. If this is non-nil, the record was
	// not produced successfully.
	Err error
}

// ProduceResults is a collection of produce results.
type ProduceResults []ProduceResult

// FirstErr returns the first erroring result, if any.
func (rs ProduceResults) FirstErr() error {
	for _, r := range rs {
		if r.Err != nil {
			return r.Err
		}
	}
	return nil
}

// First returns the first record and error in the produce results.
//
// This function is useful if you only passed one record to ProduceSync.
func (rs ProduceResults) First() (*Record, error) {
	return rs[0].Record, rs[0].Err
}

// ProduceSync is a synchronous produce. See the [Client.Produce] documentation
// for an in depth description of how producing works.
//
// This function produces all records and waits for them all to be produced
// before returning. If the client has a non-zero linger configured, after all
// records are enqueued, this function stops lingering and triggers an immediate
// drain on all partitions that records were produced to. This avoids
// unnecessarily waiting for linger timers when the caller is synchronously
// waiting for results. Partitions that are lingering due to concurrent
// [Client.Produce] calls are not affected.
func (cl *Client) ProduceSync(ctx context.Context, rs ...*Record) ProduceResults {
	var (
		wg      sync.WaitGroup
		results = make(ProduceResults, 0, len(rs))
		promise = func(r *Record, err error) {
			results = append(results, ProduceResult{r, err})
			wg.Done()
		}
	)

	wg.Add(len(rs))

	// After producing every record, we unlinger each recBuf that produce
	// returned. produce returns nil for a record that waits for its topic,
	// because the metadata goroutine buffers that record later.
	var (
		buf      [16]*recBuf // avoids a heap allocation in the common case
		unlinger = buf[:0]
	)
	for _, r := range rs {
		rb := cl.produce(ctx, r, promise, true)
		if rb != nil && cl.cfg.linger > 0 && !slices.Contains(unlinger, rb) {
			unlinger = append(unlinger, rb)
		}
	}

	for _, rb := range unlinger {
		rb.unlingerAndManuallyDrain()
	}

	wg.Wait()

	return results
}

// FirstErrPromise is a helper type to capture only the first failing error
// when producing a batch of records with this type's Promise function.
//
// This is useful for when you only care about any record failing, and can use
// that as a signal (i.e., to abort a batch). The AbortingFirstErrPromise
// function can be used to abort all records as soon as the first error is
// encountered. If you do not need to abort, you can use this type with no
// constructor.
//
// This is similar to using ProduceResult's FirstErr function.
type FirstErrPromise struct {
	wg   sync.WaitGroup
	once atomic.Bool
	err  error
	cl   *Client
}

// AbortingFirstErrPromise returns a FirstErrPromise that will call the
// client's AbortBufferedRecords function if an error is encountered.
//
// This can be used to quickly exit when any error is encountered, rather than
// waiting while flushing only to discover things errored.
func AbortingFirstErrPromise(cl *Client) *FirstErrPromise {
	return &FirstErrPromise{
		cl: cl,
	}
}

// Promise is a promise for producing that will store the first error
// encountered.
func (f *FirstErrPromise) promise(_ *Record, err error) {
	defer f.wg.Done()
	if err != nil && !f.once.Swap(true) {
		f.err = err
		if f.cl != nil {
			f.wg.Add(1)
			go func() {
				defer f.wg.Done()
				f.cl.AbortBufferedRecords(context.Background())
			}()
		}
	}
}

// Promise returns a promise for producing that will store the first error
// encountered.
//
// The returned promise must eventually be called, because a FirstErrPromise
// does not return from 'Err' until all promises are completed.
func (f *FirstErrPromise) Promise() func(*Record, error) {
	f.wg.Add(1)
	return f.promise
}

// Err waits for all promises to complete and then returns any stored error.
func (f *FirstErrPromise) Err() error {
	f.wg.Wait()
	return f.err
}

// TryProduce is similar to Produce, but rather than blocking if the client
// currently has MaxBufferedRecords or MaxBufferedBytes buffered, this fails
// immediately with ErrMaxBuffered. See the Produce documentation for more
// details.
func (cl *Client) TryProduce(
	ctx context.Context,
	r *Record,
	promise func(*Record, error),
) {
	cl.produce(ctx, r, promise, false)
}

// Produce sends a Kafka record to the topic in the record's Topic field,
// calling an optional `promise` with the record and a potential error when
// Kafka replies. For a synchronous produce, see ProduceSync. Records are
// produced in order per partition if the record is produced successfully.
// Successfully produced records will have their attributes, offset, and
// partition set before the promise is called. All promises are called
// serially, so they should be relatively fast and must not block: a promise
// that blocks on the client itself -- for example, a blocking Produce while
// the client is at its max-buffered limits, or a Flush -- waits on progress
// that only later promises can deliver and can deadlock the client. To
// produce from within a promise, spawn a goroutine (as
// AbortingFirstErrPromise does for aborting): a goroutine'd produce that
// blocks simply waits for the promise worker to make space. A direct
// TryProduce inside a promise is safe only while promise delivery is keeping
// up; if the record fails before buffering while the client is saturated
// with an extreme backlog of failing records, delivering that failure blocks
// the promise worker on itself. If a record's timestamp is unset, this sets
// the timestamp to time.Now. A record must not be produced again until its
// promise is called.
//
// If the topic field is empty, the client will use the DefaultProduceTopic; if
// that is also empty, the record is failed immediately. If the record is too
// large to fit in a batch on its own in a produce request, the record will be
// failed immediately with kerr.MessageTooLarge. If ctx is already canceled or
// expired, the record is failed immediately with the context's error.
//
// If the client is configured to automatically flush and the client currently has
// the configured maximum amount of records buffered, Produce will block. The
// context can be used to cancel waiting while records flush to make space. In
// contrast, if manual flushing is configured, the record will be failed
// immediately with ErrMaxBuffered (this same behavior can be had with
// TryProduce).
//
// Once a record is buffered into a batch, it can be canceled in three ways:
// canceling the context, the record timing out, or hitting the maximum
// retries. If any of these conditions are hit and it is currently safe to fail
// records, all buffered records for the relevant partition are failed. Only
// the first record's context in a batch is considered when determining whether
// the batch should be canceled. A record is not safe to fail if the client
// is idempotently producing and a request has been sent; in this case, the
// client cannot know if the broker actually processed the request (if so, then
// removing the records from the client will create errors the next time you
// produce).
//
// If the client is transactional and a transaction has not been begun, the
// promise is immediately called with an error corresponding to not being in a
// transaction.
func (cl *Client) Produce(
	ctx context.Context,
	r *Record,
	promise func(*Record, error),
) {
	cl.produce(ctx, r, promise, true)
}

// ProduceBatch produces rs to one partition in one record batch, so that
// Kafka writes all of the records or none of them. The promise is called once,
// with rs and the batch's error. On success, every record has its partition
// and offset set. See [Client.Produce] for more on how producing works.
//
// A record must not appear in rs twice. Until the promise is called, rs must
// not change, and no record in rs may be produced again.
//
// Records that the partitioner must send to a fixed partition, such as records
// with keys under the default partitioner, or every record if you use
// [ManualPartitioner], must all map to the same partition, and the other
// records go to that partition. If no record needs a fixed partition, the
// partitioner chooses the partition for the first record, and the other
// records go there as well. If the records are for different topics, map to
// different partitions, or do not fit in one batch of [ProducerBatchMaxBytes],
// nothing is produced and the promise is called with an error.
//
// All of rs counts against [MaxBufferedRecords] and [MaxBufferedBytes]
// together, and ProduceBatch blocks until all of rs fits. If rs has more
// records than MaxBufferedRecords or more bytes than MaxBufferedBytes, or if
// you use [ManualFlushing] and rs does not fit now, the promise is called
// immediately with [ErrMaxBuffered]. While the client stays at its buffer
// limits, ProduceBatch can wait until ctx ends, because records from other
// calls can take the space that finished records free.
//
// Records from other calls can be in the batch of rs or in an earlier batch
// for the same partition, so rs can fail because the context of a record from
// another call ended.
//
// If the broker rejects the batch and names records of rs as the cause, the
// error's message names those records by their position in rs, and the error
// implements Unwrap() []error, returning the error of each record in rs, in
// order.
//
// If rs is empty, ProduceBatch calls the promise with a nil error before
// returning.
func (cl *Client) ProduceBatch(ctx context.Context, rs []*Record, promise func([]*Record, error)) {
	if ctx == nil {
		ctx = context.Background()
	}
	if promise == nil {
		promise = func([]*Record, error) {}
	}
	if len(rs) == 0 {
		promise(rs, nil)
		return
	}

	var (
		p    = &cl.producer
		g    = &produceGroup{rs: rs, promise: promise, errs: make([]error, len(rs))}
		gctx = &groupCtx{ctx, g}

		size int64
		err  error
	)
	g.prs = make([]promisedRec, len(rs))
	finish := g.finish // one closure for every record
	for i, r := range rs {
		cl.prepRecord(ctx, r)
		g.prs[i] = promisedRec{gctx, finish, r}

		userSize := r.userSize()
		size += userSize
		if err != nil {
			continue
		}
		if err = cl.produceRecordErr(r, userSize); err == nil && r.Topic != rs[0].Topic {
			err = fmt.Errorf("topic %q is not the first record's topic %q", r.Topic, rs[0].Topic)
		}
		if err != nil {
			err = fmt.Errorf("record %d: %w", i, err)
		}
	}
	n := int64(len(rs))
	switch {
	case err != nil:
	case n > cl.cfg.maxBufferedRecords:
		err = fmt.Errorf("%w: %d records is more than MaxBufferedRecords %d", ErrMaxBuffered, n, cl.cfg.maxBufferedRecords)
	case cl.cfg.maxBufferedBytes > 0 && size > cl.cfg.maxBufferedBytes:
		err = fmt.Errorf("%w: %d bytes is more than MaxBufferedBytes %d", ErrMaxBuffered, size, cl.cfg.maxBufferedBytes)
	default:
		if err = ctx.Err(); err == nil {
			err = cl.reserveBuffer(ctx, n, size, true)
		}
	}
	if err != nil {
		p.promiseBeforeBuf(g.prs, err)
		return
	}

	if cl.cfg.txnID != nil && !p.producedInTxn.Load() {
		p.producedInTxn.Store(true)
	}
	if parts, partsData := cl.partitionsForTopicProduce(g.prs[0], g.prs[1:]); parts != nil {
		cl.partitionGroup(parts, partsData, g)
	}
}

// The records of one ProduceBatch.
type produceGroup struct {
	// The caller's slice, which we only pass to the promise. We read prs
	// instead, so that a caller that changes rs early cannot break the
	// client.
	rs          []*Record
	prs         []promisedRec // rs as promisedRecs, each with finish as its promise
	promise     func([]*Record, error)
	errs        []error // the error of each record, in the order of rs
	done        int     // how many records finish has seen
	partitioned bool    // storePartitionsUpdate partitions the records only if this is false
}

// The context ProduceBatch buffers each of its records with. When the topic
// loads, storePartitionsUpdate finds the group through this context, and
// partitions all of the records together.
type groupCtx struct {
	context.Context
	g *produceGroup
}

// The promise of each record of a ProduceBatch. Promises run on one goroutine
// at a time, and the records of a ProduceBatch finish together, in order.
func (g *produceGroup) finish(_ *Record, err error) {
	g.errs[g.done] = err
	g.done++
	if g.done < len(g.errs) {
		return
	}
	// The records succeed or fail together. If the broker named the
	// records that caused a rejection, their errors differ.
	if g.errs[0] != nil {
		for _, err := range g.errs {
			if rej, ok := errors.AsType[*ErrRecordRejected](err); ok && rej.RecordMessage != "" {
				g.promise(g.rs, batchErrs(g.errs))
				return
			}
		}
	}
	g.promise(g.rs, g.errs[0])
}

func (cl *Client) produce(
	ctx context.Context,
	r *Record,
	promise func(*Record, error),
	block bool,
) *recBuf {
	if ctx == nil {
		ctx = context.Background()
	}
	if promise == nil {
		promise = noPromise
	}
	cl.prepRecord(ctx, r)

	// We can now fail the rec after the buffered hook.
	p := &cl.producer
	userSize := r.userSize()
	err := cl.produceRecordErr(r, userSize)
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = cl.reserveBuffer(ctx, 1, userSize, block)
	}
	if err != nil {
		p.promiseBeforeBuf([]promisedRec{{ctx, promise, r}}, err)
		return nil
	}

	// Set at buffer time, before any produce reaches the broker, so this can
	// over-set: a record counted here may still be failed locally (client
	// close, unknown-topic timeout) before it is ever sent. The only
	// consequence is an unnecessary EndTxn abort, which is always legal under
	// KIP-890p2 -- an empty abort succeeds, bumps the epoch, and has nothing to
	// commit. See the producedInTxn field doc and EndTransaction.
	if cl.cfg.txnID != nil && !p.producedInTxn.Load() {
		p.producedInTxn.Store(true)
	}

	return cl.loadPartsAndPartition(promisedRec{ctx, promise, r})
}

func (cl *Client) prepRecord(ctx context.Context, r *Record) {
	if r.Context == nil || r.contextFromProduce {
		r.Context, r.contextFromProduce = ctx, true
	}
	if r.Topic == "" || cl.cfg.defaultProduceTopicAlways {
		r.Topic = cl.cfg.defaultProduceTopic
	}
	// We stamp the record before taking any lock: reading the clock can
	// be slow on machines without vDSO, and the partition lock
	// serializes every goroutine producing to a topic. We truncate to
	// milliseconds to avoid some accumulated rounding error problems
	// (see IBM/sarama#1455).
	if r.Timestamp.IsZero() {
		r.Timestamp = time.Now()
	}
	r.Timestamp = r.Timestamp.Truncate(time.Millisecond)

	p := &cl.producer
	if p.hooks != nil && len(p.hooks.buffered) > 0 {
		for _, h := range p.hooks.buffered {
			h.OnProduceRecordBuffered(r)
		}
	}
}

// Returns why a record cannot be produced now, if it cannot.
func (cl *Client) produceRecordErr(r *Record, userSize int64) error {
	switch {
	case r.Topic == "":
		return errNoTopic
	case len(r.Topic) > maxTopicLen:
		return fmt.Errorf("invalid long topic name of (len %d) greater than max allowed %d", len(r.Topic), maxTopicLen)
	case cl.cfg.txnID != nil && !cl.producer.producingTxn.Load():
		return errNotInTransaction
	case userSize > int64(cl.cfg.maxBrokerWriteBytes) || cl.cfg.maxBufferedBytes > 0 && userSize > cl.cfg.maxBufferedBytes:
		// A record larger than any request we write can never be sent,
		// and a record past math.MaxInt32 bytes would wrap the int32
		// length we encode it with.
		return fmt.Errorf("%w (uncompressed_bytes=%d)", kerr.MessageTooLarge, userSize)
	}
	return nil
}

// Counts n records of size bytes in total as buffered. If they do not fit
// under MaxBufferedRecords and MaxBufferedBytes, this returns ErrMaxBuffered
// if block is false or the client uses ManualFlushing, and otherwise waits
// until they fit, ctx ends, or the client closes.
func (cl *Client) reserveBuffer(ctx context.Context, n, size int64, block bool) error {
	p := &cl.producer

	// We have to grab the produce lock to check if these records will
	// exceed configured limits. We try to keep the logic tight since this
	// is effectively a global lock around producing.
	p.mu.Lock()
	overMaxRecs := p.bufferedRecords+n > cl.cfg.maxBufferedRecords
	overMaxBytes := cl.cfg.maxBufferedBytes > 0 && p.bufferedBytes+size > cl.cfg.maxBufferedBytes
	if overMaxRecs || overMaxBytes {
		if !block || cl.cfg.manualFlushing {
			p.mu.Unlock()
			return ErrMaxBuffered
		}

		// Before we potentially unlinger, add that we are blocked to
		// ensure we do NOT start a linger anymore. We THEN wakeup
		// anything that is actively lingering. Note that blocked is
		// also used when finishing promises to see if we need to be
		// notified.
		p.blocked.Add(int32(n))
		p.blockedBytes += size
		p.mu.Unlock()

		cl.cfg.logger.Log(LogLevelDebug, "blocking Produce because we are either over max buffered records or max buffered bytes",
			"over_max_records", overMaxRecs,
			"over_max_bytes", overMaxBytes,
		)

		cl.unlingerDueToMaxRecsBuffered()

		// We keep the lock when we exit. If we are flushing, we want
		// these blocked records to be produced before we return from
		// flushing. These blocked records will be accounted for in the
		// bufferedRecords addition below, after being removed from
		// blocked in the goroutine.
		wait := make(chan struct{})
		var quit bool
		go func() {
			defer close(wait)
			p.mu.Lock()
			for !quit && (p.bufferedRecords+n > cl.cfg.maxBufferedRecords ||
				(cl.cfg.maxBufferedBytes > 0 && p.bufferedBytes+size > cl.cfg.maxBufferedBytes)) {
				p.c.Wait()
			}
			p.blocked.Add(-int32(n))
			p.blockedBytes -= size
		}()

		drainBuffered := func() {
			// The expected case here is that a context was
			// canceled while we waiting for space, so we are
			// exiting and need to kill the goro above.
			//
			// However, it is possible that the goro above has
			// already exited AND the context was canceled, and
			// `select` chose the context-canceled case.
			//
			// So, to avoid a deadlock, we need to wakeup the
			// goro above in another goroutine.
			go func() {
				p.mu.Lock()
				quit = true
				p.mu.Unlock()
				p.c.Broadcast()
			}()
			<-wait // we wait for the goroutine to exit, then unlock again (since the goroutine leaves the mutex locked)
			p.mu.Unlock()
			// The goroutine above decremented p.blocked, but this is the
			// cancel path: the records are failed, not buffered, so there
			// is no compensating bufferedRecords addition (the success path
			// below has one, keeping the sum unchanged). The
			// bufferedRecords + blocked sum that Flush waits on therefore
			// just dropped, and the only broadcast on this path - the one
			// that woke the goroutine above - fired BEFORE its decrement,
			// so a Flush that re-checked its predicate in between observed
			// the stale pre-decrement sum and went back to waiting.
			// Broadcast now, after the decrement is visible, so a Flush
			// whose sum reached zero is woken; without this it can hang
			// forever.
			p.c.Broadcast()
		}

		select {
		case <-wait:
			cl.cfg.logger.Log(LogLevelDebug, "Produce block awoken, we now have space to produce, continuing to partition and produce")
		case <-cl.ctx.Done():
			drainBuffered()
			cl.cfg.logger.Log(LogLevelDebug, "client ctx canceled while blocked in Produce, returning")
			return ErrClientClosed
		case <-ctx.Done():
			drainBuffered()
			cl.cfg.logger.Log(LogLevelDebug, "produce ctx canceled while blocked in Produce, returning")
			return ctx.Err()
		}
	}
	p.bufferedRecords += n
	p.bufferedBytes += size
	p.mu.Unlock()
	return nil
}

type recErr struct {
	idx int32
	err error
}

type batchPromise struct {
	baseOffset int64
	pid        int64
	epoch      int16
	attrs      RecordAttrs
	beforeBuf  bool
	recs       []promisedRec
	err        error
	recErrs    []recErr // sorted by idx, at most one per record; these replace err for the records they name
}

// promiseBatch finishes a batch of records. This never parks on the ring's
// maxLen: every caller either carries records already admitted under the
// max-buffered accounting (sink responses, fail/purge paths) or holds a
// client lock (purgeTopics under topicsMu and unknownTopicsMu,
// failBufferedRecords and storePartitionsUpdate under unknownTopicsMu, recBuf
// failure paths under recBuf.mu). A parked lock-holder can deadlock: the
// promise worker is the only goroutine that frees ring space, and a user
// promise may re-enter the client (TryProduce) and need the very lock the
// parked pusher holds, so the worker would wait on the lock while the lock
// holder waits on the worker.
func (p *producer) promiseBatch(b batchPromise) {
	if first, _ := p.batchPromises.pushForce(b); first {
		go p.finishPromises(b)
	}
}

func (p *producer) promiseRecord(pr promisedRec, err error) {
	p.promiseBatch(batchPromise{recs: []promisedRec{pr}, err: err})
}

// promiseBeforeBuf finishes records that failed before they were ever
// buffered (and before they counted toward bufferedRecords). Only this entry
// applies the ring's maxLen backpressure: pre-buffer failures are the one
// promise source not bounded by the max-buffered admission, so a spin loop
// of failing produces - blocking Produce or TryProduce alike - could
// otherwise grow the ring without bound (#1194). Parking here is the
// deliberate trade: every accepted record costs memory until its promise
// runs and the promise is the only completion channel, so a caller outpacing
// the promise worker must be blocked, not absorbed. The one caller that can
// never park is the promise worker itself (a promise calling TryProduce with
// a record that fails pre-buffer); produce-from-promise is documented to
// spawn a goroutine, whose park is safe: the worker keeps draining and the
// goroutine proceeds when space frees.
func (p *producer) promiseBeforeBuf(recs []promisedRec, err error) {
	b := batchPromise{recs: recs, beforeBuf: true, err: err}
	if first, _ := p.batchPromises.push(b); first {
		go p.finishPromises(b)
	}
}

func (p *producer) finishPromises(b batchPromise) {
	growStack()
	cl := p.cl
	var more bool
	var broadcast bool
start:
	for i, pr := range b.recs {
		pr.LeaderEpoch = -1
		err := b.err
		if err != nil {
			if len(b.recErrs) > 0 && b.recErrs[0].idx == int32(i) {
				err = b.recErrs[0].err
				b.recErrs = b.recErrs[1:]
			}
			// Failed records carry unknown-sentinels, not the
			// batchPromise zero values: without this, a failed
			// record's offset was its index within the failed
			// batch and its producer id/epoch were 0 -
			// plausible-looking garbage.
			pr.Offset = -1
			pr.ProducerID = -1
			pr.ProducerEpoch = -1
		} else {
			if b.baseOffset == -1 {
				// if the base offset is invalid/unknown (-1), all record offsets should
				// be treated as unknown
				pr.Offset = -1
			} else {
				pr.Offset = b.baseOffset + int64(i)
			}
			pr.ProducerID = b.pid
			pr.ProducerEpoch = b.epoch
			pr.Attrs = b.attrs
		}
		recBroadcast := cl.finishRecordPromise(pr, err, b.beforeBuf)
		broadcast = broadcast || recBroadcast
	}
	clear(b.recs) // drop references so the pooled slice does not retain them
	if cap(b.recs) > 4 {
		cl.prsPool.put(b.recs)
	}

	// We broadcast per batch, not per record (waking blocked producers on
	// every record forces tiny one-record batches) - but
	// also not once per ring drain: while pre-buffer failure promises keep
	// arriving from other goroutines, this loop never observes an empty
	// ring and never exits, and a deferred-to-exit broadcast would starve
	// a Flush whose condition (bufferedRecords == 0) became true mid-drain
	// and blocked Produce calls whose space opened.
	if broadcast {
		if p.onBatchPromiseBroadcast != nil {
			// The current (just-processed) element is still in the ring
			// here, since dropPeek runs below; l > 1 thus means more
			// elements are queued behind it and the broadcast is firing
			// mid-drain rather than at ring exit.
			p.batchPromises.mu.Lock()
			moreQueued := p.batchPromises.l > 1
			p.batchPromises.mu.Unlock()
			p.onBatchPromiseBroadcast(moreQueued)
		}
		p.c.Broadcast()
		broadcast = false
	}

	b, more, _ = p.batchPromises.dropPeek()
	if more {
		goto start
	}
}

func (cl *Client) finishRecordPromise(pr promisedRec, err error, beforeBuffering bool) (broadcast bool) {
	p := &cl.producer

	if p.hooks != nil && len(p.hooks.unbuffered) > 0 {
		for _, h := range p.hooks.unbuffered {
			h.OnProduceRecordUnbuffered(pr.Record, err)
		}
	}

	// Capture user size before potential modification by the promise.
	//
	// We call the promise before finishing the flush notification,
	// allowing users of Flush to know all buf recs are done by the
	// time we notify flush below.
	userSize := pr.userSize()
	pr.promise(pr.Record, err)

	// If this record was never buffered, it's size was never accounted
	// for on any p field: return early.
	if beforeBuffering {
		return broadcast
	}

	// Keep the lock as tight as possible: the broadcast can come after.
	p.mu.Lock()
	p.bufferedBytes -= userSize
	p.bufferedRecords--
	broadcast = p.blocked.Load() > 0 || p.bufferedRecords == 0 && p.flushing.Load() > 0
	p.mu.Unlock()

	return broadcast
}

// loadPartsAndPartition loads the partitions for a topic and partitions the
// record.
// If the topic does not currently exist, the record is buffered in
// unknownTopics for a metadata update to deal with.
func (cl *Client) loadPartsAndPartition(pr promisedRec) *recBuf {
	parts, partsData := cl.partitionsForTopicProduce(pr, nil)
	if parts == nil { // saved in unknownTopics
		return nil
	}
	return cl.doPartition(parts, partsData, pr)
}

// doPartition returns the buffer that the record went to, if it reached one.
func (cl *Client) doPartition(parts *topicPartitions, partsData *topicPartitionsData, pr promisedRec) *recBuf {
	if partsData.loadErr != nil && !kerr.IsRetriable(partsData.loadErr) {
		cl.producer.promiseRecord(pr, partsData.loadErr)
		return nil
	}

	parts.partsMu.Lock()
	if parts.partitioner == nil {
		parts.partitioner = cl.cfg.partitioner.ForTopic(pr.Topic)
	}

	mapping := partsData.partitions
	if !parts.partitioner.RequiresConsistency(pr.Record) {
		mapping = cl.writableMapping(parts, partsData)
	}
	if len(mapping) == 0 {
		parts.partsMu.Unlock()
		cl.producer.promiseRecord(pr, errors.New("unable to partition record due to no usable partitions"))
		return nil
	}

	pick := parts.pick(pr.Record, mapping)
	if pick < 0 || pick >= len(mapping) {
		parts.partsMu.Unlock()
		cl.producer.promiseRecord(pr, fmt.Errorf("invalid record partitioning choice of %d from %d available", pick, len(mapping)))
		return nil
	}

	partition := mapping[pick]

	// partsMu guards the partitioner's state. Only a partitioner with
	// OnNewBatch is called again after bufferRecord, so for any other
	// partitioner we unlock before buffering: holding partsMu while
	// buffering would serialize every goroutine producing to this topic.
	onNewBatch, _ := parts.partitioner.(TopicPartitionerOnNewBatch)
	if onNewBatch == nil {
		parts.partsMu.Unlock()
		partition.records.bufferRecord(pr, false)
		return partition.records
	}
	defer parts.partsMu.Unlock()
	processed := partition.records.bufferRecord(pr, true) // KIP-480
	if !processed {
		onNewBatch.OnNewBatch()

		pick = parts.pick(pr.Record, mapping)
		if pick < 0 || pick >= len(mapping) {
			cl.producer.promiseRecord(pr, fmt.Errorf("invalid record partitioning choice of %d from %d available", pick, len(mapping)))
			return nil
		}
		partition = mapping[pick]
		partition.records.bufferRecord(pr, false) // KIP-480
	}
	return partition.records
}

// Returns the partitions a record that does not need a fixed partition can go
// to. This must be called with parts.partsMu locked.
func (cl *Client) writableMapping(parts *topicPartitions, partsData *topicPartitionsData) []*topicPartition {
	mapping := partsData.writablePartitions
	if len(mapping) == 0 && len(partsData.partitions) > 0 {
		// Every partition has a retryable load error, e.g. a rolling
		// restart of an RF=1 broker briefly left all partitions
		// leaderless. Rather than failing the record up front, fall
		// back to the full set: the record buffers and goes through
		// the normal metadata-refresh retry path, the same as records
		// on consistency-requiring partitioners. If the outage outlasts
		// the delivery timeout or retry limits, the record fails
		// with that limit's error and the partition's actual load
		// error. The Java client falls back identically when no
		// partition is available.
		return partsData.partitions
	}
	if cl.cfg.rackAwarePartitioning && cl.cfg.rack != "" {
		// KIP-1123: prefer partitions whose leader is in our rack. We
		// filter once per metadata update, which always stores a new
		// partsData. If no leader is in our rack we use every writable
		// partition, as the Java client does.
		if parts.rackData != partsData {
			racks := cl.brokerRacks()
			parts.rackData, parts.rackParts = partsData, nil
			for _, p := range mapping {
				if racks[p.leader] == cl.cfg.rack {
					parts.rackParts = append(parts.rackParts, p)
				}
			}
		}
		if len(parts.rackParts) > 0 {
			mapping = parts.rackParts
		}
	}
	return mapping
}

// Returns the index in mapping that the partitioner chooses for r. This must
// be called with partsMu locked.
func (parts *topicPartitions) pick(r *Record, mapping []*topicPartition) int {
	tlp, ok := parts.partitioner.(TopicBackupPartitioner)
	if !ok {
		return parts.partitioner.Partition(r, len(mapping))
	}
	if parts.lb == nil {
		parts.lb = new(leastBackupInput)
	}
	parts.lb.mapping = mapping
	return tlp.PartitionByBackup(r, len(mapping), parts.lb)
}

// Chooses one partition for all records of a ProduceBatch and buffers them
// there in one batch, or fails them all.
func (cl *Client) partitionGroup(parts *topicPartitions, partsData *topicPartitionsData, g *produceGroup) {
	fail := func(err error) { cl.producer.promiseBatch(batchPromise{recs: g.prs, err: err}) }
	if partsData.loadErr != nil && !kerr.IsRetriable(partsData.loadErr) {
		fail(partsData.loadErr)
		return
	}

	parts.partsMu.Lock()
	if parts.partitioner == nil {
		parts.partitioner = cl.cfg.partitioner.ForTopic(g.prs[0].Topic)
	}
	// bufferGroup always starts a new batch, and a partitioner with
	// OnNewBatch chooses its partition again for each new batch (KIP-480).
	if onNewBatch, ok := parts.partitioner.(TopicPartitionerOnNewBatch); ok {
		onNewBatch.OnNewBatch()
	}
	var (
		partition *topicPartition // the partition of the first record that needs a fixed partition
		first     int             // the index of the record that set partition
	)
	for i, pr := range g.prs {
		if !parts.partitioner.RequiresConsistency(pr.Record) {
			continue
		}
		pick := parts.pick(pr.Record, partsData.partitions)
		if pick < 0 || pick >= len(partsData.partitions) {
			parts.partsMu.Unlock()
			fail(fmt.Errorf("record %d: invalid record partitioning choice of %d from %d available", i, pick, len(partsData.partitions)))
			return
		}
		switch p := partsData.partitions[pick]; {
		case partition == nil:
			partition, first = p, i
		case p != partition:
			parts.partsMu.Unlock()
			fail(fmt.Errorf("records %d and %d map to partitions %d and %d, but a ProduceBatch produces to one partition", first, i, partition.records.partition, p.records.partition))
			return
		}
	}
	// Without a fixed partition, the partitioner chooses once per
	// ProduceBatch. Choosing for every record would move
	// RoundRobinPartitioner len(rs) partitions per ProduceBatch.
	if partition == nil {
		mapping := cl.writableMapping(parts, partsData)
		pick := parts.pick(g.prs[0].Record, mapping)
		if pick < 0 || pick >= len(mapping) {
			parts.partsMu.Unlock()
			fail(fmt.Errorf("invalid record partitioning choice of %d from %d available", pick, len(mapping)))
			return
		}
		partition = mapping[pick]
	}
	parts.partsMu.Unlock()

	partition.records.bufferGroup(g.prs)
}

// ProducerID returns, loading if necessary, the current producer ID and epoch.
// This returns an error if the producer ID could not be loaded, if the
// producer ID has fatally errored, if the context is canceled, or while
// EndTransaction does not know whether its last commit or abort happened.
func (cl *Client) ProducerID(ctx context.Context) (int64, int16, error) {
	var (
		id    int64
		epoch int16
		err   error

		done = make(chan struct{})
	)

	go func() {
		defer close(done)
		id, epoch, err = cl.producerID(ctx2fn(ctx))
	}()

	select {
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	case <-done:
		return id, epoch, err
	}
}

type producerID struct {
	id    int64
	epoch int16
	err   error
}

// The producer ID and epoch of an EndTxn, and whether the EndTxn commits.
// EndTransaction recovers the producer ID after the EndTxn ends the
// transaction if recoverID is set: the EndTxn is an abort at a producer ID that
// needs recovery.
type sentEndTxn struct {
	id        int64
	epoch     int16
	commit    bool
	recoverID bool
}

// producerID returns, loading if necessary, the client's producer ID for idempotent
// producing only (no transactions, which are more special). After the first
// load, this clears all buffered unknown topics.
func (cl *Client) producerID(ctxFn func() context.Context) (int64, int16, error) {
	p := &cl.producer

	id := p.id.Load().(*producerID)
	// As in Java, nothing reloads the producer ID while we do not know
	// whether an EndTxn happened: the reload's InitProducerID would abort a
	// transaction whose commit the caller can still resend.
	if p.endUnconfirmed.Load() != nil {
		return id.id, id.epoch, errEndTxnUnconfirmed
	}
	if errors.Is(id.err, errReloadProducerID) {
		p.idMu.Lock()
		defer p.idMu.Unlock()

		if id = p.id.Load().(*producerID); errors.Is(id.err, errReloadProducerID) {
			if cl.cfg.disableIdempotency {
				cl.cfg.logger.Log(LogLevelInfo, "skipping producer id initialization because the client was configured to disable idempotent writes")
				id = &producerID{
					id:    -1,
					epoch: -1,
					err:   nil,
				}
				p.id.Store(id)
			} else if cl.cfg.txnID == nil && id.id >= 0 && id.epoch < math.MaxInt16-1 {
				// For the idempotent producer, as specified in KIP-360,
				// if we had an ID, we can bump the epoch locally.
				// If we are at the max epoch, we will ask for a new ID.
				cl.cfg.logger.Log(LogLevelInfo, "locally bumping idempotent producer epoch to recover from a prior produce error",
					"id", id.id, "old_epoch", id.epoch, "new_epoch", id.epoch+1,
				)
				cl.resetAllProducerSequences()
				id = &producerID{
					id:    id.id,
					epoch: id.epoch + 1,
					err:   nil,
				}
				p.id.Store(id)
			} else {
				newID, keep := cl.doInitProducerID(ctxFn, id.id, id.epoch)
				if keep {
					id = newID
					// Whenever we have a new producer ID, we need
					// our sequence numbers to be 0. On the first
					// record produced, this will be true, but if
					// we were signaled to reset the producer ID,
					// then we definitely still need to reset here.
					cl.resetAllProducerSequences()
					p.id.Store(id)
				} else {
					// If we are not keeping the producer ID,
					// we will return our old ID but with a
					// static error that we can check or bubble
					// up where needed.
					id = &producerID{
						id:    id.id,
						epoch: id.epoch,
						err:   &errProducerIDLoadFail{newID.err},
					}
				}
			}
		}
	}

	return id.id, id.epoch, id.err
}

// As seen in KAFKA-12152, if we bump an epoch, we have to reset sequence nums
// for every partition. Otherwise, we will use a new id/epoch for a partition
// and trigger OOOSN errors.
//
// Pre 2.5, this function is only be called if it is acceptable to continue
// on data loss (idempotent producer with no StopOnDataLoss option).
//
// 2.5+, it is safe to call this if the producer ID can be reset (KIP-360),
// in EndTransaction.
func (cl *Client) resetAllProducerSequences() {
	cl.producer.unknownTopicsMu.Lock()
	defer cl.producer.unknownTopicsMu.Unlock()
	for _, tp := range cl.producer.topics.load() {
		for _, p := range tp.load().partitions {
			p.records.mu.Lock()
			p.records.needSeqReset = true
			p.records.mu.Unlock()
		}
	}
}

func (cl *Client) failProducerID(id int64, epoch int16, err error) {
	p := &cl.producer

	// We do not lock the idMu when failing a producer ID, for two reasons.
	//
	// 1) With how we store below, we do not need to. We only fail if the
	// ID we are failing has not changed and if the ID we are failing has
	// not failed already. Failing outside the lock is the same as failing
	// within the lock.
	//
	// 2) Locking would cause a deadlock, because producerID locks
	// idMu=>recBuf.Mu, whereas we failing while locked within a recBuf in
	// sink.go.
	new := &producerID{
		id:    id,
		epoch: epoch,
		err:   err,
	}
	for {
		current := p.id.Load().(*producerID)
		if current.id != id || current.epoch != epoch {
			cl.cfg.logger.Log(LogLevelInfo, "ignoring a fail producer id request due to current id being different",
				"current_id", current.id,
				"current_epoch", current.epoch,
				"current_err", current.err,
				"fail_id", id,
				"fail_epoch", epoch,
				"fail_err", err,
			)
			return
		}
		if current.err != nil {
			cl.cfg.logger.Log(LogLevelInfo, "ignoring a fail producer id because our producer id has already been failed",
				"current_id", current.id,
				"current_epoch", current.epoch,
				"current_err", current.err,
				"fail_err", err,
			)
			return
		}
		if p.id.CompareAndSwap(current, new) {
			cl.cfg.logger.Log(LogLevelInfo, "producer ID failed",
				"id", id, "epoch", epoch, "err", err,
			)
			return
		}
	}
}

// doInitProducerID inits the idempotent ID and potentially the transactional
// producer epoch, returning whether to keep the result.
func (cl *Client) doInitProducerID(ctxFn func() context.Context, lastID int64, lastEpoch int16) (*producerID, bool) {
	cl.cfg.logger.Log(LogLevelInfo, "initializing producer id")
	req := kmsg.NewPtrInitProducerIDRequest()
	req.TransactionalID = cl.cfg.txnID
	req.ProducerID = lastID
	req.ProducerEpoch = lastEpoch
	if cl.cfg.txnID != nil {
		req.TransactionTimeoutMillis = int32(cl.cfg.txnTimeout.Milliseconds())
	}

	ctx := ctxFn()
	var resp *kmsg.InitProducerIDResponse
	err := cl.doWithConcurrentTransactions(ctx, "InitProducerID", func() error {
		var err error
		resp, err = req.RequestWith(ctx, cl)
		if err != nil {
			return err
		}
		// We return ConcurrentTransactions so that our wrapping
		// doWithConcurrentTransactions retries in place: the
		// coordinator replies with it while still completing (or
		// fence-aborting) a previous transaction for this
		// transactional ID. Taking over a crashed incarnation's
		// ongoing transaction always receives it at least once: the
		// broker internally aborts the old
		// transaction and tells us to retry. Surfacing the error
		// instead would bubble a routine, transient condition up as a
		// BeginTransaction failure. All other response error codes
		// are classified below.
		if err := kerr.ErrorForCode(resp.ErrorCode); errors.Is(err, kerr.ConcurrentTransactions) {
			return err
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, errUnknownRequestKey) || errors.Is(err, errBrokerTooOld) {
			cl.cfg.logger.Log(LogLevelInfo, "unable to initialize a producer id because the broker is too old or the client is pinned to an old version, continuing without a producer id", "err", err)
			return &producerID{-1, -1, nil}, true
		}
		if cl.ctx.Err() != nil {
			cl.cfg.logger.Log(LogLevelInfo, "producer id initialization failure due to dying client", "err", err)
			return &producerID{lastID, lastEpoch, ErrClientClosed}, true
		}
		cl.cfg.logger.Log(LogLevelInfo, "producer id initialization failure, discarding initialization attempt", "err", err)
		return &producerID{lastID, lastEpoch, err}, false
	}

	if err = kerr.ErrorForCode(resp.ErrorCode); err != nil {
		// We could receive concurrent transactions; this is ignorable
		// and we just want to re-init.
		if kerr.IsRetriable(err) || errors.Is(err, kerr.ConcurrentTransactions) {
			cl.cfg.logger.Log(LogLevelInfo, "producer id initialization resulted in retryable error, discarding initialization attempt", "err", err)
			return &producerID{lastID, lastEpoch, err}, false
		}
		// Kafka answers a fenced InitProducerID with PRODUCER_FENCED from
		// v4, and with INVALID_PRODUCER_EPOCH only below v4. At v4+, we
		// turn INVALID_PRODUCER_EPOCH into the fatal PRODUCER_FENCED, so
		// that maybeRecoverProducerID does not retry the InitProducerID
		// on every produce (KIP-588).
		if req.Version >= 4 && errors.Is(err, kerr.InvalidProducerEpoch) {
			err = kerr.ProducerFenced
		}
		cl.cfg.logger.Log(LogLevelInfo, "producer id initialization errored", "err", err)
		return &producerID{lastID, lastEpoch, err}, true
	}

	cl.cfg.logger.Log(LogLevelInfo, "producer id initialization success", "id", resp.ProducerID, "epoch", resp.ProducerEpoch)

	// We track if this was v3. We do not need to gate this behind a mutex,
	// because the only other use is EndTransaction's read, which is
	// documented to only be called sequentially after producing.
	if cl.producer.idVersion == -1 {
		cl.producer.idVersion = req.Version
	}

	return &producerID{resp.ProducerID, resp.ProducerEpoch, nil}, true
}

// partitionsForTopicProduce returns the topic partitions for a record. If the
// topic is not loaded yet, this buffers the record and rest (the other records
// of a ProduceBatch) and returns nil, nil.
func (cl *Client) partitionsForTopicProduce(pr promisedRec, rest []promisedRec) (*topicPartitions, *topicPartitionsData) {
	p := &cl.producer
	topic := pr.Topic

	for {
		topics := p.topics.load()
		parts, exists := topics[topic]
		if exists {
			if v := parts.load(); len(v.partitions) > 0 {
				return parts, v
			}
		}

		if !exists { // topic did not exist: check again under mu and potentially create it
			p.topicsMu.Lock()
			if _, exists = p.topics.load()[topic]; !exists {
				// Before we store the new topic, we lock unknown
				// topics to prevent a concurrent metadata update
				// seeing our new topic before we are waiting from the
				// addUnknownTopicRecord fn. Otherwise, we would wait
				// and never be re-notified.
				p.unknownTopicsMu.Lock()
				p.topics.storeTopics([]string{topic})
				cl.addUnknownTopicRecord(pr)
				for _, pr := range rest {
					cl.addUnknownTopicRecord(pr)
				}
				cl.triggerUpdateMetadataNow("forced load because we are producing to a topic for the first time")
				p.unknownTopicsMu.Unlock()
				p.topicsMu.Unlock()
				return nil, nil
			}
			p.topicsMu.Unlock()
		}

		// Here, the topic existed, but maybe has not loaded partitions
		// yet. We have to lock unknown topics first to ensure ordering
		// just in case a load has not happened.
		p.unknownTopicsMu.Lock()

		// Re-resolve the topic now that we hold the mu. Both sides of
		// the entry's lifecycle change only under unknownTopicsMu:
		// storePartitionsUpdate stores loaded partitions before
		// releasing it, and purgeTopics and removeUnloadedTopics store
		// a topic's removal from p.topics before releasing it. Without
		// the re-check we could add a waiter for a topic a concurrent
		// purge already swept: the purge then removes the topic from
		// p.topics, no metadata update ever requests it (the request
		// set is built from p.topics), and the waiter - and its
		// records - silently hang forever. Re-resolving from the
		// current map (not the `parts` pointer loaded above) also
		// covers a purge+recreate swapping the topicPartitions object
		// in between.
		parts, exists = p.topics.load()[topic]
		if !exists {
			// Purged between our load and the lock; retry from the
			// top, which re-creates the topic properly.
			p.unknownTopicsMu.Unlock()
			continue
		}
		if v := parts.load(); len(v.partitions) > 0 {
			p.unknownTopicsMu.Unlock()
			return parts, v
		}
		cl.addUnknownTopicRecord(pr)
		for _, pr := range rest {
			cl.addUnknownTopicRecord(pr)
		}
		cl.triggerUpdateMetadata(false, "reload trigger due to produce topic still not known")
		p.unknownTopicsMu.Unlock()

		return nil, nil // our record is buffered waiting for metadata update; nothing to return
	}
}

// addUnknownTopicRecord adds a record to a topic whose partitions are
// currently unknown. This is always called with the unknownTopicsMu held.
func (cl *Client) addUnknownTopicRecord(pr promisedRec) {
	unknown := cl.producer.unknownTopics[pr.Topic]
	if unknown == nil {
		unknown = &unknownTopicProduces{
			buffered: make([]promisedRec, 0, 100),
			wait:     make(chan error, 5),
			fatal:    make(chan error, 1),
		}
		cl.producer.unknownTopics[pr.Topic] = unknown
	}
	unknown.buffered = append(unknown.buffered, pr)
	if len(unknown.buffered) == 1 {
		go cl.waitUnknownTopic(pr.ctx, pr.Context, pr.Topic, unknown)
	}
}

// waitUnknownTopic waits for the topic to be resolved by a metadata update
// (the wait channel is closed, or receives load errors that count toward the
// retry limits), or for the record/produce contexts, the client, the record
// timeout, an abort, or a lasting fatal metadata error (the fatal channel) to
// end the wait and fail all buffered records.
func (cl *Client) waitUnknownTopic(
	pctx context.Context, // context passed to Produce
	rctx context.Context, // context on the record itself
	topic string,
	unknown *unknownTopicProduces,
) {
	cl.cfg.logger.Log(LogLevelInfo, "producing to a new topic for the first time, fetching metadata to learn its partitions", "topic", topic)

	var (
		tries        int
		unknownTries int64
		err          error
		lastRetryErr error
		after        <-chan time.Time
		onlyFirst    bool // if err is about the first record, not the topic or the client
	)

	if timeout := cl.cfg.recordTimeout; timeout > 0 {
		timer := time.NewTimer(cl.cfg.recordTimeout)
		defer timer.Stop()
		after = timer.C
	}

	// Ordering: aborting is set first, then unknown topics are manually
	// canceled in a lock. New unknown topics after that lock will see
	// aborting here and immediately cancel themselves.
	if cl.producer.isAborting() {
		err = ErrAborting
	}

	for err == nil {
		select {
		case <-pctx.Done():
			err, onlyFirst = pctx.Err(), true
		case <-rctx.Done():
			err, onlyFirst = rctx.Err(), true
		case <-cl.ctx.Done():
			err = ErrClientClosed
		case <-after:
			onlyFirst = true
			if lastRetryErr != nil {
				err = fmt.Errorf("%w, last err: %w", ErrRecordTimeout, lastRetryErr)
			} else {
				err = ErrRecordTimeout
			}
		case err = <-unknown.fatal:
		case retryableErr, ok := <-unknown.wait:
			if !ok {
				// The channel is closed when the topic's partitions
				// load, but also when the topic is purged or all
				// buffered records are failed; whoever closed it
				// already handled the buffered records.
				cl.cfg.logger.Log(LogLevelInfo, "done waiting on metadata for new topic", "topic", topic)
				return // metadata was successful!
			}
			cl.cfg.logger.Log(LogLevelInfo, "new topic metadata wait failed, retrying wait", "topic", topic, "err", retryableErr)
			lastRetryErr = retryableErr
			tries++
			if int64(tries) > cl.cfg.recordRetries {
				err = fmt.Errorf("no partitions available after attempting to refresh metadata %d times, last err: %w", tries, retryableErr)
			}
			if cl.cfg.maxUnknownFailures >= 0 && errors.Is(retryableErr, kerr.UnknownTopicOrPartition) {
				unknownTries++
				if unknownTries > cl.cfg.maxUnknownFailures {
					err = retryableErr
				}
			}
		}
	}

	// If we errored above, we come down here to potentially clear the
	// topic wait and fail all buffered records. However, under some
	// extreme conditions, a quickly following metadata update could delete
	// our unknown topic, and then a produce could recreate a new unknown
	// topic. We only delete and finish promises if the pointer in the
	// unknown topic map is still the same.
	p := &cl.producer

	p.unknownTopicsMu.Lock()
	defer p.unknownTopicsMu.Unlock()

	nowUnknown := p.unknownTopics[topic]
	if nowUnknown != unknown {
		return
	}
	cl.cfg.logger.Log(LogLevelInfo, "new topic metadata wait failed, done retrying, failing all records", "topic", topic, "err", err)

	delete(p.unknownTopics, topic)
	b := batchPromise{
		recs: unknown.buffered,
		err:  err,
	}
	if onlyFirst {
		b.recErrs = []recErr{{0, err}}
		b.err = fmt.Errorf("%w: %w", errEarlierRecordFailed, err)
	}
	p.promiseBatch(b)
	cl.queueUnloadedTopicRemoval(topic)
}

func (cl *Client) unlingerDueToMaxRecsBuffered() {
	if cl.cfg.linger <= 0 {
		return
	}
	cl.producer.unknownTopicsMu.Lock()
	for _, parts := range cl.producer.topics.load() {
		for _, part := range parts.load().partitions {
			part.records.unlingerAndManuallyDrain()
		}
	}
	cl.producer.unknownTopicsMu.Unlock()
	cl.cfg.logger.Log(LogLevelDebug, "unlingered all partitions due to hitting max buffered")
}

// Flush hangs waiting for all buffered records to be flushed, stopping all
// lingers if necessary.
//
// If the context finishes (Done), this returns the context's error.
//
// This function is safe to call multiple times concurrently, and safe to call
// concurrent with AbortBufferedRecords.
func (cl *Client) Flush(ctx context.Context) error {
	p := &cl.producer

	// Signal to finishRecord that we want to be notified once buffered hits 0.
	// Also forbid any new producing to start a linger.
	p.flushing.Add(1)
	defer p.flushing.Add(-1)

	cl.cfg.logger.Log(LogLevelInfo, "flushing")
	defer cl.cfg.logger.Log(LogLevelDebug, "flushed")

	// At this point, if lingering is configured, nothing will _start_ a
	// linger because the producer's flushing atomic int32 is nonzero. We
	// must wake anything that could be lingering up, after which all sinks
	// will loop draining.
	if cl.cfg.linger > 0 || cl.cfg.manualFlushing {
		p.unknownTopicsMu.Lock()
		for _, parts := range p.topics.load() {
			for _, part := range parts.load().partitions {
				part.records.unlingerAndManuallyDrain()
			}
		}
		p.unknownTopicsMu.Unlock()
	}

	quit := false
	done := make(chan struct{})
	go func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		defer close(done)

		for !quit && p.bufferedRecords+int64(p.blocked.Load())+int64(p.addingToTxn.Load()) > 0 {
			p.c.Wait()
		}
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		p.mu.Lock()
		quit = true
		p.mu.Unlock()
		p.c.Broadcast()
		return ctx.Err()
	}
}

// Bumps the tries for all buffered records in the client.
//
// This is called whenever there is a problematic error that would affect the
// state of all buffered records as a whole:
//
//   - if we cannot init a producer ID due to RequestWith errors, producing is useless
//   - if we cannot add partitions to a txn due to RequestWith errors, producing is useless
//
// Note that these are specifically due to RequestWith errors, not due to
// receiving a response that has a retryable error code. That is, if our
// request keeps dying.
func (cl *Client) bumpRepeatedLoadErr(err error) {
	p := &cl.producer

	p.unknownTopicsMu.Lock()
	defer p.unknownTopicsMu.Unlock()
	for _, partitions := range p.topics.load() {
		for _, partition := range partitions.load().partitions {
			partition.records.bumpRepeatedLoadErr(err)
		}
	}
	for _, unknown := range p.unknownTopics {
		select {
		case unknown.wait <- err:
		default:
		}
	}
}

// Queues a topic whose waiting records failed before it loaded, for
// removeUnloadedTopics to remove on the metadata goroutine. The caller must
// hold unknownTopicsMu, which guards failedUnknownTopics; the removal takes
// topicsMu itself. Queueing a topic that has partitions or waiting records by
// the time the removal runs does nothing. The first topic queued starts the
// removal, which takes every topic queued by the time it runs.
func (cl *Client) queueUnloadedTopicRemoval(topic string) {
	p := &cl.producer
	if p.failedUnknownTopics == nil {
		p.failedUnknownTopics = make(map[string]struct{})
		go cl.blockingMetadataFn(p.removeUnloadedTopics)
	}
	p.failedUnknownTopics[topic] = struct{}{}
}

// Removes the queued topics that still have no partitions and no records
// waiting, so that metadata updates stop requesting them. This runs on the
// metadata goroutine: an update writes through the topics it read before its
// request, and a topic removed and added back in between would get a second
// set of record buffers.
func (p *producer) removeUnloadedTopics() {
	p.topicsMu.Lock()
	defer p.topicsMu.Unlock()
	p.unknownTopicsMu.Lock()
	defer p.unknownTopicsMu.Unlock()

	toStore := p.topics.clone()
	for topic := range p.failedUnknownTopics {
		_, waiting := p.unknownTopics[topic]
		if parts, ok := toStore[topic]; ok && !waiting && len(parts.load().partitions) == 0 {
			delete(toStore, topic)
		}
	}
	p.failedUnknownTopics = nil
	p.topics.storeData(toStore)
}

// Counts a failed metadata request as a try for records waiting on a topic
// that never loaded.
func (cl *Client) bumpUnknownTopics(err error) {
	p := &cl.producer
	p.unknownTopicsMu.Lock()
	defer p.unknownTopicsMu.Unlock()
	for _, unknown := range p.unknownTopics {
		select {
		case unknown.wait <- err:
		default:
		}
	}
}

func (cl *Client) failUnknownTopics(err error) {
	p := &cl.producer
	p.unknownTopicsMu.Lock()
	defer p.unknownTopicsMu.Unlock()
	for _, unknown := range p.unknownTopics {
		select {
		case unknown.fatal <- err:
		default:
		}
	}
}

// Clears all buffered records in the client with the given error.
//
// - closing client
// - unsafely aborting buffered records
// - a fatal InitProducerID error or an unconfirmed EndTransaction
//
// Because the error fails everything, we also empty our unknown topics, and
// have the metadata goroutine remove them from the producer's topics.
func (cl *Client) failBufferedRecords(err error) {
	p := &cl.producer

	p.unknownTopicsMu.Lock()
	defer p.unknownTopicsMu.Unlock()

	for _, partitions := range p.topics.load() {
		for _, partition := range partitions.load().partitions {
			recBuf := partition.records
			recBuf.mu.Lock()
			recBuf.failAllRecords(err)
			recBuf.mu.Unlock()
		}
	}

	var toFail [][]promisedRec
	for topic, unknown := range p.unknownTopics {
		delete(p.unknownTopics, topic)
		close(unknown.wait)
		toFail = append(toFail, unknown.buffered)
		cl.queueUnloadedTopicRemoval(topic)
	}

	for _, fail := range toFail {
		p.promiseBatch(batchPromise{
			recs: fail,
			err:  err,
		})
	}
}
