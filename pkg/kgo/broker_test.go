package kgo

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
)

type readSignalConn struct {
	net.Conn
	readStarted chan struct{}
	once        sync.Once
}

type brokerReadHook func()

func (h brokerReadHook) OnBrokerRead(BrokerMetadata, int16, int, time.Duration, time.Duration, error) {
	h()
}

func (c *readSignalConn) Read(p []byte) (int, error) {
	c.once.Do(func() { close(c.readStarted) })
	return c.Conn.Read(p)
}

func TestRetiredBrokerConnectionClassifiedAsDead(t *testing.T) {
	t.Parallel()

	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() { serverConn.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	logger := newRingLogger(new(nopLogger), 10)
	cfg := defaultCfg()
	cfg.logger = logger
	cl := &Client{cfg: cfg, ctx: ctx}
	b := cl.newBroker(1, "127.0.0.1", 9092, nil)
	cxn := &brokerCxn{
		conn: &readSignalConn{
			Conn:        clientConn,
			readStarted: make(chan struct{}),
		},
		cl:     cl,
		b:      b,
		addr:   b.addr,
		deadCh: make(chan struct{}),

		unwatchClientCtx: func() bool { return true },
	}
	cxn.br = bufio.NewReader(cxn.conn)
	b.cxnFetch = cxn

	errCh := make(chan error, 1)
	go cxn.handleResp(promisedResp{
		ctx:         ctx,
		resp:        kmsg.NewPtrFetchResponse(),
		readEnqueue: time.Now(),
		promise: func(_ kmsg.Response, err error) {
			errCh <- err
		},
	})

	<-cxn.conn.(*readSignalConn).readStarted
	b.stopForever()

	if err := <-errCh; !errors.Is(err, errChosenBrokerDead) {
		t.Fatalf("retired broker request error = %v, want %v", err, errChosenBrokerDead)
	}
	for _, entry := range logger.buf {
		if entry.level == LogLevelWarn {
			t.Fatalf("retired broker logged warning %q", entry.msg)
		}
		if entry.msg == "read from broker canceled, closing connection and killing any other in-flight requests on this connection" {
			t.Fatalf("retired broker logged misleading cancellation message")
		}
	}
}

func TestRetiredBrokerDoesNotMaskResponseError(t *testing.T) {
	t.Parallel()

	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() { serverConn.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	cfg := defaultCfg()
	cl := &Client{cfg: cfg, ctx: ctx}
	b := cl.newBroker(1, "127.0.0.1", 9092, nil)
	cxn := &brokerCxn{
		conn:   clientConn,
		cl:     cl,
		b:      b,
		addr:   b.addr,
		deadCh: make(chan struct{}),

		unwatchClientCtx: func() bool { return true },
	}
	cxn.br = bufio.NewReader(cxn.conn)
	cl.cfg.hooks = hooks{brokerReadHook(cxn.die)}

	writeErrCh := make(chan error, 1)
	go func() {
		response := make([]byte, 8)
		binary.BigEndian.PutUint32(response, 4)
		binary.BigEndian.PutUint32(response[4:], 2)
		_, err := serverConn.Write(response)
		writeErrCh <- err
	}()

	var (
		promiseErr    error
		deadAtPromise bool
	)
	cxn.handleResp(promisedResp{
		ctx:         ctx,
		resp:        kmsg.NewPtrMetadataResponse(),
		corrID:      1,
		readEnqueue: time.Now(),
		promise: func(_ kmsg.Response, err error) {
			promiseErr = err
			deadAtPromise = cxn.dead.Load()
		},
	})

	if writeErr := <-writeErrCh; writeErr != nil {
		t.Fatalf("write response: %v", writeErr)
	}
	if !deadAtPromise {
		t.Fatal("broker read hook did not retire connection")
	}
	if !errors.Is(promiseErr, errCorrelationIDMismatch) {
		t.Fatalf("retired broker response error = %v, want %v", promiseErr, errCorrelationIDMismatch)
	}
}

func TestUnexpectedFirstReadStillWarns(t *testing.T) {
	t.Parallel()

	clientConn, serverConn := net.Pipe()
	t.Cleanup(func() { serverConn.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	logger := newRingLogger(new(nopLogger), 10)
	cfg := defaultCfg()
	cfg.logger = logger
	cl := &Client{cfg: cfg, ctx: ctx}
	b := cl.newBroker(1, "127.0.0.1", 9092, nil)
	cxn := &brokerCxn{
		conn: &readSignalConn{
			Conn:        clientConn,
			readStarted: make(chan struct{}),
		},
		cl:     cl,
		b:      b,
		addr:   b.addr,
		deadCh: make(chan struct{}),

		unwatchClientCtx: func() bool { return true },
	}
	cxn.br = bufio.NewReader(cxn.conn)

	errCh := make(chan error, 1)
	go cxn.handleResp(promisedResp{
		ctx:         ctx,
		resp:        kmsg.NewPtrFetchResponse(),
		readEnqueue: time.Now(),
		promise: func(_ kmsg.Response, err error) {
			errCh <- err
		},
	})

	<-cxn.conn.(*readSignalConn).readStarted
	serverConn.Close()

	err := <-errCh
	if _, ok := errors.AsType[*ErrFirstReadEOF](err); !ok {
		t.Fatalf("unexpected first read error = %v, want *ErrFirstReadEOF", err)
	}
	for _, entry := range logger.buf {
		if entry.level == LogLevelWarn && entry.msg == "read from broker errored, killing connection after 0 successful responses (is SASL missing?)" {
			return
		}
	}
	t.Fatal("unexpected first read did not log the SASL warning")
}

// resetThenServeListener implements just enough of the wire protocol to
// exercise loadConnection's ApiVersions-reset retry: it RSTs (SO_LINGER 0)
// the first two connections after reading one full request, then serves
// ApiVersions v0 responses on later connections. It records the request
// version of the first request on every connection.
type resetThenServeListener struct {
	ln net.Listener

	mu            sync.Mutex
	firstVersions []int16
}

func newResetThenServeListener(t *testing.T) *resetThenServeListener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := &resetThenServeListener{ln: ln}
	t.Cleanup(func() { ln.Close() })
	go l.run()
	return l
}

func (l *resetThenServeListener) versions() []int16 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]int16(nil), l.firstVersions...)
}

// readReq reads one length-prefixed request and returns the request version
// and correlation ID from its header (key int16, version int16, corr int32 --
// fixed offsets regardless of header flexibility).
func readReq(conn net.Conn) (version int16, corr int32, err error) {
	var size [4]byte
	if _, err = io.ReadFull(conn, size[:]); err != nil {
		return 0, 0, err
	}
	body := make([]byte, binary.BigEndian.Uint32(size[:]))
	if _, err = io.ReadFull(conn, body); err != nil {
		return 0, 0, err
	}
	if len(body) < 8 {
		return 0, 0, io.ErrUnexpectedEOF
	}
	return int16(binary.BigEndian.Uint16(body[2:4])), int32(binary.BigEndian.Uint32(body[4:8])), nil
}

func writeResp(conn net.Conn, corr int32, resp kmsg.Response) error {
	body := resp.AppendTo(nil)
	buf := make([]byte, 0, 8+len(body))
	buf = binary.BigEndian.AppendUint32(buf, uint32(4+len(body)))
	buf = binary.BigEndian.AppendUint32(buf, uint32(corr))
	buf = append(buf, body...)
	_, err := conn.Write(buf)
	return err
}

func (l *resetThenServeListener) run() {
	var conns int
	for {
		conn, err := l.ln.Accept()
		if err != nil {
			return
		}
		conns++
		go l.serve(conn, conns)
	}
}

func (l *resetThenServeListener) serve(conn net.Conn, n int) {
	defer conn.Close()
	first := true
	for {
		version, corr, err := readReq(conn)
		if err != nil {
			return
		}
		if first {
			first = false
			l.mu.Lock()
			l.firstVersions = append(l.firstVersions, version)
			l.mu.Unlock()
		}

		// First two connections: read the request, then RST. EventHubs
		// shape: the connection resets during ApiVersions.
		if n <= 2 {
			if tc, ok := conn.(*net.TCPConn); ok {
				tc.SetLinger(0)
			}
			return // deferred Close sends RST due to linger 0
		}

		// Later connections: serve ApiVersions v0, advertising only
		// ApiVersions itself at v0 so every subsequent request on the
		// connection stays v0 and non-flexible.
		resp := kmsg.NewPtrApiVersionsResponse()
		resp.Version = 0
		key := kmsg.NewApiVersionsResponseApiKey()
		key.ApiKey = 18
		key.MinVersion = 0
		key.MaxVersion = 0
		resp.ApiKeys = append(resp.ApiKeys, key)
		if err := writeResp(conn, corr, resp); err != nil {
			return
		}
	}
}

// The EventHubs ApiVersions-reset retry (loadConnection's goto) abandoned the
// reset connection without closing it: the fd leaked until the runtime
// finalizer and HookBrokerDisconnect never fired for a connection whose
// HookBrokerConnect did fire. The retry also double-incremented its attempt
// counter, downgrading to ApiVersions v0 on the first retry instead of
// retrying at max version as documented (losing FinalizedFeatures for the
// connection's lifetime on any transient RST).
//
// Post-fix expectations: attempts go max, max, v0 (three connections, first
// request versions [5, 5, 0]), the two reset connections get disconnect
// hooks, and the request then succeeds. Pre-fix: two connections with
// versions [5, 0] and zero disconnect hooks.
func TestAuditApiVersionsResetRetryClosesConns(t *testing.T) {
	t.Parallel()
	l := newResetThenServeListener(t)

	var connects, disconnects atomic.Int32
	hook := brokerConnDisconnHook{&connects, &disconnects}

	cl, err := NewClient(
		SeedBrokers(l.ln.Addr().String()),
		WithHooks(hook),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	seeds := cl.SeedBrokers()
	if len(seeds) != 1 {
		t.Fatalf("expected 1 seed, got %d", len(seeds))
	}
	if _, err := seeds[0].Request(ctx, kmsg.NewPtrApiVersionsRequest()); err != nil {
		t.Fatalf("request failed after reset retries: %v", err)
	}

	if got := l.versions(); len(got) != 3 || got[0] != 5 || got[1] != 5 || got[2] != 0 {
		t.Errorf("expected connection first-request versions [5 5 0] (max, max, then v0 downgrade), got %v", got)
	}

	// The live third connection stays open; both reset connections must
	// have been closed (with their disconnect hooks fired).
	if c, d := connects.Load(), disconnects.Load(); c != 3 || d != 2 {
		t.Errorf("expected 3 connects and 2 disconnects (two abandoned reset connections closed), got %d connects, %d disconnects", c, d)
	}
}

type brokerConnDisconnHook struct {
	connects, disconnects *atomic.Int32
}

// A connection was opened whenever conn is non-nil, even if initialization
// subsequently failed (the hook's err then carries the init error); opened
// connections are what must balance against disconnects.
func (h brokerConnDisconnHook) OnBrokerConnect(_ BrokerMetadata, _ time.Duration, conn net.Conn, _ error) {
	if conn != nil {
		h.connects.Add(1)
	}
}

func (h brokerConnDisconnHook) OnBrokerDisconnect(BrokerMetadata, net.Conn) {
	h.disconnects.Add(1)
}

// discardExitHook signals every time the acks=0 discard goroutine reaches its
// exit path. discard reports its read with key 0 (it does not know what version
// it produced) immediately before returning, and no produce request is ever
// written in the test below, so a key 0 read error is only ever discard giving
// up. The send never blocks: a hook must not stall a client goroutine.
type discardExitHook chan struct{}

func (h discardExitHook) OnBrokerRead(_ BrokerMetadata, key int16, _ int, _, _ time.Duration, err error) {
	if key == 0 && err != nil {
		select {
		case h <- struct{}{}:
		default:
		}
	}
}

// serveApiVersions replies to one ApiVersions request, running retire
// immediately before the reply, and then reads and drops anything else the
// client sends (an acks=0 broker never replies to produce). Because the
// client's ApiVersions read cannot return until we write, everything retire
// does is guaranteed to be in place for the rest of the client's connection
// setup.
func serveApiVersions(conn net.Conn, retire func()) {
	defer conn.Close()
	if answerApiVersions(conn, retire) == nil {
		io.Copy(io.Discard, conn)
	}
}

func answerApiVersions(conn net.Conn, retire func()) error {
	version, corr, err := readReq(conn)
	if err != nil {
		return err
	}
	retire()

	resp := kmsg.NewPtrApiVersionsResponse()
	resp.Version = version
	for _, keyMax := range [][2]int16{{0, 11}, {18, 4}} { // produce, api versions
		k := kmsg.NewApiVersionsResponseApiKey()
		k.ApiKey = keyMax[0]
		k.MaxVersion = keyMax[1]
		resp.ApiKeys = append(resp.ApiKeys, k)
	}
	return writeResp(conn, corr, resp)
}

// An acks=0 produce connection has a discard goroutine, spawned by init before
// loadConnection decides whether the connection is worth keeping. If the broker
// was retired while we were connecting, loadConnection throws the connection
// away -- and it used to do that with a raw close that left cxn.dead false. The
// discard goroutine's read then woke with the conn-closed error and died the
// connection as it exited, and because dead was still false, nothing stopped it
// from closing deadCh a second time: "panic: close of closed channel", in a
// library goroutine, taking the process down.
//
// Both teardowns now run through die, whose dead swap picks exactly one closer.
// The interleaving here is deterministic rather than sampled: the fake broker
// retires the broker object before it answers ApiVersions, so init always
// finishes -- spawning discard -- into an already-dead broker.
func TestIssue1377(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var connects, disconnects atomic.Int32
	discardExited := make(discardExitHook, 8)

	cl, err := NewClient(
		SeedBrokers(ln.Addr().String()),
		RequiredAcks(NoAck()),
		DisableIdempotentWrite(),
		DisableClientMetrics(), // the produce connection must be the only traffic
		WithHooks(brokerConnDisconnHook{&connects, &disconnects}, discardExited),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	// Accepting starts only now: retiring the broker needs the broker.
	b := cl.loadSeeds()[0]
	var conns atomic.Int32
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			conns.Add(1)
			go serveApiVersions(conn, b.stopForever)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Produce (key 0) is what makes this the produce connection, and acks=0
	// is what makes init spawn discard on it.
	if _, err := b.waitResp(ctx, kmsg.NewPtrProduceRequest()); !errors.Is(err, errChosenBrokerDead) {
		t.Fatalf("produce on a retired broker: error = %v, want %v", err, errChosenBrokerDead)
	}

	// handleReq retries a retryable connection error once, so both attempts
	// connect, spawn discard, and then hit the dead-broker arm. Every discard
	// goroutine must reach its exit path -- that is where the second deadCh
	// close panicked.
	want := int(conns.Load())
	if want == 0 {
		t.Fatal("no connection was established")
	}
	for i := range want {
		select {
		case <-discardExited:
		case <-ctx.Done():
			t.Fatalf("%d of %d discard goroutines exited", i, want)
		}
	}
	if c, d := int(connects.Load()), int(disconnects.Load()); c != want || d != want {
		t.Errorf("got %d connects and %d disconnects, want %d of each (one per connection)", c, d, want)
	}
}

// brokerConnectHook sends each initialized connection's error. The send never
// blocks: a hook must not stall a client goroutine.
type brokerConnectHook chan error

func (h brokerConnectHook) OnBrokerConnect(_ BrokerMetadata, _ time.Duration, conn net.Conn, err error) {
	if conn != nil {
		select {
		case h <- err:
		default:
		}
	}
}

// produceWriteHook signals each produce request written. The send never
// blocks: a hook must not stall a client goroutine.
type produceWriteHook chan struct{}

func (h produceWriteHook) OnBrokerWrite(_ BrokerMetadata, key int16, _ int, _, _ time.Duration, err error) {
	if key == 0 && err == nil {
		select {
		case h <- struct{}{}:
		default:
		}
	}
}

// Ensure a request returns at its deadline while it waits behind a request
// whose new connection is stuck in ApiVersions; that the request owning the
// connection returns once canceled while the connection still finishes and
// is kept; that a request canceled while waiting out a throttle keeps the
// connection too; that behind an unanswered produce, a queued request
// returns at its deadline while a produce from do fails only once the
// connection dies; and that a request whose deadline passes during a retry
// backoff returns the deadline's error.
func TestIssue1505(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var once sync.Once
	stalled, release := make(chan struct{}), make(chan struct{})
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveApiVersions(conn, func() {
				once.Do(func() { close(stalled) })
				<-release
			})
		}
	}()

	connected := make(brokerConnectHook, 1)
	produced := make(produceWriteHook, 4)
	cl, err := NewClient(
		SeedBrokers(ln.Addr().String()),
		DisableClientMetrics(),
		WithHooks(connected, produced),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	b := cl.loadSeeds()[0]

	wait := func(ctx context.Context, req kmsg.Request) error {
		errCh := make(chan error, 1)
		go func() {
			_, err := b.waitResp(ctx, req)
			errCh <- err
		}()
		select {
		case err := <-errCh:
			return err
		case <-time.After(5 * time.Second):
			return errors.New("request did not return")
		}
	}
	short := func(req kmsg.Request) error {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		return wait(ctx, req)
	}

	firstCtx, firstCancel := context.WithCancel(context.Background())
	defer firstCancel()
	first := kmsg.NewPtrApiVersionsRequest()
	firstErr := make(chan error, 1)
	go func() { firstErr <- wait(firstCtx, first) }()
	select {
	case <-stalled:
	case err := <-firstErr:
		t.Fatalf("connecting request returned before ApiVersions: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("connection did not reach ApiVersions")
	}

	if err := short(kmsg.NewPtrApiVersionsRequest()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queued request error = %v, want %v", err, context.DeadlineExceeded)
	}
	firstCancel()
	if err := <-firstErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("connecting request error = %v, want %v", err, context.Canceled)
	}

	close(release)
	first.SetVersion(0) // the caller may reuse req once waitResp returns
	select {
	case err := <-connected:
		if err != nil {
			t.Fatalf("connection initialization error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("connection did not finish initializing")
	}
	b.reapMu.Lock()
	cxn := b.cxnNormal
	b.reapMu.Unlock()
	if cxn == nil || cxn.dead.Load() {
		t.Fatal("the connection was not kept")
	}

	cxn.throttleUntil.Store(time.Now().Add(time.Hour).UnixNano())
	if err := short(kmsg.NewPtrApiVersionsRequest()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("throttled request error = %v, want %v", err, context.DeadlineExceeded)
	}
	if cxn.dead.Load() {
		t.Error("a request canceled while waiting out a throttle killed the connection")
	}

	// On a connection whose reads watch only the response at the head of
	// the ring (produce here), a request queued behind another returns at
	// its deadline too, rather than when the earlier read ends. The first
	// produce opens the connection and is never answered; handleReqs
	// handles the second only after writing the first.
	inflightCtx, inflightCancel := context.WithCancel(context.Background())
	defer inflightCancel()
	b.issue(inflightCtx, kmsg.NewPtrProduceRequest())
	select {
	case err := <-connected:
		if err != nil {
			t.Fatalf("produce connection initialization error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("produce connection did not finish initializing")
	}
	// handleReqs has moved on to the produce, so it is done with first.
	// The wait for first returned before handleReq claimed first, so
	// handleReq must leave first unchanged.
	if v := first.GetVersion(); v != 0 {
		t.Fatalf("handleReq set the version of a request after its wait returned: v%d", v)
	}

	// The sink retries a failed produce, so a produce from do must not
	// fail while the produce is still on the connection.
	doCtx, doCancel := context.WithCancel(context.Background())
	defer doCancel()
	doErr := make(chan error, 1)
	b.do(doCtx, kmsg.NewPtrProduceRequest(), func(_ kmsg.Response, err error) { doErr <- err })
	for range 2 { // the unanswered produce, then ours
		select {
		case <-produced:
		case <-time.After(5 * time.Second):
			t.Fatal("produce was not written")
		}
	}
	doCancel()
	select {
	case err := <-doErr:
		t.Fatalf("produce from do failed at its cancel: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	if err := short(kmsg.NewPtrProduceRequest()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queued produce request error = %v, want %v", err, context.DeadlineExceeded)
	}

	inflightCancel() // kills the connection
	select {
	case <-doErr:
	case <-time.After(5 * time.Second):
		t.Fatal("produce from do did not fail once its connection died")
	}

	// A retired broker fails a request with errChosenBrokerDead at once,
	// and the first retry backoff is at least 200ms. ApiVersions retries
	// in retryable.Request, and FindCoordinator in handleShardedReq.
	b.stopForever()
	for _, req := range []kmsg.Request{kmsg.NewPtrApiVersionsRequest(), kmsg.NewPtrFindCoordinatorRequest()} {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		_, err := cl.Request(ctx, req)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("%s retrying on a retired broker: error = %v, want %v", kmsg.NameForKey(req.Key()), err, context.DeadlineExceeded)
		}
	}
}

type writeHook struct {
	wrote  func(error) // after each produce write, with its error
	closed func()      // after a failed write closes the connection
}

func (h writeHook) OnBrokerWrite(_ BrokerMetadata, key int16, _ int, _, _ time.Duration, err error) {
	if key == 0 {
		h.wrote(err)
	}
}

func (h writeHook) OnBrokerE2E(_ BrokerMetadata, key int16, e2e BrokerE2E) {
	if key == 0 && e2e.WriteErr != nil {
		h.closed()
	}
}

// Ensure that killing a connection discards unanswered requests still queued
// in our kernel, but not acks=0 produces or what a closing client wrote. The
// broker stops reading. We write produces until the kernel takes no more and a
// write times out, and the timeout kills the connection. The broker then reads
// what arrives.
func TestIssue1644(t *testing.T) {
	t.Parallel()

	srv := httptest.NewTLSServer(nil) // for its certificate
	defer srv.Close()
	clientTLS := srv.Client().Transport.(*http.Transport).TLSClientConfig

	for _, test := range []struct {
		name    string
		opts    []Opt
		tls     bool
		closing bool // whether the client is closing once the write times out
		discard bool // whether the broker misses some of the written produces
	}{
		{name: "unanswered", discard: true},
		{name: "unanswered tls", opts: []Opt{DialTLSConfig(clientTLS)}, tls: true, discard: true},
		{name: "client closing", closing: true},
		{name: "acks 0", opts: []Opt{RequiredAcks(NoAck()), DisableIdempotentWrite()}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			if test.tls {
				ln = tls.NewListener(ln, srv.TLS)
			}
			closed, arrived := make(chan struct{}), make(chan int32, 1)
			go func() {
				conn, err := ln.Accept()
				ln.Close() // a retry of the timed out write fails to dial
				if err != nil {
					return
				}
				defer conn.Close()
				if err := answerApiVersions(conn, func() {}); err != nil {
					t.Errorf("unable to answer ApiVersions: %v", err)
				}
				<-closed
				var n int32
				for ; err == nil; n++ {
					conn.SetReadDeadline(time.Now().Add(2 * time.Second)) // the kernel can drop the reset
					_, _, err = readReq(conn)
				}
				arrived <- n - 1
			}()

			req := kmsg.NewPtrProduceRequest()
			req.TimeoutMillis = 10000 // a read times out 10s after a write would
			rt := kmsg.NewProduceRequestTopic()
			rp := kmsg.NewProduceRequestTopicPartition()
			rp.Records = make([]byte, 16<<10)
			rt.Partitions = append(rt.Partitions, rp)
			req.Topics = append(req.Topics, rt)

			var cl *Client
			issue := func() {
				r := *req
				cl.loadSeeds()[0].issue(context.Background(), &r)
			}
			var wrote atomic.Int32
			cl, err = NewClient(append(test.opts,
				SeedBrokers(ln.Addr().String()),
				DisableClientMetrics(),
				WithHooks(writeHook{
					wrote: func(err error) {
						switch {
						case err == nil:
							wrote.Add(1)
							// Opening the connection used the default timeout.
							cl.connTimeouter.def = 100 * time.Millisecond
							issue()
						case test.closing:
							cl.ctxCancel()
						}
					},
					closed: sync.OnceFunc(func() { close(closed) }),
				}),
			)...)
			if err != nil {
				t.Fatal(err)
			}
			defer cl.Close()
			issue()

			select {
			case n := <-arrived:
				if discarded := n < wrote.Load(); discarded != test.discard {
					t.Errorf("broker read %d of %d produces, want some discarded: %v", n, wrote.Load(), test.discard)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the connection did not end")
			}
		})
	}
}
