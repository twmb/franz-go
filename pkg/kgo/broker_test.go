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
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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

// Returns a connection to b over conn, for tests that drive handleResp.
func pipeCxn(cl *Client, b *broker, conn net.Conn) *brokerCxn {
	cxn := &brokerCxn{
		conn:   conn,
		cl:     cl,
		b:      b,
		addr:   b.addr,
		deadCh: make(chan struct{}),

		unwatchClientCtx: func() bool { return true },
	}
	cxn.br = bufio.NewReader(conn)
	return cxn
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
	cxn := pipeCxn(cl, b, &readSignalConn{Conn: clientConn, readStarted: make(chan struct{})})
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
	cxn := pipeCxn(cl, b, clientConn)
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

// A first-read EOF is retried once a discovered broker has answered, for at
// most a minute per broker, and logged at INFO when retried.
func TestFirstReadEOFRetry(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		answered  bool          // a discovered broker answered us
		eofAgo    time.Duration // how long ago this broker's EOFs began; 0 if this EOF is the first
		always    bool          // AlwaysRetryEOF
		wantRetry bool
	}{
		{"new client", false, 0, false, false},
		{"discovered broker answered", true, 0, false, true},
		{"EOFs over the limit", true, time.Minute + time.Second, false, false},
		{"AlwaysRetryEOF", false, 0, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clientConn, serverConn := net.Pipe()
			t.Cleanup(func() { serverConn.Close() })

			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)

			logger := newRingLogger(new(nopLogger), 10)
			cfg := defaultCfg()
			cfg.logger = logger
			cfg.alwaysRetryEOF = tc.always
			cl := &Client{cfg: cfg, ctx: ctx}
			cl.brokerAnswered.Store(tc.answered)
			b := cl.newBroker(1, "127.0.0.1", 9092, nil)
			if tc.eofAgo > 0 {
				b.firstReadEOFAt.Store(time.Now().Add(-tc.eofAgo).UnixNano())
			}
			cxn := pipeCxn(cl, b, &readSignalConn{Conn: clientConn, readStarted: make(chan struct{})})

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
			if got := isRetryableBrokerErr(err); got != tc.wantRetry {
				t.Errorf("retryable = %v, want %v", got, tc.wantRetry)
			}
			if got := strings.Contains(err.Error(), "restarting"); got != tc.wantRetry {
				t.Errorf("error %q mentions a restarting broker = %v, want %v", err, got, tc.wantRetry)
			}
			if !tc.always && b.firstReadEOFAt.Load() == 0 {
				t.Error("first read EOF did not record when the broker's EOFs began")
			}
			wantLevel := LogLevelWarn
			if tc.wantRetry {
				wantLevel = LogLevelInfo
			}
			for _, entry := range logger.buf {
				if entry.level == wantLevel && entry.msg == "read from broker errored, killing connection after 0 successful responses (is SASL missing?)" {
					return
				}
			}
			t.Fatalf("first read EOF did not log the SASL message at level %v", wantLevel)
		})
	}

	// connect and requestAPIVersions build the error with the same rule.
	// A Dialer returning io.EOF stands in for a TLS handshake the broker
	// closes. With RequestRetries(0), Request returns the first error.
	addr := closingListener(t)
	for _, site := range []struct {
		name string
		opts []Opt
		kind uint8
	}{
		{"dial", []Opt{SeedBrokers("127.0.0.1:1"), Dialer(func(context.Context, string, string) (net.Conn, error) { return nil, io.EOF })}, firstReadDial},
		{"api versions", []Opt{SeedBrokers(addr)}, firstReadTLS},
	} {
		for _, answered := range []bool{false, true} {
			cl, err := NewClient(append(site.opts, RequestRetries(0))...)
			if err != nil {
				t.Fatal(err)
			}
			cl.brokerAnswered.Store(answered)
			_, err = cl.Request(context.Background(), kmsg.NewPtrMetadataRequest())
			cl.Close()
			if ee, ok := errors.AsType[*ErrFirstReadEOF](err); !ok || ee.kind != site.kind {
				t.Errorf("%s, answered %v: error = %v, want *ErrFirstReadEOF of kind %d", site.name, answered, err, site.kind)
			}
			if got := isRetryableBrokerErr(err); got != answered {
				t.Errorf("%s, answered %v: retryable = %v, want %v", site.name, answered, got, answered)
			}
		}
	}
}

// Returns the address of a listener that reads one request on each connection
// and then closes the connection; reading first makes the close a FIN (EOF),
// not an RST.
func closingListener(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				_, _, _ = readReq(c)
				c.Close()
			}()
		}
	}()
	return ln.Addr().String()
}

// A connection's first response other than ApiVersions clears the broker's
// first-read EOF time, and marks the config working if the broker is not a
// seed.
func TestFirstResponseShowsConfigWorks(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name         string
		nodeID       int32
		resp         func() kmsg.Response
		wantAnswered bool
		wantCleared  bool
	}{
		{"discovered broker, Metadata", 1, func() kmsg.Response { return kmsg.NewPtrMetadataResponse() }, true, true},
		{"seed, Metadata", unknownSeedID(0), func() kmsg.Response { return kmsg.NewPtrMetadataResponse() }, false, true},
		{"discovered broker, ApiVersions", 1, func() kmsg.Response { return kmsg.NewPtrApiVersionsResponse() }, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clientConn, serverConn := net.Pipe()
			t.Cleanup(func() { serverConn.Close() })

			cl := &Client{cfg: defaultCfg(), ctx: context.Background()}
			b := cl.newBroker(tc.nodeID, "127.0.0.1", 9092, nil)
			b.firstReadEOFAt.Store(time.Now().UnixNano())
			cxn := pipeCxn(cl, b, clientConn)

			respond := func(corr int32) {
				go func() { _ = writeResp(serverConn, corr, tc.resp()) }()
				errCh := make(chan error, 1)
				cxn.handleResp(promisedResp{
					ctx:         context.Background(),
					resp:        tc.resp(),
					corrID:      corr,
					readEnqueue: time.Now(),
					promise: func(_ kmsg.Response, err error) {
						errCh <- err
					},
				})
				if err := <-errCh; err != nil {
					t.Fatalf("response %d error: %v", corr, err)
				}
			}

			respond(1)
			if got := cl.brokerAnswered.Load(); got != tc.wantAnswered {
				t.Errorf("brokerAnswered = %v, want %v", got, tc.wantAnswered)
			}
			if got := b.firstReadEOFAt.Load() == 0; got != tc.wantCleared {
				t.Errorf("first read EOF time cleared = %v, want %v", got, tc.wantCleared)
			}

			b.firstReadEOFAt.Store(time.Now().UnixNano())
			respond(2)
			if b.firstReadEOFAt.Load() == 0 {
				t.Error("a second response on the same connection cleared the first read EOF time")
			}
		})
	}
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

func TestCloseWaitsForWorkers(t *testing.T) {
	t.Parallel()

	checkClose := func(t *testing.T, cl *Client, release chan struct{}) {
		t.Helper()
		var closed bool
		go func() {
			cl.Close()
			closed = true
		}()
		synctest.Wait()
		if closed {
			t.Error("Close returned while the worker was blocked")
		}
		close(release)
		synctest.Wait()
		if !closed {
			t.Error("Close did not return after the worker finished")
		}
	}

	// Canceling the metadata request lets the metadata loop exit before
	// the dial returns. Close must wait even if we replaced the seed.
	t.Run("dial", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			dialing, release := make(chan struct{}), make(chan struct{})
			cl, err := NewClient(ConsumeTopics("foo"), Dialer(func(context.Context, string, string) (net.Conn, error) {
				close(dialing)
				<-release
				return nil, errors.New("dial failed")
			}))
			if err != nil {
				t.Fatal(err)
			}
			<-dialing
			if err := cl.UpdateSeedBrokers("127.0.0.1:9093"); err != nil {
				t.Fatal(err)
			}
			checkClose(t, cl, release)
		})
	})

	// The broker never answers the produce. Closing the connection
	// wakes the response worker, which blocks in the read hook.
	t.Run("read", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			produced := make(produceWriteHook, 1)
			cl, err := NewClient(
				DisableClientMetrics(),
				Dialer(func(context.Context, string, string) (net.Conn, error) {
					client, server := net.Pipe()
					go serveApiVersions(server, func() {})
					return client, nil
				}),
				WithHooks(produced, brokerReadHook(func() {
					select {
					case <-produced:
						<-release
					default:
					}
				})),
			)
			if err != nil {
				t.Fatal(err)
			}
			cl.loadSeeds()[0].issue(cl.ctx, kmsg.NewPtrProduceRequest())
			synctest.Wait()
			checkClose(t, cl, release)
		})
	})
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

// Ensure that a timed out write on a TLS connection does not also wait 5s for
// tls.Conn.Close to write an alert. The broker answers ApiVersions and then
// stops reading.
func TestTLSWriteTimeout(t *testing.T) {
	t.Parallel()

	srv := httptest.NewTLSServer(nil) // for its certificate
	defer srv.Close()
	clientTLS := srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	clientTLS.ServerName = "example.com"
	srv.TLS.SessionTicketsDisabled = true // nothing reads the tickets, so writing them would block the server

	synctest.Test(t, func(t *testing.T) {
		stop := make(chan struct{})
		cl, err := NewClient(
			SeedBrokers("127.0.0.1:9092"),
			DisableClientMetrics(),
			RequestTimeoutOverhead(10*time.Second),
			Dialer(func(context.Context, string, string) (net.Conn, error) {
				client, server := net.Pipe()
				go func() {
					defer server.Close()
					answerApiVersions(tls.Server(server, srv.TLS), func() {})
					<-stop
				}()
				return tls.Client(client, clientTLS), nil
			}),
		)
		if err != nil {
			t.Fatal(err)
		}
		defer cl.Close()
		defer close(stop)

		start := time.Now()
		_, err = cl.loadSeeds()[0].waitResp(context.Background(), kmsg.NewPtrProduceRequest())
		// No bytes are written, so handleReq retries once on a new connection.
		if took := time.Since(start); !errors.Is(err, os.ErrDeadlineExceeded) || took != 20*time.Second {
			t.Errorf("produce failed after %v with %v, want two 10s write timeouts", took, err)
		}
	})
}
