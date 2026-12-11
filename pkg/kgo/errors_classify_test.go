package kgo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/sasl"
)

type failMechanism struct{ err error }

func (failMechanism) Name() string { return "PLAIN" }

func (m failMechanism) Authenticate(context.Context, string) (sasl.Session, []byte, error) {
	return nil, nil, m.err
}

// io.ErrUnexpectedEOF (a FIN mid-frame) is retryable like io.EOF unless it is
// a first-read EOF the client does not retry. An Authenticate error is
// retryable only inside errSASLAuthenticate, even if it wraps a refused dial.
func TestRetryableBrokerErrs(t *testing.T) {
	t.Parallel()

	callbackErr := errors.New("token service returned 503")
	refusedDial := &net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{io.ErrUnexpectedEOF, true},
		{fmt.Errorf("read fail: %w", io.ErrUnexpectedEOF), true},
		{&ErrFirstReadEOF{kind: firstReadSASL, err: io.ErrUnexpectedEOF}, false},
		{&ErrFirstReadEOF{kind: firstReadSASL, err: io.EOF}, false},
		{&errSASLAuthenticate{callbackErr}, true},
		{callbackErr, false},
		{&errSASLAuthenticate{refusedDial}, true},
		{refusedDial, false},
	} {
		if got := isRetryableBrokerErr(tc.err); got != tc.want {
			t.Errorf("isRetryableBrokerErr(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}

	// doSasl wraps an error from Authenticate once a discovered broker has
	// answered, for up to a minute of errors; a success restarts the minute.
	for _, tc := range []struct {
		err         error
		answered    bool          // a discovered broker answered us
		failingFor  time.Duration // how long Authenticate has failed; 0 if this is the first error
		wantWrapped bool
	}{
		{callbackErr, true, 0, true},
		{callbackErr, false, 0, false},
		{callbackErr, true, time.Minute + time.Second, false},
		{nil, true, time.Minute + time.Second, false},
	} {
		cl := &Client{cfg: defaultCfg(), ctx: context.Background()}
		cl.brokerAnswered.Store(tc.answered)
		if tc.failingFor > 0 {
			cl.authenticateFailedAt.Store(time.Now().Add(-tc.failingFor).UnixNano())
		}
		cxn := &brokerCxn{cl: cl, b: cl.newBroker(1, "127.0.0.1", 9092, nil), mechanism: failMechanism{tc.err}}
		err := cxn.doSasl(true)
		if tc.err == nil {
			if cl.authenticateFailedAt.Load() != 0 {
				t.Error("a successful Authenticate did not restart the minute")
			}
			continue
		}
		if _, wrapped := errors.AsType[*errSASLAuthenticate](err); wrapped != tc.wantWrapped || !errors.Is(err, tc.err) {
			t.Errorf("doSasl with Authenticate returning %v, answered %v: got %v (wrapped %v), want wrapped %v", tc.err, tc.answered, err, wrapped, tc.wantWrapped)
		}
	}
}

func TestIsDecompressErr(t *testing.T) {
	t.Parallel()

	// A direct errDecompress should be recognized.
	direct := &errDecompress{err: io.ErrUnexpectedEOF}
	if !isDecompressErr(direct) {
		t.Error("direct *errDecompress not detected")
	}

	// A wrapped errDecompress should be recognized through the chain.
	wrapped := fmt.Errorf("process failed: %w", direct)
	if !isDecompressErr(wrapped) {
		t.Error("wrapped *errDecompress not detected")
	}

	// A non-decompress error must not match.
	if isDecompressErr(io.ErrUnexpectedEOF) {
		t.Error("plain io.ErrUnexpectedEOF falsely detected as decompress error")
	}

	// nil must not match.
	if isDecompressErr(nil) {
		t.Error("nil falsely detected as decompress error")
	}
}
