package logstash

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestConnectsOnDemand(t *testing.T) {
	c, _ := newTestClient(t, nil)

	// New must not connect: Logstash may be down while the application starts.
	if s := c.Stats(); s.Connected {
		t.Fatalf("the client connected before it had anything to send: %+v", s)
	}

	writeRaw(t, c, record(1))
	eventuallyStat(t, c, "the connection to be established", func(s Stats) bool { return s.Connected })
}

func TestNewSucceedsWithoutServer(t *testing.T) {
	cfg := testConfig(freeAddr(t))
	c, err := New(cfg)
	if err != nil {
		t.Fatalf("New must not fail when Logstash is unreachable: %v", err)
	}
	c.Close()
}

func TestReconnectsAfterServerClosesConnection(t *testing.T) {
	c, srv := newTestClient(t, nil)

	var accepts atomic.Int32
	srv.setHandler(func(conn net.Conn) {
		defer conn.Close()
		if accepts.Add(1) > 1 {
			srv.defaultHandle(conn)
			return
		}
		// First connection: read one record, then drop the connection while
		// the client is idle, as a restarting Logstash would.
		line, err := bufio.NewReader(conn).ReadString('\n')
		if err == nil {
			srv.addLine(strings.TrimSuffix(line, "\n"))
		}
	})

	writeRaw(t, c, record(1))
	srv.waitLines(t, 1, 5*time.Second)
	time.Sleep(100 * time.Millisecond) // let the peer's FIN reach the client

	writeRaw(t, c, record(2))
	lines := srv.waitLines(t, 2, 5*time.Second)

	// The second record must not be written into the dead connection, where
	// it would be accepted locally and then lost.
	if lines[0] != `{"id":1}` || lines[1] != `{"id":2}` {
		t.Fatalf("received %q", lines)
	}
	if got := accepts.Load(); got != 2 {
		t.Fatalf("the server accepted %d connections, want 2", got)
	}
	s := c.Stats()
	if s.Reconnects != 1 || s.SentRecords != 2 || !s.Connected {
		t.Fatalf("unexpected stats: %+v", s)
	}
	if s.WriteErrors != 0 || s.RetriedBatches != 0 || s.DroppedShutdown != 0 {
		t.Fatalf("the dead connection must be dropped before a write, not after: %+v", s)
	}
}

func TestServerUnavailableThenRecovers(t *testing.T) {
	addr := freeAddr(t)

	// The client starts while nothing is listening.
	cfg := testConfig(addr)
	c, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	const n = 50
	for i := 0; i < n; i++ {
		writeRaw(t, c, record(i))
	}

	// Make sure the client has already failed to connect at least once.
	eventuallyStat(t, c, "failed connection attempts", func(s Stats) bool { return s.Reconnects >= 1 })

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("the server could not start on %s: %v", addr, err)
	}
	srv := newLineServerOn(t, ln)

	// Everything queued during the outage is delivered, in order.
	lines := srv.waitLines(t, n, 10*time.Second)
	want := make([]int, n)
	for i := range want {
		want[i] = i
	}
	if got := ids(t, lines); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("records arrived as %v, want %v", got, want)
	}
	if s := c.Stats(); s.Reconnects == 0 {
		t.Fatalf("the client should have reconnected: %+v", s)
	}
}

func TestWriteInterruptedMidwayIsRetried(t *testing.T) {
	c, srv := newTestClient(t, nil)

	var dials atomic.Int32
	next := c.writer.dial
	c.writer.dial = func(ctx context.Context, addr string) (net.Conn, error) {
		if dials.Add(1) == 1 {
			// The first connection breaks after 5 bytes: half a record.
			return &fakeConn{script: func(_ int, _ []byte) (int, error) { return 5, io.ErrClosedPipe }}, nil
		}
		return next(ctx, addr)
	}

	writeRaw(t, c, record(7))
	lines := srv.waitLines(t, 1, 5*time.Second)
	if lines[0] != `{"id":7}` {
		t.Fatalf("received %q, want the complete record", lines[0])
	}
	if _, truncated, _ := srv.snapshot(); truncated != 0 {
		t.Fatalf("%d truncated lines reached the server", truncated)
	}

	s := c.Stats()
	if s.WriteErrors != 1 || s.RetriedBatches != 1 || s.Reconnects != 1 || s.SentRecords != 1 {
		t.Fatalf("unexpected stats: %+v", s)
	}
	if dials.Load() != 2 {
		t.Fatalf("dialed %d times, want 2", dials.Load())
	}
}

func TestWriteFailureBacksOff(t *testing.T) {
	const interval, max = 50 * time.Millisecond, 200 * time.Millisecond
	c, _ := newTestClient(t, func(cfg *Config) {
		cfg.ReconnectInterval = interval
		cfg.ReconnectMaxInterval = max
		cfg.ShutdownTimeout = 100 * time.Millisecond
	})

	var attempts atomic.Int32
	c.writer.dial = func(context.Context, string) (net.Conn, error) {
		attempts.Add(1)
		return &fakeConn{script: func(_ int, _ []byte) (int, error) { return 0, io.ErrClosedPipe }}, nil
	}

	writeRaw(t, c, record(1))
	time.Sleep(time.Second)
	got := attempts.Load()

	// 50 + 100 + 200 + 200 + ... ms of waiting leaves room for about seven
	// attempts in a second. A busy loop would make thousands.
	if got < 3 || got > 12 {
		t.Fatalf("%d attempts in one second; the worker is not backing off properly", got)
	}
	if s := c.Stats(); s.WriteErrors != uint64(got) || s.RetriedBatches != 1 {
		t.Fatalf("every failed write is counted, the batch is retried as one: %+v for %d attempts", s, got)
	}
}

func TestBackoffDoublesAndCaps(t *testing.T) {
	b := newBackoff(time.Second, 8*time.Second)
	b.jitter = func(d time.Duration) time.Duration { return d }

	var got []time.Duration
	for i := 0; i < 8; i++ {
		got = append(got, b.next())
	}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 8 * time.Second, 8 * time.Second, 8 * time.Second, 8 * time.Second}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("delays = %v, want %v", got, want)
	}

	// After a success the sequence starts over.
	b.reset()
	if d := b.next(); d != time.Second {
		t.Fatalf("first delay after reset = %v", d)
	}

	// Jitter only ever makes a delay a little longer.
	b = newBackoff(time.Second, time.Second)
	for i := 0; i < 100; i++ {
		if d := b.next(); d < time.Second || d > 1200*time.Millisecond {
			t.Fatalf("jittered delay = %v, want between 1s and 1.2s", d)
		}
	}
}

func TestWriteTimeout(t *testing.T) {
	// The other end of the pipe is never read, so the write cannot complete.
	workerEnd, _ := net.Pipe()
	c, _ := newTestClient(t, func(cfg *Config) {
		cfg.WriteTimeout = 200 * time.Millisecond
		cfg.ShutdownTimeout = 100 * time.Millisecond
	})
	c.writer.dial = func(context.Context, string) (net.Conn, error) { return workerEnd, nil }

	writeRaw(t, c, record(1))
	s := eventuallyStat(t, c, "the write to time out", func(s Stats) bool { return s.WriteErrors >= 1 })
	if !strings.Contains(s.LastError, ErrWriteTimeout.Error()) || s.SentRecords != 0 {
		t.Fatalf("unexpected stats: %+v", s)
	}
}

func TestWriteAll(t *testing.T) {
	t.Run("writes the remainder after a partial write", func(t *testing.T) {
		var got []byte
		conn := &fakeConn{script: func(_ int, p []byte) (int, error) {
			n := 3
			if len(p) < n {
				n = len(p)
			}
			got = append(got, p[:n]...)
			return n, nil
		}}
		data := []byte("0123456789abcdef")
		if err := writeAll(conn, data, time.Second); err != nil {
			t.Fatalf("writeAll: %v", err)
		}
		if string(got) != string(data) {
			t.Fatalf("wrote %q, want %q", got, data)
		}
	})

	t.Run("stops on an error", func(t *testing.T) {
		boom := errors.New("boom")
		var got []byte
		conn := &fakeConn{script: func(call int, p []byte) (int, error) {
			if call == 2 {
				return 0, boom
			}
			got = append(got, p[:2]...)
			return 2, nil
		}}
		if err := writeAll(conn, []byte("0123456789"), time.Second); !errors.Is(err, boom) {
			t.Fatalf("writeAll = %v, want the write error", err)
		}
		if string(got) != "01" { // what the first call had already taken
			t.Fatalf("wrote %q before the failure", got)
		}
	})

	t.Run("times out when nothing is read", func(t *testing.T) {
		a, _ := net.Pipe()
		defer a.Close()
		start := time.Now()
		err := writeAll(a, []byte("0123456789"), 100*time.Millisecond)
		if !errors.Is(err, ErrWriteTimeout) {
			t.Fatalf("writeAll = %v, want ErrWriteTimeout", err)
		}
		if time.Since(start) < 100*time.Millisecond {
			t.Fatalf("writeAll returned after %v, before the deadline", time.Since(start))
		}
	})

	t.Run("does not spin on a write that makes no progress", func(t *testing.T) {
		calls := atomic.Int32{}
		conn := &fakeConn{script: func(int, []byte) (int, error) { calls.Add(1); return 0, nil }}
		if err := writeAll(conn, []byte("0123456789"), time.Second); err == nil {
			t.Fatalf("writeAll succeeded although nothing was written")
		}
		if n := calls.Load(); n != 1 {
			t.Fatalf("Write was called %d times on a zero-byte result", n)
		}
	})
}

// selfSignedCert returns a certificate for 127.0.0.1 that no client trusts by
// default.
func selfSignedCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "logstash-test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func TestTLS(t *testing.T) {
	cert := selfSignedCert(t)

	t.Run("trusted certificate", func(t *testing.T) {
		srv := newTLSLineServer(t, cert)
		pool := x509.NewCertPool()
		leaf, err := x509.ParseCertificate(cert.Certificate[0])
		if err != nil {
			t.Fatalf("parse certificate: %v", err)
		}
		pool.AddCert(leaf)

		c, _ := newTestClient(t, func(cfg *Config) {
			cfg.Address = srv.addr
			cfg.TLSConfig = &tls.Config{RootCAs: pool}
		})
		writeRaw(t, c, record(1))
		lines := srv.waitLines(t, 1, 5*time.Second)
		if lines[0] != `{"id":1}` {
			t.Fatalf("received %q over TLS", lines[0])
		}
	})

	t.Run("untrusted certificate is rejected", func(t *testing.T) {
		srv := newTLSLineServer(t, cert)
		c, _ := newTestClient(t, func(cfg *Config) {
			cfg.Address = srv.addr
			cfg.TLSConfig = &tls.Config{RootCAs: x509.NewCertPool()}
			cfg.ShutdownTimeout = 100 * time.Millisecond // nothing can be drained
		})
		writeRaw(t, c, record(1))

		s := eventuallyStat(t, c, "the TLS handshake to fail", func(s Stats) bool { return s.Reconnects >= 1 })
		if s.Connected || s.SentRecords != 0 {
			t.Fatalf("records must not be sent over an unverified connection: %+v", s)
		}
		if !strings.Contains(s.LastError, "certificate") {
			t.Fatalf("the failure should be about the certificate, got %q", s.LastError)
		}
		if lines := srv.linesStable(t, 200*time.Millisecond); len(lines) != 0 {
			t.Fatalf("no record may cross an unverified connection, got %q", lines)
		}
	})

	t.Run("certificate verification is on by default", func(t *testing.T) {
		cfg := testConfig("127.0.0.1:5000")
		cfg.TLSConfig = &tls.Config{}
		rc, err := cfg.resolve()
		if err != nil {
			t.Fatalf("resolve: %v", err)
		}
		if rc.TLSConfig.InsecureSkipVerify {
			t.Fatalf("the client must verify certificates unless told otherwise")
		}
	})
}

func TestOnErrorReceivesFailures(t *testing.T) {
	errs := make(chan error, 1024)
	c, _ := newTestClient(t, func(cfg *Config) {
		cfg.Address = freeAddr(t)
		cfg.OnError = func(err error) { errs <- err }
		cfg.ShutdownTimeout = 100 * time.Millisecond // nothing can be drained
	})
	writeRaw(t, c, record(1))
	select {
	case err := <-errs:
		if err == nil {
			t.Fatalf("OnError was called with a nil error")
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("OnError was not called for a failed dial")
	}
}

func TestSlowOnErrorDoesNotStallTheWorker(t *testing.T) {
	// The callback blocks until the test releases it. The worker must keep
	// sending all the same, and Close must not wait for the callback.
	release := make(chan struct{})
	c, srv := newTestClient(t, func(cfg *Config) {
		cfg.OnError = func(error) { <-release }
	})
	var dials atomic.Int32
	next := c.writer.dial
	c.writer.dial = func(ctx context.Context, addr string) (net.Conn, error) {
		if dials.Add(1) == 1 {
			return nil, errors.New("no route to logstash")
		}
		return next(ctx, addr)
	}

	writeRaw(t, c, record(1))
	lines := srv.waitLines(t, 1, 5*time.Second)
	if lines[0] != `{"id":1}` {
		t.Fatalf("received %q", lines[0])
	}

	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Close waited for the blocked OnError callback")
	}
	close(release)
}

func TestPanickingOnErrorDoesNotStopTheWorker(t *testing.T) {
	c, srv := newTestClient(t, func(cfg *Config) {
		cfg.OnError = func(error) { panic("a broken callback") }
	})

	// The first dial fails, which calls the callback; the record must still
	// be delivered afterwards.
	var dials atomic.Int32
	next := c.writer.dial
	c.writer.dial = func(ctx context.Context, addr string) (net.Conn, error) {
		if dials.Add(1) == 1 {
			return nil, errors.New("no route to logstash")
		}
		return next(ctx, addr)
	}

	writeRaw(t, c, record(1))
	lines := srv.waitLines(t, 1, 5*time.Second)
	if lines[0] != `{"id":1}` {
		t.Fatalf("received %q", lines[0])
	}
	if !workerAlive(c) {
		t.Fatalf("the worker did not survive the panicking callback")
	}
}

func TestErrorsDroppedStaysZeroWithoutOnError(t *testing.T) {
	// Nothing listens here, so every dial fails and the worker keeps retrying.
	c, _ := newTestClient(t, func(cfg *Config) {
		cfg.Address = freeAddr(t)
		cfg.ShutdownTimeout = 100 * time.Millisecond
	})
	writeRaw(t, c, record(1))

	s := eventuallyStat(t, c, "several failed connection attempts", func(s Stats) bool { return s.Reconnects >= 3 })
	if s.ErrorsDropped != 0 {
		t.Fatalf("without an OnError callback there is nothing to drop, got %+v", s)
	}
}

func TestSlowOnErrorDropsTheExcess(t *testing.T) {
	release := make(chan struct{})
	var calls atomic.Int32
	c, _ := newTestClient(t, func(cfg *Config) {
		cfg.Address = freeAddr(t)
		cfg.ReconnectInterval = time.Millisecond
		cfg.ReconnectMaxInterval = time.Millisecond
		cfg.OnError = func(error) {
			calls.Add(1)
			<-release
		}
		cfg.ShutdownTimeout = 100 * time.Millisecond
	})
	writeRaw(t, c, record(1))

	// The callback is stuck on the first failure. The channel behind it takes
	// onErrorBuffer more; every failure after that is dropped and counted.
	eventuallyStat(t, c, "failures to pile up behind the blocked callback", func(s Stats) bool { return s.ErrorsDropped > 0 })
	if n := calls.Load(); n != 1 {
		t.Fatalf("OnError was called %d times at once; the calls are made one at a time", n)
	}
	close(release)
}

func TestMaxBatchRetriesDiscardsTheBatch(t *testing.T) {
	errs := make(chan error, 16)
	c, srv := newTestClient(t, func(cfg *Config) {
		cfg.MaxBatchRetries = 2
		cfg.OnError = func(err error) { errs <- err }
	})

	// The first three connections accept nothing: the batch fails on its
	// first attempt and on both of its retries.
	var dials atomic.Int32
	next := c.writer.dial
	c.writer.dial = func(ctx context.Context, addr string) (net.Conn, error) {
		if dials.Add(1) <= 3 {
			return &fakeConn{script: func(int, []byte) (int, error) { return 0, io.ErrClosedPipe }}, nil
		}
		return next(ctx, addr)
	}

	writeRaw(t, c, record(1))
	s := eventuallyStat(t, c, "the batch to be given up", func(s Stats) bool { return s.DroppedAfterRetries == 1 })
	if s.WriteErrors != 3 || s.SentRecords != 0 || s.DroppedBytes != uint64(len(record(1))) {
		t.Fatalf("unexpected stats: %+v", s)
	}
	if !strings.Contains(s.LastError, ErrRetriesExhausted.Error()) {
		t.Fatalf("LastError = %q, want it to name the exhausted retries", s.LastError)
	}

	// OnError got every failed attempt and then, last, the decision to give
	// up, in a form the caller can recognize.
	for attempt := 1; attempt <= 3; attempt++ {
		select {
		case err := <-errs:
			if errors.Is(err, ErrRetriesExhausted) {
				t.Fatalf("OnError received %v on attempt %d, want the plain write error first", err, attempt)
			}
		default:
			t.Fatalf("OnError was not told about failed attempt %d", attempt)
		}
	}
	select {
	case err := <-errs:
		if !errors.Is(err, ErrRetriesExhausted) || !strings.Contains(err.Error(), io.ErrClosedPipe.Error()) {
			t.Fatalf("OnError received %v, want an error wrapping ErrRetriesExhausted and the write error", err)
		}
	default:
		t.Fatalf("OnError was not told about the discarded batch")
	}

	// The worker carries on: the queue is no longer blocked by the batch.
	writeRaw(t, c, record(2))
	expectIDs(t, srv.waitLines(t, 1, 5*time.Second), 2)
	if err := c.Sync(); !errors.Is(err, ErrSyncDropped) {
		t.Fatalf("Sync = %v, want ErrSyncDropped for the discarded record", err)
	}
}

func TestMaxBatchRetriesDefaultIsUnlimited(t *testing.T) {
	c, _ := newTestClient(t, func(cfg *Config) {
		cfg.ReconnectInterval = time.Millisecond
		cfg.ReconnectMaxInterval = time.Millisecond
		cfg.ShutdownTimeout = 100 * time.Millisecond
	})
	c.writer.dial = func(context.Context, string) (net.Conn, error) {
		return &fakeConn{script: func(int, []byte) (int, error) { return 0, io.ErrClosedPipe }}, nil
	}
	writeRaw(t, c, record(1))

	s := eventuallyStat(t, c, "the batch to be retried again and again", func(s Stats) bool { return s.WriteErrors >= 5 })
	if s.DroppedAfterRetries != 0 {
		t.Fatalf("without a limit a batch is never given up: %+v", s)
	}
}

func TestPeerResetIsNoticedWhileIdle(t *testing.T) {
	c, srv := newTestClient(t, nil)

	var accepts atomic.Int32
	srv.setHandler(func(conn net.Conn) {
		defer conn.Close()
		if accepts.Add(1) > 1 {
			srv.defaultHandle(conn)
			return
		}
		// First connection: read one record, then reset the connection, the
		// way a crashing peer or a middlebox that dropped the flow would.
		line, err := bufio.NewReader(conn).ReadString('\n')
		if err == nil {
			srv.addLine(strings.TrimSuffix(line, "\n"))
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetLinger(0) // Close sends RST instead of FIN
		}
	})

	writeRaw(t, c, record(1))
	srv.waitLines(t, 1, 5*time.Second)

	// The reset ends the read that watches the connection, which is dropped
	// before anything else is written to it.
	eventuallyStat(t, c, "the reset connection to be dropped", func(s Stats) bool { return !s.Connected })

	writeRaw(t, c, record(2))
	lines := srv.waitLines(t, 2, 5*time.Second)
	if lines[0] != `{"id":1}` || lines[1] != `{"id":2}` {
		t.Fatalf("received %q", lines)
	}
	if got := accepts.Load(); got != 2 {
		t.Fatalf("the server accepted %d connections, want 2", got)
	}
	s := c.Stats()
	if s.Reconnects != 1 || s.SentRecords != 2 || !s.Connected {
		t.Fatalf("unexpected stats: %+v", s)
	}
	if s.WriteErrors != 0 || s.RetriedBatches != 0 {
		t.Fatalf("the reset connection must be dropped before a write, not after: %+v", s)
	}
}

func TestPeerHalfCloseEndsTheConnection(t *testing.T) {
	// The peer closes only its own write side. The client cannot tell that
	// apart from a peer that has gone away, so it treats the connection as
	// finished and reconnects for the next batch.
	accepted := make(chan net.Conn, 4)
	c, srv := newTestClient(t, nil)
	srv.setHandler(func(conn net.Conn) {
		accepted <- conn
		srv.defaultHandle(conn) // reads lines until the client closes its side
	})

	writeRaw(t, c, record(1))
	srv.waitLines(t, 1, 5*time.Second)
	first := <-accepted
	tc, ok := first.(*net.TCPConn)
	if !ok {
		t.Fatalf("connection is a %T, the test needs a *net.TCPConn", first)
	}
	if err := tc.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}

	eventuallyStat(t, c, "the half-closed connection to be dropped", func(s Stats) bool { return !s.Connected })

	writeRaw(t, c, record(2))
	lines := srv.waitLines(t, 2, 5*time.Second)
	if lines[0] != `{"id":1}` || lines[1] != `{"id":2}` {
		t.Fatalf("received %q", lines)
	}
	s := c.Stats()
	if s.Reconnects != 1 || s.SentRecords != 2 || s.WriteErrors != 0 {
		t.Fatalf("unexpected stats: %+v", s)
	}
}
