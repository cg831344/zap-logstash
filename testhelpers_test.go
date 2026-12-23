package logstash

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// lineServer is a TCP server that records every complete line its clients send.
type lineServer struct {
	t    *testing.T
	addr string
	ln   net.Listener

	// handler, when set, replaces the default handling of a connection. It owns
	// the connection and must close it.
	handler func(net.Conn)

	mu         sync.Mutex
	lines      []string
	truncated  int // lines that arrived without a line break before EOF
	accepts    int // connections accepted
	changed    chan struct{}
	closedFlag bool // set when the listener is closed
}

func newLineServer(t *testing.T) *lineServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return newLineServerOn(t, ln)
}

// newTLSLineServer serves TLS with the given certificate.
func newTLSLineServer(t *testing.T, cert tls.Certificate) *lineServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return newLineServerOn(t, tls.NewListener(ln, &tls.Config{Certificates: []tls.Certificate{cert}}))
}

// newLineServerOn serves lines on an existing listener, for example one that
// starts listening only after the client has already been trying to connect.
func newLineServerOn(t *testing.T, ln net.Listener) *lineServer {
	t.Helper()
	s := &lineServer{t: t, addr: ln.Addr().String(), ln: ln, changed: make(chan struct{})}
	go s.serve()
	t.Cleanup(func() { s.close() })
	return s
}

func (s *lineServer) serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		s.accepts++
		s.mu.Unlock()
		go s.handle(conn)
	}
}

func (s *lineServer) handle(conn net.Conn) {
	s.mu.Lock()
	handler := s.handler
	s.mu.Unlock()
	if handler != nil {
		handler(conn)
		return
	}
	s.defaultHandle(conn)
}

// setHandler replaces the connection handler. It may be called while the
// server is running.
func (s *lineServer) setHandler(handler func(net.Conn)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handler = handler
}

// defaultHandle reads lines off conn until it is closed.
func (s *lineServer) defaultHandle(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewReader(conn)
	for {
		line, err := r.ReadString('\n')
		if len(line) > 0 {
			if err == nil {
				s.addLine(strings.TrimSuffix(line, "\n"))
			} else {
				s.mu.Lock()
				s.truncated++
				s.mu.Unlock()
			}
		}
		if err != nil {
			return
		}
	}
}

func (s *lineServer) addLine(line string) {
	s.mu.Lock()
	s.lines = append(s.lines, line)
	wake(&s.changed)
	s.mu.Unlock()
}

func (s *lineServer) snapshot() (lines []string, truncated, accepts int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.lines...), s.truncated, s.accepts
}

// waitLines waits until at least n lines have arrived and returns them all.
func (s *lineServer) waitLines(t *testing.T, n int, timeout time.Duration) []string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		lines, truncated, _ := s.snapshot()
		if len(lines) >= n {
			return lines
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d lines, got %d (truncated %d):\n%s", n, len(lines), truncated, strings.Join(lines, "\n"))
		}
		s.mu.Lock()
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-changed:
		case <-time.After(time.Until(deadline)):
		}
	}
}

// linesStable waits until the line count has not changed for a while.
func (s *lineServer) linesStable(t *testing.T, quiet time.Duration) []string {
	t.Helper()
	for {
		before, _, _ := s.snapshot()
		s.mu.Lock()
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-changed:
		case <-time.After(quiet):
			after, _, _ := s.snapshot()
			if len(after) == len(before) {
				return after
			}
		}
	}
}

func (s *lineServer) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closedFlag {
		s.closedFlag = true
		_ = s.ln.Close()
	}
}

// dialGate is a dial hook that holds the worker in the dial until released,
// with a batch already taken out of the queue.
type dialGate struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func newDialGate() *dialGate {
	return &dialGate{entered: make(chan struct{}), release: make(chan struct{})}
}

func (g *dialGate) wrap(next dialFunc) dialFunc {
	return func(ctx context.Context, addr string) (net.Conn, error) {
		g.once.Do(func() { close(g.entered) })
		select {
		case <-g.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return next(ctx, addr)
	}
}

func (g *dialGate) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(5 * time.Second):
		t.Fatalf("the worker did not try to dial")
	}
}

func (g *dialGate) open() {
	close(g.release)
}

// record returns a complete JSON line carrying id.
func record(id int) []byte {
	return []byte(fmt.Sprintf(`{"id":%d}`+"\n", id))
}

// paddedRecord returns a JSON line of at least size bytes.
func paddedRecord(t *testing.T, id, size int) []byte {
	t.Helper()
	line := fmt.Sprintf(`{"id":%d,"pad":"`, id)
	tail := `"}` + "\n"
	pad := size - len(line) - len(tail)
	if pad < 0 {
		t.Fatalf("size %d is too small", size)
	}
	return []byte(line + strings.Repeat("x", pad) + tail)
}

func ids(t *testing.T, lines []string) []int {
	t.Helper()
	out := make([]int, 0, len(lines))
	for _, l := range lines {
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("line is not valid JSON: %v: %q", err, l)
		}
		id, ok := m["id"].(float64)
		if !ok {
			t.Fatalf("line has no id: %q", l)
		}
		out = append(out, int(id))
	}
	return out
}

func sortedInts(v []int) []int {
	out := append([]int(nil), v...)
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j] < out[j-1]; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

func expectIDs(t *testing.T, lines []string, want ...int) {
	t.Helper()
	got := sortedInts(ids(t, lines))
	want = sortedInts(want)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("received ids %v, want %v", got, want)
	}
}

// freeAddr returns a local address nothing is listening on.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// newTestClient returns a client connected to a fresh line server, with fast
// timeouts so that tests do not wait on production defaults.
func newTestClient(t *testing.T, mutate func(*Config)) (*Client, *lineServer) {
	t.Helper()
	srv := newLineServer(t)
	cfg := testConfig(srv.addr)
	if mutate != nil {
		mutate(&cfg)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c, srv
}

func testConfig(addr string) Config {
	cfg := DefaultConfig()
	cfg.Address = addr
	cfg.AppName = "test"
	cfg.FlushInterval = 20 * time.Millisecond
	cfg.ReconnectInterval = 20 * time.Millisecond
	cfg.ReconnectMaxInterval = 100 * time.Millisecond
	cfg.ShutdownTimeout = 3 * time.Second
	cfg.SyncTimeout = 3 * time.Second
	return cfg
}

// writeRaw queues a record through the bare transport, bypassing the encoder.
func writeRaw(t *testing.T, c *Client, rec []byte) {
	t.Helper()
	n, err := c.WriteSyncer().Write(rec)
	if err != nil || n != len(rec) {
		t.Fatalf("Write = %d, %v, want %d, <nil>", n, err, len(rec))
	}
}

// eventually polls cond until it holds or the deadline passes.
func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// workerExited reports whether the client's worker goroutine has returned.
func workerExited(c *Client) bool {
	select {
	case <-c.writer.workerDone:
		return true
	default:
		return false
	}
}

// expectGoroutinesBackTo waits until the goroutine count drops to at most
// baseline, give or take runtime noise.
func expectGoroutinesBackTo(t *testing.T, baseline int) {
	t.Helper()
	eventually(t, 5*time.Second, "goroutines to return to the baseline", func() bool {
		return runtime.NumGoroutine() <= baseline+1
	})
}

// gateClient is a client whose worker is held in its first dial, with batchSize
// records already taken out of the queue, until the gate is opened.
type gatedClient struct {
	*Client
	srv  *lineServer
	gate *dialGate
}

// newGatedClient returns a client with the given queue settings and holds its
// worker after exactly inFlight records have been queued.
func newGatedClient(t *testing.T, queueSize, inFlight int, mutate func(*Config)) *gatedClient {
	t.Helper()
	gate := newDialGate()
	c, srv := newTestClient(t, func(cfg *Config) {
		cfg.QueueSize = queueSize
		cfg.BatchSize = inFlight
		// The in-flight batch fills up at once. Only a trailing incomplete batch
		// would have to wait for the flush interval.
		cfg.FlushInterval = 200 * time.Millisecond
		if mutate != nil {
			mutate(cfg)
		}
	})
	next := c.writer.dial
	c.writer.dial = gate.wrap(next)
	for i := 0; i < inFlight; i++ {
		writeRaw(t, c, record(i))
	}
	gate.waitEntered(t)
	return &gatedClient{Client: c, srv: srv, gate: gate}
}

// pipeConn returns a dial hook that gives the worker one end of an in-memory
// pipe, and a channel that receives the bytes of every write made to it. Each
// element is one write, so tests can see the batch boundaries.
func pipeConn(t *testing.T) (dialFunc, <-chan []byte) {
	t.Helper()
	writes := make(chan []byte, 256)
	dial := func(context.Context, string) (net.Conn, error) {
		workerEnd, testEnd := net.Pipe()
		go func() {
			defer testEnd.Close()
			buf := make([]byte, 1<<20)
			for {
				n, err := testEnd.Read(buf)
				if n > 0 {
					writes <- append([]byte(nil), buf[:n]...)
				}
				if err != nil {
					return
				}
			}
		}()
		return workerEnd, nil
	}
	return dial, writes
}

func nextWrite(t *testing.T, writes <-chan []byte) []byte {
	t.Helper()
	select {
	case w := <-writes:
		return w
	case <-time.After(5 * time.Second):
		t.Fatalf("no write arrived")
		return nil
	}
}

func countLines(b []byte) int { return strings.Count(string(b), "\n") }

// fakeConn is a net.Conn whose writes are scripted. Reads block until the
// connection is closed, as they would with a peer that never sends anything.
type fakeConn struct {
	calls atomic.Int32
	mu    sync.Mutex
	done  chan struct{} // closed by Close; created on first use
	// script returns how many bytes to accept and what error to return for the
	// nth write. accepted is how much was "sent"; the rest of the batch is lost.
	script func(call int, p []byte) (accepted int, err error)
}

func (c *fakeConn) Read(b []byte) (int, error) {
	<-c.closedChan()
	return 0, io.EOF
}

// closedChan returns the channel that Close closes.
func (c *fakeConn) closedChan() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.doneLocked()
}

func (c *fakeConn) doneLocked() chan struct{} {
	if c.done == nil {
		c.done = make(chan struct{})
	}
	return c.done
}

func (c *fakeConn) Write(p []byte) (int, error) {
	n, err := c.script(int(c.calls.Add(1)), p)
	if n > len(p) {
		n = len(p)
	}
	return n, err
}

func (c *fakeConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-c.doneLocked(): // already closed
	default:
		close(c.doneLocked())
	}
	return nil
}

func (c *fakeConn) LocalAddr() net.Addr              { return nil }
func (c *fakeConn) RemoteAddr() net.Addr             { return nil }
func (c *fakeConn) SetDeadline(time.Time) error      { return nil }
func (c *fakeConn) SetReadDeadline(time.Time) error  { return nil }
func (c *fakeConn) SetWriteDeadline(time.Time) error { return nil }

func eventuallyStat(t *testing.T, c *Client, what string, f func(Stats) bool) Stats {
	t.Helper()
	var s Stats
	eventually(t, 5*time.Second, what, func() bool { s = c.Stats(); return f(s) })
	return s
}

// workerAlive reports whether the client's worker goroutine is still running.
func workerAlive(c *Client) bool { return !workerExited(c) }
