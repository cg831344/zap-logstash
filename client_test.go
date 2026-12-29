package logstash

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestSyncWaitsForQueuedRecords(t *testing.T) {
	const inFlight, queued = 5, 20
	g := newGatedClient(t, 100, inFlight, nil)
	for i := 0; i < queued; i++ {
		writeRaw(t, g.Client, record(inFlight+i))
	}

	// Nothing can be sent while the worker is held back.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := g.SyncContext(ctx)
	if !errors.Is(err, ErrSyncTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SyncContext = %v, want ErrSyncTimeout wrapping the context error", err)
	}
	if s := g.Stats(); s.SentRecords != 0 {
		t.Fatalf("records were sent while the worker was held back: %+v", s)
	}

	g.gate.open()
	if err := g.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if s := g.Stats(); s.SentRecords != inFlight+queued {
		t.Fatalf("Sync returned before everything was written: %+v", s)
	}
	g.srv.waitLines(t, inFlight+queued, 5*time.Second)
}

func TestSyncAfterCloseReportsDiscardedRecords(t *testing.T) {
	g := newGatedClient(t, 10, 2, func(cfg *Config) { cfg.ShutdownTimeout = 100 * time.Millisecond })
	for i := 0; i < 4; i++ {
		writeRaw(t, g.Client, record(i))
	}
	if err := g.Close(); !errors.Is(err, ErrCloseTimeout) {
		t.Fatalf("Close = %v, want ErrCloseTimeout", err)
	}
	// Sync must not report success for records that were discarded.
	if err := g.Sync(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Sync after a timed-out Close = %v, want ErrClosed", err)
	}
}

func TestCloseDrainsQueuedRecords(t *testing.T) {
	const inFlight, queued = 5, 30
	g := newGatedClient(t, 50, inFlight, nil)
	for i := 0; i < queued; i++ {
		writeRaw(t, g.Client, record(inFlight+i))
	}

	done := make(chan error, 1)
	go func() { done <- g.Close() }()
	select {
	case err := <-done:
		t.Fatalf("Close returned before the queue was drained: %v", err)
	case <-time.After(150 * time.Millisecond):
	}

	g.gate.open()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Close did not return")
	}

	s := g.Stats()
	if s.SentRecords != inFlight+queued || s.QueueLength != 0 || s.DroppedShutdown != 0 {
		t.Fatalf("the queue was not drained: %+v", s)
	}
	if !workerExited(g.Client) {
		t.Fatalf("the worker is still running after Close")
	}
	g.srv.waitLines(t, inFlight+queued, 5*time.Second)

	// Closed means closed: no new records are accepted.
	if _, err := g.WriteSyncer().Write(record(99)); !errors.Is(err, ErrClosed) {
		t.Fatalf("Write after Close = %v, want ErrClosed", err)
	}
}

func TestCloseTimesOutAndDiscards(t *testing.T) {
	const inFlight, queued = 5, 30
	g := newGatedClient(t, 50, inFlight, func(cfg *Config) {
		cfg.ShutdownTimeout = 200 * time.Millisecond
	})
	for i := 0; i < queued; i++ {
		writeRaw(t, g.Client, record(inFlight+i))
	}

	start := time.Now()
	err := g.Close()
	elapsed := time.Since(start)

	if !errors.Is(err, ErrCloseTimeout) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close = %v, want ErrCloseTimeout wrapping the context error", err)
	}
	if elapsed < 200*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("Close returned after %v, want about the shutdown timeout", elapsed)
	}
	if !workerExited(g.Client) {
		t.Fatalf("the worker must be stopped when Close times out")
	}
	s := g.Stats()
	if s.DroppedShutdown != inFlight+queued || s.QueueLength != 0 {
		t.Fatalf("the remaining records must be discarded and counted: %+v", s)
	}

	// Later calls return the same outcome without waiting again.
	start = time.Now()
	if err := g.Close(); !errors.Is(err, ErrCloseTimeout) {
		t.Fatalf("second Close = %v, want ErrCloseTimeout", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("a repeated Close must return at once")
	}
}

func TestCloseIsIdempotentAndConcurrent(t *testing.T) {
	c, _ := newTestClient(t, nil)
	writeRaw(t, c, record(1))

	const callers = 16
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- c.Close()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Close = %v", err)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatalf("repeated Close = %v", err)
	}
}

func TestConcurrentWriteSyncClose(t *testing.T) {
	c, srv := newTestClient(t, func(cfg *Config) {
		cfg.QueueFullPolicy = QueueFullBlock
		cfg.QueueSize = 50
		cfg.EnqueueTimeout = 20 * time.Millisecond
		cfg.ShutdownTimeout = 2 * time.Second
	})

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; ; i++ {
				if workerExited(c) {
					return
				}
				c.WriteSyncer().Write(record(w*1000000 + i))
				if i%64 == 0 {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
					_ = c.SyncContext(ctx) // ErrSyncTimeout is fine here
					cancel()
				}
			}
		}(w)
	}
	for i := 0; i < 100; i++ {
		c.Stats()
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	wg.Wait()

	// Whatever was delivered is intact.
	for _, line := range srv.linesStable(t, 200*time.Millisecond) {
		if !json.Valid([]byte(line)) {
			t.Fatalf("a corrupted line reached the server: %q", line)
		}
	}
	s := c.Stats()
	if s.SentRecords+s.DroppedQueueFull+s.DroppedShutdown != s.Enqueued {
		t.Fatalf("records are unaccounted for: %+v", s)
	}
}

func TestCloseInterruptsDialWriteAndBackoff(t *testing.T) {
	const shutdown = 200 * time.Millisecond
	cases := []struct {
		name  string
		setup func(t *testing.T, c *Client)
	}{
		{"dial", func(t *testing.T, c *Client) {
			gate := newDialGate()
			c.writer.dial = gate.wrap(c.writer.dial)
		}},
		{"write", func(t *testing.T, c *Client) {
			// Nobody reads the other end: the write blocks until its deadline,
			// which is far away.
			workerEnd, _ := net.Pipe()
			c.writer.dial = func(context.Context, string) (net.Conn, error) { return workerEnd, nil }
		}},
		{"backoff", func(t *testing.T, c *Client) {
			// Every write fails, and the retry is a long way off.
			c.writer.dial = func(context.Context, string) (net.Conn, error) {
				return &fakeConn{script: func(int, []byte) (int, error) { return 0, io.ErrClosedPipe }}, nil
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := newTestClient(t, func(cfg *Config) {
				cfg.ShutdownTimeout = shutdown
				cfg.WriteTimeout = time.Hour
				cfg.ReconnectInterval = time.Hour
				cfg.ReconnectMaxInterval = time.Hour
			})
			tc.setup(t, c)
			writeRaw(t, c, record(1))
			time.Sleep(50 * time.Millisecond) // let the worker reach the blocking step

			start := time.Now()
			if err := c.Close(); !errors.Is(err, ErrCloseTimeout) {
				t.Fatalf("Close = %v, want ErrCloseTimeout", err)
			}
			if elapsed := time.Since(start); elapsed > 5*shutdown {
				t.Fatalf("Close took %v; the blocked %s was not interrupted", elapsed, tc.name)
			}
			if !workerExited(c) {
				t.Fatalf("the worker goroutine outlived Close")
			}
		})
	}
}

func TestNoGoroutineLeak(t *testing.T) {
	srv := newLineServer(t)

	// Warm up once, so that lazily started runtime goroutines do not count.
	c, err := New(testConfig(srv.addr))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	writeRaw(t, c, record(0))
	c.Sync()
	c.Close()
	baseline := runtime.NumGoroutine()

	for i := 0; i < 20; i++ {
		c, err := New(testConfig(srv.addr))
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		// Each client also reconnects at least once.
		srv.setHandler(func(conn net.Conn) { conn.Close() })
		writeRaw(t, c, record(i))
		time.Sleep(5 * time.Millisecond)
		srv.setHandler(nil)
		writeRaw(t, c, record(i))
		if err := c.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if err := c.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
	expectGoroutinesBackTo(t, baseline)
}

func TestLoggerShutdownOrder(t *testing.T) {
	c, srv := newTestClient(t, func(cfg *Config) {
		cfg.PromoteFields = []string{"trace_id"}
		cfg.FlushInterval = 10 * time.Second // only Sync gets the record out
	})
	logger := zap.New(c.Core(zapcore.InfoLevel))

	logger.Info("order created",
		zap.String("trace_id", "abc123"),
		zap.String("order_id", "123"),
		zap.Int("amount", 100),
	)
	logger.With(zap.String("tenant", "acme")).Warn("slow query", zap.Duration("took", 2*time.Second))

	// The documented order: stop logging, Sync through the logger, then Close.
	if err := logger.Sync(); err != nil {
		t.Fatalf("logger.Sync: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	lines := srv.waitLines(t, 2, 5*time.Second)
	first := decodeLine(t, lines[0]+"\n")
	if first["level"] != "INFO" || first["trace_id"] != "abc123" || first["message"] != "order created amount=100 order_id=123" {
		t.Fatalf("unexpected record: %v", first)
	}
	second := decodeLine(t, lines[1]+"\n")
	if second["level"] != "WARN" || second["message"] != `slow query tenant=acme took=2s` {
		t.Fatalf("unexpected record: %v", second)
	}

	// Sync after Close is a misuse, but with nothing outstanding it is a
	// harmless no-op; it must not hang or panic.
	if err := logger.Sync(); err != nil {
		t.Fatalf("logger.Sync after Close = %v, want nil", err)
	}
}

func TestCoreRespectsLevel(t *testing.T) {
	c, _ := newTestClient(t, nil)
	logger := c.NewLogger(zapcore.WarnLevel)

	logger.Debug("hidden")
	logger.Info("hidden")
	if s := c.Stats(); s.Enqueued != 0 {
		t.Fatalf("records below the level were queued: %+v", s)
	}
	logger.Warn("shown")
	if s := c.Stats(); s.Enqueued != 1 {
		t.Fatalf("record at the level was not queued: %+v", s)
	}
}

func TestCoreDefaultLevelAndPerCoreLevel(t *testing.T) {
	c, _ := newTestClient(t, func(cfg *Config) { cfg.Level = zapcore.ErrorLevel })
	if c.Core(nil).Enabled(zapcore.WarnLevel) || !c.Core(nil).Enabled(zapcore.ErrorLevel) {
		t.Fatalf("a nil level must fall back to Config.Level")
	}
	if !c.Core(zapcore.DebugLevel).Enabled(zapcore.DebugLevel) {
		t.Fatalf("an explicit level must override Config.Level")
	}
	if c.Core(zapcore.InfoLevel).Enabled(zapcore.DebugLevel) {
		t.Fatalf("the explicit level is not applied")
	}
}

func TestCoreCanBeTeedWithAnotherCore(t *testing.T) {
	c, srv := newTestClient(t, nil)
	var console strings.Builder
	logger := zap.New(zapcore.NewTee(
		c.Core(zapcore.InfoLevel),
		zapcore.NewCore(zapcore.NewConsoleEncoder(zapcore.EncoderConfig{MessageKey: "msg"}), zapcore.AddSync(&console), zapcore.InfoLevel),
	))
	logger.Info("both")
	logger.Sync()
	c.Close()

	if !strings.Contains(console.String(), "both") {
		t.Fatalf("the other core did not receive the record: %q", console.String())
	}
	srv.waitLines(t, 1, 5*time.Second)
}

func TestNewLoggerWithCaller(t *testing.T) {
	// The default encoder config names the caller field, so zap.AddCaller
	// alone gets the call site into the record.
	c, srv := newTestClient(t, nil)
	logger := c.NewLogger(zapcore.InfoLevel, zap.AddCaller())

	_, _, logLine, _ := runtime.Caller(0)
	logger.Info("with caller") // must stay on the line right below the Caller call
	logLine++

	if err := logger.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	m := decodeLine(t, srv.waitLines(t, 1, 5*time.Second)[0]+"\n")
	// The short form keeps the package directory: "dir/client_test.go:385".
	if caller, _ := m["caller"].(string); !strings.HasSuffix(caller, fmt.Sprintf("client_test.go:%d", logLine)) {
		t.Fatalf("caller = %q, want it to end with client_test.go:%d", caller, logLine)
	}
}

func TestPanicLevelFlushesWithoutSync(t *testing.T) {
	// Logging at panic level (or fatal level, which would exit the test
	// process) must not leave the record waiting for the flush interval: the
	// process is about to stop.
	c, srv := newTestClient(t, func(cfg *Config) { cfg.FlushInterval = 10 * time.Second })
	logger := c.NewLogger(zapcore.InfoLevel)

	defer func() {
		if r := recover(); r != "boom" {
			t.Fatalf("panic level did not panic with the message, got %v", r)
		}
		// Without a Sync from the core, the record would only be sent after
		// the flush interval, long after the panic unwound.
		lines := srv.waitLines(t, 1, 2*time.Second)
		if m := decodeLine(t, lines[0]+"\n"); m["level"] != "PANIC" {
			t.Fatalf("unexpected record: %v", m)
		}
		if s := c.Stats(); s.SentRecords != 1 {
			t.Fatalf("the record was not sent before the panic: %+v", s)
		}
	}()
	logger.Log(zapcore.PanicLevel, "boom")
}

func TestDisableExitSync(t *testing.T) {
	// With the exit sync turned off, a panic-level entry is queued and nothing
	// more: the log call does not wait for the send.
	c, srv := newTestClient(t, func(cfg *Config) {
		cfg.FlushInterval = 10 * time.Second // only an explicit Sync gets the record out
		cfg.DisableExitSync = true
	})
	logger := c.NewLogger(zapcore.InfoLevel)

	defer func() {
		if r := recover(); r != "boom" {
			t.Fatalf("panic level did not panic with the message, got %v", r)
		}
		if s := c.Stats(); s.Enqueued != 1 || s.SentRecords != 0 {
			t.Fatalf("unexpected stats after the log call: %+v", s)
		}
		if err := c.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		lines := srv.waitLines(t, 1, 2*time.Second)
		if m := decodeLine(t, lines[0]+"\n"); m["level"] != "PANIC" {
			t.Fatalf("unexpected record: %v", m)
		}
	}()
	logger.Log(zapcore.PanicLevel, "boom")
}

func TestIntegrationLogstash(t *testing.T) {
	addr := os.Getenv("ZAP_LOGSTASH_ADDR")
	if addr == "" {
		t.Skip("set ZAP_LOGSTASH_ADDR=host:port to run against a real Logstash TCP input")
	}
	cfg := DefaultConfig()
	cfg.Address = addr
	cfg.AppName = "zap-logstash-integration"
	cfg.PromoteFields = []string{"trace_id"}
	c, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	logger := c.NewLogger(zapcore.InfoLevel)
	logger.Info("integration check", zap.String("trace_id", "it-1"), zap.Int("attempt", 1))
	if err := logger.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	s := c.Stats()
	if s.SentRecords != 1 || s.WriteErrors != 0 {
		t.Fatalf("the record was not handed to Logstash cleanly: %+v", s)
	}
}
