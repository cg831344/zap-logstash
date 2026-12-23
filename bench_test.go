package logstash

import (
	"context"
	"net"
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

var benchSink int

func benchmarkEncode(b *testing.B, mutate func(*Config), fields []zapcore.Field) {
	b.Helper()
	cfg := testConfig("127.0.0.1:5000")
	cfg.HostIP = "172.16.1.10"
	cfg.PromoteFields = []string{"trace_id"}
	if mutate != nil {
		mutate(&cfg)
	}
	rc, err := cfg.resolve()
	if err != nil {
		b.Fatalf("resolve: %v", err)
	}
	enc := newEncoder(rc)
	ent := entry(zapcore.InfoLevel, "order created")

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf, err := enc.encodeEntry(ent, nil, fields)
		if err != nil {
			b.Fatalf("encode: %v", err)
		}
		benchSink += buf.Len()
		buf.Free()
	}
}

func BenchmarkEncodeInline(b *testing.B) {
	benchmarkEncode(b, nil, []zapcore.Field{
		zap.String("trace_id", "abc123"),
		zap.String("order_id", "123"),
		zap.Int("amount", 100),
		zap.Bool("success", true),
	})
}

func BenchmarkEncodeInlineNoFields(b *testing.B) {
	benchmarkEncode(b, nil, nil)
}

func BenchmarkEncodeObject(b *testing.B) {
	benchmarkEncode(b, func(cfg *Config) { cfg.FieldMode = FieldModeObject }, []zapcore.Field{
		zap.String("trace_id", "abc123"),
		zap.String("order_id", "123"),
		zap.Int("amount", 100),
	})
}

func BenchmarkEncodeFlat(b *testing.B) {
	benchmarkEncode(b, func(cfg *Config) { cfg.FieldMode = FieldModeFlat }, []zapcore.Field{
		zap.String("trace_id", "abc123"),
		zap.String("order_id", "123"),
		zap.Int("amount", 100),
	})
}

// parkedClient returns a client whose worker never connects, so that a
// benchmark measures the caller's path only.
func parkedClient(b *testing.B, mutate func(*Config)) *Client {
	b.Helper()
	cfg := testConfig("127.0.0.1:5000")
	cfg.QueueSize = 1 << 20 // large enough not to fill up during the benchmark
	cfg.ShutdownTimeout = 50 * time.Millisecond
	if mutate != nil {
		mutate(&cfg)
	}
	c, err := New(cfg)
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	c.writer.dial = func(ctx context.Context, _ string) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	b.Cleanup(func() { _ = c.Close() })
	return c
}

// BenchmarkWrite measures the queue alone: copying one record and enqueueing it.
func BenchmarkWrite(b *testing.B) {
	c := parkedClient(b, nil)
	w := c.WriteSyncer()
	rec := record(1)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := w.Write(rec); err != nil {
			b.Fatalf("Write: %v", err)
		}
	}
}

// BenchmarkWriteParallel measures the queue with every GOMAXPROCS goroutine
// writing at once, which is the contention the single mutex has to absorb.
func BenchmarkWriteParallel(b *testing.B) {
	c := parkedClient(b, nil)
	w := c.WriteSyncer()
	rec := record(1)

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if _, err := w.Write(rec); err != nil {
				b.Fatalf("Write: %v", err)
			}
			i++
		}
	})
}

// BenchmarkLoggerInfo measures the whole caller's path: a zap log call with
// fields, encoding, and the queue.
func BenchmarkLoggerInfo(b *testing.B) {
	c := parkedClient(b, func(cfg *Config) { cfg.PromoteFields = []string{"trace_id"} })
	logger := zap.New(c.Core(zapcore.InfoLevel))

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		logger.Info("order created",
			zap.String("trace_id", "abc123"),
			zap.String("order_id", "123"),
			zap.Int("amount", 100),
		)
	}
}

func BenchmarkLoggerInfoParallel(b *testing.B) {
	c := parkedClient(b, func(cfg *Config) { cfg.PromoteFields = []string{"trace_id"} })
	logger := zap.New(c.Core(zapcore.InfoLevel))

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			logger.Info("order created",
				zap.String("trace_id", "abc123"),
				zap.String("order_id", "123"),
				zap.Int("amount", 100),
			)
		}
	})
}
