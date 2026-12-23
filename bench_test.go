package logstash

import (
	"context"
	"fmt"
	"io"
	"net"
	"sort"
	"sync"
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

// benchRecord is a typical record of about 200 bytes.
var benchRecord = []byte(`{"@timestamp":"2026-12-23T15:00:00.123+08:00","level":"INFO","appname":"order-service","hostip":"172.16.1.10","trace_id":"abc123","message":"order created amount=100 customer_name="Zhang San" order_id=123 success=true"}` + "\n")

// newSinkServer starts a local TCP server that reads everything its clients
// send and discards it, so that a benchmark measures the client and not the
// peer. It returns the server's address.
func newSinkServer(b *testing.B) string {
	b.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatalf("listen: %v", err)
	}
	b.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				_, _ = io.Copy(io.Discard, conn)
			}()
		}
	}()
	return ln.Addr().String()
}

// loopbackClient returns a client that sends to a local sink server as fast as
// it can. Nothing is dropped: a writer waits for room in the queue, so the
// rate of the loop below is the throughput of the whole path from Write to the
// socket, not the speed of the caller.
func loopbackClient(b *testing.B, mutate func(*Config)) *Client {
	b.Helper()
	cfg := testConfig(newSinkServer(b))
	cfg.QueueFullPolicy = QueueFullBlock
	cfg.EnqueueTimeout = time.Hour
	cfg.MaxQueueBytes = 1 << 30 // the record count stays the only limit
	cfg.SyncTimeout = time.Minute
	cfg.ShutdownTimeout = time.Minute
	if mutate != nil {
		mutate(&cfg)
	}
	c, err := New(cfg)
	if err != nil {
		b.Fatalf("New: %v", err)
	}
	b.Cleanup(func() { _ = c.Close() })
	return c
}

// finishLoopback waits until the last record has reached the socket, so that
// none is carried over into the next round, and reports the throughput. The
// benchmark timer must still be running.
func finishLoopback(b *testing.B, c *Client) {
	b.Helper()
	if err := c.Sync(); err != nil {
		b.Fatalf("Sync: %v", err)
	}
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "records/s")
	if s := c.Stats(); s.DroppedQueueFull+s.DroppedOldest+s.DroppedOversize != 0 {
		b.Fatalf("records were dropped, so the rate is not the throughput: %+v", s)
	}
}

// BenchmarkTCPWriteLoopback measures the transport end to end over the
// loopback interface with the default batching: one caller writing records,
// the queue, batches of 100 records, and the writes to a local TCP server.
// The figure is an upper bound: a real Logstash reads more slowly than a sink,
// and the network adds its own delay.
func BenchmarkTCPWriteLoopback(b *testing.B) {
	c := loopbackClient(b, nil)
	w := c.WriteSyncer()

	b.SetBytes(int64(len(benchRecord)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := w.Write(benchRecord); err != nil {
			b.Fatalf("Write: %v", err)
		}
	}
	finishLoopback(b, c)
}

// BenchmarkBatchSizes measures the throughput for several batch sizes, and how
// long a single Write waits when the queue is full. Each Write is timed
// separately, which costs two clock readings per call and adds a few percent
// to the percentiles.
func BenchmarkBatchSizes(b *testing.B) {
	for _, size := range []int{1, 10, 100, 1000} {
		b.Run(fmt.Sprintf("batch=%d", size), func(b *testing.B) {
			c := loopbackClient(b, func(cfg *Config) { cfg.BatchSize = size })
			w := c.WriteSyncer()

			latencies := make([]time.Duration, 0, 1<<16)
			b.SetBytes(int64(len(benchRecord)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				start := time.Now()
				if _, err := w.Write(benchRecord); err != nil {
					b.Fatalf("Write: %v", err)
				}
				latencies = append(latencies, time.Since(start))
			}
			finishLoopback(b, c)
			reportPercentiles(b, latencies)
		})
	}
}

// BenchmarkConcurrentProducers measures the same path with several goroutines
// logging at once, which is the contention the queue's mutex has to absorb.
func BenchmarkConcurrentProducers(b *testing.B) {
	for _, producers := range []int{1, 4, 16, 64} {
		b.Run(fmt.Sprintf("producers=%d", producers), func(b *testing.B) {
			c := loopbackClient(b, nil)
			w := c.WriteSyncer()

			b.SetBytes(int64(len(benchRecord)))
			b.ResetTimer()
			perProducer := (b.N + producers - 1) / producers
			var wg sync.WaitGroup
			for p := 0; p < producers; p++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < perProducer; i++ {
						if _, err := w.Write(benchRecord); err != nil {
							b.Errorf("Write: %v", err)
							return
						}
					}
				}()
			}
			wg.Wait()
			finishLoopback(b, c)
		})
	}
}

// reportPercentiles reports the median and the 99th percentile of a sample of
// Write latencies.
func reportPercentiles(b *testing.B, sample []time.Duration) {
	b.Helper()
	if len(sample) == 0 {
		return
	}
	sort.Slice(sample, func(i, j int) bool { return sample[i] < sample[j] })
	at := func(q float64) float64 {
		return float64(sample[int(q*float64(len(sample)-1))])
	}
	b.ReportMetric(at(0.50), "p50-ns")
	b.ReportMetric(at(0.99), "p99-ns")
}
