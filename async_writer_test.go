package logstash

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestWriteReturnsBeforeAnyTCPWrite(t *testing.T) {
	// Nothing listens on this address, so every dial is refused and nothing
	// can ever be written.
	c, _ := newTestClient(t, func(cfg *Config) {
		cfg.Address = freeAddr(t)
		cfg.ShutdownTimeout = 100 * time.Millisecond
	})

	const n = 2000
	start := time.Now()
	for i := 0; i < n; i++ {
		writeRaw(t, c, record(i))
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("%d writes took %v; Write must not wait for the network", n, elapsed)
	}

	s := c.Stats()
	if s.Enqueued != n || s.SentRecords != 0 || s.Connected {
		t.Fatalf("unexpected stats after queuing without a server: %+v", s)
	}

	// The worker keeps retrying in the background and reports why. A failed
	// dial is not a write error: nothing was ever written.
	s = eventuallyStat(t, c, "reconnect attempts", func(s Stats) bool { return s.Reconnects >= 2 })
	if s.SentRecords != 0 || s.LastError == "" {
		t.Fatalf("unexpected stats after failed dials: %+v", s)
	}
	if s.WriteErrors != 0 || s.RetriedBatches != 0 {
		t.Fatalf("a failed dial must not be counted as a write error: %+v", s)
	}
}

func TestWriteCopiesInputBuffer(t *testing.T) {
	c, srv := newTestClient(t, nil)

	buf := record(1)
	n, err := c.WriteSyncer().Write(buf)
	if err != nil || n != len(buf) {
		t.Fatalf("Write = %d, %v", n, err)
	}
	// Zap recycles its buffer as soon as Write returns.
	for i := range buf {
		buf[i] = 'x'
	}

	lines := srv.waitLines(t, 1, 5*time.Second)
	if lines[0] != `{"id":1}` {
		t.Fatalf("received %q, the record was not copied", lines[0])
	}
}

func TestConcurrentWritersLoseNothing(t *testing.T) {
	const workers, perWorker = 8, 500
	const total = workers * perWorker

	// The queue is smaller than the load, so writers block and wait for the
	// worker; nothing may be lost or interleaved.
	c, srv := newTestClient(t, func(cfg *Config) {
		cfg.QueueFullPolicy = QueueFullBlock
		cfg.QueueSize = 100
		cfg.BatchSize = 7
	})

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				rec := record(w*perWorker + i)
				if n, err := c.WriteSyncer().Write(rec); err != nil || n != len(rec) {
					t.Errorf("Write = %d, %v", n, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	if err := c.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	s := c.Stats()
	if s.Enqueued != total || s.SentRecords != total || s.DroppedQueueFull != 0 || s.DroppedOldest != 0 {
		t.Fatalf("records were lost on the way: %+v", s)
	}
	if s.SentBatches == 0 || s.SentBatches > total {
		t.Fatalf("unexpected batch count: %+v", s)
	}

	lines := srv.waitLines(t, total, 5*time.Second)
	if _, truncated, _ := srv.snapshot(); truncated != 0 {
		t.Fatalf("%d lines arrived without a line break", truncated)
	}
	want := make([]int, total)
	for i := range want {
		want[i] = i
	}
	expectIDs(t, lines, want...)
}

func TestQueueFullDropNewest(t *testing.T) {
	const inFlight, queueSize, extra = 4, 10, 6
	g := newGatedClient(t, queueSize, inFlight, nil)

	// The worker holds inFlight records and cannot take more; the queue fills up.
	for i := 0; i < queueSize+extra; i++ {
		writeRaw(t, g.Client, record(inFlight+i))
	}

	s := g.Stats()
	if s.DroppedQueueFull != extra {
		t.Fatalf("DroppedQueueFull = %d, want %d", s.DroppedQueueFull, extra)
	}
	if s.Enqueued != inFlight+queueSize || s.QueueLength != queueSize || s.DroppedOldest != 0 {
		t.Fatalf("unexpected stats: %+v", s)
	}

	g.gate.open()
	if err := g.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	lines := g.srv.waitLines(t, inFlight+queueSize, 5*time.Second)

	// The newest records were the ones dropped.
	want := make([]int, inFlight+queueSize)
	for i := range want {
		want[i] = i
	}
	expectIDs(t, lines, want...)
	if got := len(g.srv.linesStable(t, 100*time.Millisecond)); got != inFlight+queueSize {
		t.Fatalf("received %d lines, the dropped records were sent too", got)
	}
}

func TestQueueFullDropOldest(t *testing.T) {
	const inFlight, queueSize = 4, 10
	g := newGatedClient(t, queueSize, inFlight, func(cfg *Config) {
		cfg.QueueFullPolicy = QueueFullDropOldest
	})

	for i := 0; i < queueSize; i++ {
		writeRaw(t, g.Client, record(inFlight+i)) // ids 4..13 are queued
	}
	writeRaw(t, g.Client, record(99)) // evicts id 4, the oldest queued record

	s := g.Stats()
	if s.DroppedOldest != 1 || s.DroppedQueueFull != 0 {
		t.Fatalf("unexpected drop counters: %+v", s)
	}
	if s.Enqueued != inFlight+queueSize+1 || s.QueueLength != queueSize {
		t.Fatalf("unexpected stats: %+v", s)
	}

	g.gate.open()
	// One queued record was evicted, so Sync reports that not everything
	// queued before it was sent.
	if err := g.Sync(); !errors.Is(err, ErrSyncDropped) {
		t.Fatalf("Sync = %v, want ErrSyncDropped", err)
	}
	// One fewer record arrives.
	lines := g.srv.waitLines(t, inFlight+queueSize, 5*time.Second)

	want := []int{0, 1, 2, 3, 99}
	for id := inFlight + 1; id < inFlight+queueSize; id++ {
		want = append(want, id)
	}
	expectIDs(t, lines, want...)
}

func TestQueueFullBlockWaitsForRoom(t *testing.T) {
	const inFlight, queueSize = 4, 10
	g := newGatedClient(t, queueSize, inFlight, func(cfg *Config) {
		cfg.QueueFullPolicy = QueueFullBlock
		cfg.EnqueueTimeout = 10 * time.Second
	})
	for i := 0; i < queueSize; i++ {
		writeRaw(t, g.Client, record(inFlight+i))
	}

	// This write has to wait: the queue is full and the worker is held back.
	done := make(chan error, 1)
	go func() {
		_, err := g.WriteSyncer().Write(record(99))
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("Write returned while the queue was full: %v", err)
	case <-time.After(150 * time.Millisecond):
	}

	g.gate.open()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("blocked Write = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Write did not resume once the queue had room")
	}

	if err := g.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	lines := g.srv.waitLines(t, inFlight+queueSize+1, 5*time.Second)
	want := make([]int, 0, inFlight+queueSize+1)
	for i := 0; i < inFlight+queueSize; i++ {
		want = append(want, i)
	}
	expectIDs(t, lines, append(want, 99)...)
	if s := g.Stats(); s.DroppedQueueFull != 0 {
		t.Fatalf("nothing should be dropped when room arrives in time: %+v", s)
	}
}

func TestQueueFullBlockTimesOut(t *testing.T) {
	const inFlight, queueSize = 4, 10
	const timeout = 60 * time.Millisecond
	g := newGatedClient(t, queueSize, inFlight, func(cfg *Config) {
		cfg.QueueFullPolicy = QueueFullBlock
		cfg.EnqueueTimeout = timeout
	})
	for i := 0; i < queueSize; i++ {
		writeRaw(t, g.Client, record(inFlight+i))
	}

	rec := record(99)
	start := time.Now()
	n, err := g.WriteSyncer().Write(rec)
	elapsed := time.Since(start)

	if err != nil || n != len(rec) {
		t.Fatalf("a timed-out block must still report the record as written, got %d, %v", n, err)
	}
	if elapsed < timeout {
		t.Fatalf("Write returned after %v, before EnqueueTimeout %v", elapsed, timeout)
	}
	if s := g.Stats(); s.DroppedQueueFull != 1 || s.Enqueued != inFlight+queueSize {
		t.Fatalf("unexpected stats: %+v", s)
	}

	g.gate.open()
	if err := g.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	lines := g.srv.waitLines(t, inFlight+queueSize, 5*time.Second)
	for _, id := range ids(t, lines) {
		if id == 99 {
			t.Fatalf("the record dropped after the timeout was sent")
		}
	}
}

func TestQueueByteLimitDropsNewest(t *testing.T) {
	// Ten records of 1000 bytes fit the budget; QueueSize is far from reached,
	// so only the bytes can stop a record.
	const inFlight, budget, recordSize = 4, 10_000, 1000
	g := newGatedClient(t, 100, inFlight, func(cfg *Config) { cfg.MaxQueueBytes = budget })

	for i := 0; i < 12; i++ {
		writeRaw(t, g.Client, paddedRecord(t, 100+i, recordSize))
	}

	s := g.Stats()
	if s.DroppedQueueFull != 2 || s.Enqueued != inFlight+10 {
		t.Fatalf("unexpected drop counters: %+v", s)
	}
	if s.QueueLength != 10 || s.QueueBytes != budget || s.QueueCapacityBytes != budget {
		t.Fatalf("unexpected queue usage: %+v", s)
	}
	if s.DroppedBytes != 2*recordSize {
		t.Fatalf("DroppedBytes = %d, want %d", s.DroppedBytes, 2*recordSize)
	}

	g.gate.open()
	if err := g.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	// The first ten queued records arrived, whole.
	lines := g.srv.waitLines(t, inFlight+10, 5*time.Second)
	want := []int{0, 1, 2, 3}
	for i := 0; i < 10; i++ {
		want = append(want, 100+i)
	}
	expectIDs(t, lines, want...)
}

func TestQueueByteLimitDropOldestEvictsSeveral(t *testing.T) {
	const inFlight, budget = 4, 4000
	g := newGatedClient(t, 100, inFlight, func(cfg *Config) {
		cfg.QueueFullPolicy = QueueFullDropOldest
		cfg.MaxQueueBytes = budget
	})
	for i := 0; i < 3; i++ {
		writeRaw(t, g.Client, paddedRecord(t, 10+i, 1000)) // 3000 bytes queued
	}
	// Two records have to go before this one fits: 1000 + 2500 is within the
	// budget, 2000 + 2500 is not.
	writeRaw(t, g.Client, paddedRecord(t, 99, 2500))

	s := g.Stats()
	if s.DroppedOldest != 2 || s.DroppedQueueFull != 0 || s.DroppedBytes != 2000 {
		t.Fatalf("unexpected drop counters: %+v", s)
	}
	if s.QueueLength != 2 || s.QueueBytes != 3500 {
		t.Fatalf("unexpected queue usage: %+v", s)
	}

	g.gate.open()
	if err := g.Sync(); !errors.Is(err, ErrSyncDropped) {
		t.Fatalf("Sync = %v, want ErrSyncDropped for the evicted records", err)
	}
	lines := g.srv.waitLines(t, inFlight+2, 5*time.Second)
	expectIDs(t, lines, 0, 1, 2, 3, 12, 99)
}

func TestQueueByteLimitBlockTimesOut(t *testing.T) {
	const inFlight, budget, timeout = 4, 2000, 60 * time.Millisecond
	g := newGatedClient(t, 100, inFlight, func(cfg *Config) {
		cfg.QueueFullPolicy = QueueFullBlock
		cfg.MaxQueueBytes = budget
		cfg.EnqueueTimeout = timeout
	})
	writeRaw(t, g.Client, paddedRecord(t, 10, 1500))

	// The queue has 99 free slots, but a second record of this size does not
	// fit the budget while the worker is held back.
	rec := paddedRecord(t, 99, 1500)
	start := time.Now()
	n, err := g.WriteSyncer().Write(rec)
	if err != nil || n != len(rec) {
		t.Fatalf("a timed-out block must still report the record as written, got %d, %v", n, err)
	}
	if elapsed := time.Since(start); elapsed < timeout {
		t.Fatalf("Write returned after %v, before EnqueueTimeout %v", elapsed, timeout)
	}
	if s := g.Stats(); s.DroppedQueueFull != 1 || s.Enqueued != inFlight+1 || s.QueueBytes != 1500 {
		t.Fatalf("unexpected stats: %+v", s)
	}

	g.gate.open()
	if err := g.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	for _, id := range ids(t, g.srv.waitLines(t, inFlight+1, 5*time.Second)) {
		if id == 99 {
			t.Fatalf("the record dropped after the timeout was sent")
		}
	}
}

func TestRecordAboveMaxQueueBytesIsDropped(t *testing.T) {
	// A record can be within MaxRecordBytes and still be too large for the
	// queue. Block must not wait for room that can never appear.
	c, srv := newTestClient(t, func(cfg *Config) {
		cfg.MaxQueueBytes = 500
		cfg.QueueFullPolicy = QueueFullBlock
		cfg.EnqueueTimeout = time.Minute
	})

	rec := paddedRecord(t, 1, 501)
	start := time.Now()
	n, err := c.WriteSyncer().Write(rec)
	if err != nil || n != len(rec) {
		t.Fatalf("Write = %d, %v, want %d, <nil>", n, err, len(rec))
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("a record above the byte budget blocked for %v", elapsed)
	}
	writeRaw(t, c, paddedRecord(t, 2, 500)) // exactly the budget

	if err := c.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	s := c.Stats()
	if s.DroppedOversize != 1 || s.Enqueued != 1 || s.SentRecords != 1 || s.DroppedBytes != 501 {
		t.Fatalf("unexpected stats: %+v", s)
	}
	expectIDs(t, srv.waitLines(t, 1, 5*time.Second), 2)
}

func TestStatsTrackBytes(t *testing.T) {
	const inFlight, queued, recordSize = 4, 10, 1000
	g := newGatedClient(t, 100, inFlight, func(cfg *Config) { cfg.MaxQueueBytes = 1 << 20 })
	for i := 0; i < queued; i++ {
		writeRaw(t, g.Client, paddedRecord(t, inFlight+i, recordSize))
	}

	// The worker holds the in-flight batch; the rest waits in the queue. The
	// in-flight records are the short ones newGatedClient queued.
	inFlightBytes := 0
	for i := 0; i < inFlight; i++ {
		inFlightBytes += len(record(i))
	}
	s := g.Stats()
	if s.QueueLength != queued || s.QueueBytes != queued*recordSize {
		t.Fatalf("unexpected queue usage: %+v", s)
	}
	if s.InFlightBytes != uint64(inFlightBytes) {
		t.Fatalf("InFlightBytes = %d, want %d", s.InFlightBytes, inFlightBytes)
	}
	if s.QueueCapacityBytes != 1<<20 || s.DroppedBytes != 0 {
		t.Fatalf("unexpected byte counters: %+v", s)
	}

	g.gate.open()
	if err := g.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	s = g.Stats()
	if s.QueueBytes != 0 || s.InFlightBytes != 0 {
		t.Fatalf("bytes were left behind after everything was sent: %+v", s)
	}
	if s.SentBytes != uint64(inFlightBytes+queued*recordSize) {
		t.Fatalf("SentBytes = %d, want %d", s.SentBytes, inFlightBytes+queued*recordSize)
	}
}

func TestStatsBytesAfterShutdownDiscard(t *testing.T) {
	const inFlight, queued, recordSize = 4, 10, 1000
	g := newGatedClient(t, 100, inFlight, func(cfg *Config) {
		cfg.ShutdownTimeout = 100 * time.Millisecond
		cfg.MaxQueueBytes = 1 << 20
	})
	for i := 0; i < queued; i++ {
		writeRaw(t, g.Client, paddedRecord(t, inFlight+i, recordSize))
	}
	if err := g.Close(); !errors.Is(err, ErrCloseTimeout) {
		t.Fatalf("Close = %v, want ErrCloseTimeout", err)
	}

	// The batch in flight and the queue are both discarded and both counted.
	inFlightBytes := 0
	for i := 0; i < inFlight; i++ {
		inFlightBytes += len(record(i))
	}
	s := g.Stats()
	if s.DroppedShutdown != inFlight+queued || s.DroppedBytes != uint64(inFlightBytes+queued*recordSize) {
		t.Fatalf("unexpected drop counters: %+v", s)
	}
	if s.QueueBytes != 0 || s.InFlightBytes != 0 {
		t.Fatalf("bytes were left behind after the discard: %+v", s)
	}
}

func TestBatchSentWhenFull(t *testing.T) {
	dial, writes := pipeConn(t)
	c, _ := newTestClient(t, func(cfg *Config) {
		cfg.BatchSize = 5
		cfg.FlushInterval = 10 * time.Second // far longer than the test
	})
	c.writer.dial = dial

	for i := 0; i < 5; i++ {
		writeRaw(t, c, record(i))
	}
	w := nextWrite(t, writes) // must not wait for the flush interval
	if got := countLines(w); got != 5 {
		t.Fatalf("a full batch of 5 records arrived as %d lines", got)
	}
}

func TestBatchLimitedByBytes(t *testing.T) {
	dial, writes := pipeConn(t)
	c, _ := newTestClient(t, func(cfg *Config) {
		cfg.BatchSize = 100
		cfg.MaxBatchBytes = 2500
		cfg.FlushInterval = 100 * time.Millisecond // for the last record, which has nothing left to join
	})
	c.writer.dial = dial

	const recordSize = 1000
	for i := 0; i < 5; i++ {
		writeRaw(t, c, paddedRecord(t, i, recordSize))
	}

	// Two records fit in 2500 bytes; the third does not.
	for i, want := range []int{2, 2, 1} {
		w := nextWrite(t, writes)
		if got := countLines(w); got != want {
			t.Fatalf("write %d carries %d records, want %d", i, got, want)
		}
		if len(w) > 2500 {
			t.Fatalf("write %d is %d bytes, above MaxBatchBytes", i, len(w))
		}
	}
}

func TestBatchSentAfterFlushInterval(t *testing.T) {
	const interval = 150 * time.Millisecond
	dial, writes := pipeConn(t)
	c, _ := newTestClient(t, func(cfg *Config) {
		cfg.BatchSize = 100 // not reached
		cfg.FlushInterval = interval
	})
	c.writer.dial = dial

	start := time.Now()
	for i := 0; i < 3; i++ {
		writeRaw(t, c, record(i))
	}
	w := nextWrite(t, writes)
	elapsed := time.Since(start)

	if got := countLines(w); got != 3 {
		t.Fatalf("the flushed batch carries %d records, want 3", got)
	}
	if elapsed < interval {
		t.Fatalf("an incomplete batch was sent after %v, before the flush interval %v", elapsed, interval)
	}
}

func TestRecordAboveMaxBatchBytesIsSentAlone(t *testing.T) {
	dial, writes := pipeConn(t)
	c, _ := newTestClient(t, func(cfg *Config) {
		cfg.MaxBatchBytes = 500
		cfg.FlushInterval = 20 * time.Millisecond
	})
	c.writer.dial = dial

	writeRaw(t, c, paddedRecord(t, 1, 100))
	writeRaw(t, c, paddedRecord(t, 2, 800)) // above MaxBatchBytes on its own
	writeRaw(t, c, paddedRecord(t, 3, 100))

	for i, wantSize := range []int{100, 800, 100} {
		w := nextWrite(t, writes)
		if len(w) != wantSize || countLines(w) != 1 {
			t.Fatalf("write %d is %d bytes in %d lines, want one record of %d bytes",
				i, len(w), countLines(w), wantSize)
		}
	}
}

func TestRecordsAreWholeLines(t *testing.T) {
	c, srv := newTestClient(t, nil)
	w := c.WriteSyncer()

	inputs := []string{
		`{"a":1}` + "\n",
		`{"a":2}` + "\n\n", // repeated line break
		`{"a":3}` + "\r\n", // CRLF
		`{"a":4}`,          // no line break
		"\n",               // empty record
		"",                 // empty record
		`{"a":5}` + "\r\n\r\n",
	}
	for _, in := range inputs {
		if n, err := w.Write([]byte(in)); err != nil || n != len(in) {
			t.Fatalf("Write(%q) = %d, %v", in, n, err)
		}
	}
	if err := c.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	lines := srv.waitLines(t, 5, 5*time.Second)
	lines = srv.linesStable(t, 100*time.Millisecond)
	want := []string{`{"a":1}`, `{"a":2}`, `{"a":3}`, `{"a":4}`, `{"a":5}`}
	if strings.Join(lines, "|") != strings.Join(want, "|") {
		t.Fatalf("received %q, want %q", lines, want)
	}
	if _, truncated, _ := srv.snapshot(); truncated != 0 {
		t.Fatalf("%d lines arrived without a line break", truncated)
	}
}

func TestOversizeRecordDropped(t *testing.T) {
	c, srv := newTestClient(t, func(cfg *Config) {
		cfg.MaxRecordBytes = 200
	})

	writeRaw(t, c, paddedRecord(t, 1, 300)) // above the limit
	writeRaw(t, c, paddedRecord(t, 2, 200)) // exactly at the limit
	if err := c.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	s := c.Stats()
	if s.DroppedOversize != 1 || s.Enqueued != 1 || s.SentRecords != 1 {
		t.Fatalf("unexpected stats: %+v", s)
	}
	lines := srv.waitLines(t, 1, 5*time.Second)
	expectIDs(t, lines, 2)
}

func TestWriteAfterClose(t *testing.T) {
	c, _ := newTestClient(t, nil)
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	rec := record(1)
	n, err := c.WriteSyncer().Write(rec)
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("Write after Close = %d, %v, want ErrClosed", n, err)
	}
	if s := c.Stats(); s.DroppedClosed != 1 || s.Enqueued != 0 {
		t.Fatalf("unexpected stats: %+v", s)
	}
}

func TestRecordQueuePolicies(t *testing.T) {
	rec := func(i int) []byte { return []byte(fmt.Sprintf("%d\n", i)) }

	t.Run("drop newest keeps the queue unchanged", func(t *testing.T) {
		q := newTestQueue(2)
		if got := q.put(rec(1), QueueFullDropNewest, 0).result; got != putOK {
			t.Fatalf("put = %v", got)
		}
		if got := q.put(rec(2), QueueFullDropNewest, 0).result; got != putOK {
			t.Fatalf("put = %v", got)
		}
		if got := q.put(rec(3), QueueFullDropNewest, 0).result; got != putFull {
			t.Fatalf("put on a full queue = %v, want putFull", got)
		}
		if got := queued(q); got != 2 {
			t.Fatalf("len = %d, want 2", got)
		}
		for _, want := range []string{"1\n", "2\n"} {
			got, ok := q.pop(0)
			if !ok || string(got) != want {
				t.Fatalf("pop = %q, %v, want %q", got, ok, want)
			}
		}
	})

	t.Run("drop oldest evicts the oldest record", func(t *testing.T) {
		q := newTestQueue(2)
		q.put(rec(1), QueueFullDropOldest, 0)
		q.put(rec(2), QueueFullDropOldest, 0)
		out := q.put(rec(3), QueueFullDropOldest, 0)
		if out.result != putEvicted || out.evicted != 1 || out.evictedBytes != 2 {
			t.Fatalf("put on a full queue = %+v, want one record of 2 bytes evicted", out)
		}
		if got := queued(q); got != 2 {
			t.Fatalf("len = %d, want 2", got)
		}
		for _, want := range []string{"2\n", "3\n"} {
			got, _ := q.pop(0)
			if string(got) != want {
				t.Fatalf("pop = %q, want %q", got, want)
			}
		}
	})

	t.Run("block resumes when a record is taken out", func(t *testing.T) {
		q := newTestQueue(1)
		q.put(rec(1), QueueFullBlock, 0)
		done := make(chan putResult, 1)
		go func() { done <- q.put(rec(2), QueueFullBlock, 5*time.Second).result }()
		select {
		case got := <-done:
			t.Fatalf("put returned %v while the queue was full", got)
		case <-time.After(50 * time.Millisecond):
		}
		if got, ok := q.pop(0); !ok || string(got) != "1\n" {
			t.Fatalf("pop = %q, %v", got, ok)
		}
		select {
		case got := <-done:
			if got != putOK {
				t.Fatalf("put = %v, want putOK", got)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("put did not resume")
		}
	})

	t.Run("block is released by close", func(t *testing.T) {
		q := newTestQueue(1)
		q.put(rec(1), QueueFullBlock, 0)
		done := make(chan putResult, 1)
		go func() { done <- q.put(rec(2), QueueFullBlock, time.Minute).result }()
		time.Sleep(20 * time.Millisecond)
		q.close()

		select {
		case got := <-done:
			if got != putClosed {
				t.Fatalf("put = %v, want putClosed", got)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("close did not release the blocked put")
		}
		// The record that was already queued can still be drained.
		if got, ok := q.pop(0); !ok || string(got) != "1\n" {
			t.Fatalf("pop after close = %q, %v", got, ok)
		}
		if _, ok := q.pop(0); ok {
			t.Fatalf("an empty closed queue must not return records")
		}
		if got := q.put(rec(3), QueueFullDropNewest, 0).result; got != putClosed {
			t.Fatalf("put after close = %v, want putClosed", got)
		}
	})

	t.Run("pop times out", func(t *testing.T) {
		q := newTestQueue(1)
		if _, ok := q.pop(20 * time.Millisecond); ok {
			t.Fatalf("pop returned a record from an empty queue")
		}
	})

	t.Run("discard empties the queue", func(t *testing.T) {
		q := newTestQueue(4)
		for i := 0; i < 3; i++ {
			q.put(rec(i), QueueFullDropNewest, 0)
		}
		if n, bytes := q.discard(); n != 3 || bytes != 6 || queued(q) != 0 {
			t.Fatalf("discard = %d records, %d bytes; len = %d", n, bytes, queued(q))
		}
		// The budget is free again afterwards.
		if got := q.put(rec(9), QueueFullDropNewest, 0).result; got != putOK {
			t.Fatalf("put after discard = %v", got)
		}
	})
}

// newTestQueue returns a queue that is only limited by the number of records.
func newTestQueue(capacity int) *recordQueue {
	return newRecordQueue(capacity, 1<<30)
}

func queued(q *recordQueue) int {
	n, _ := q.usage()
	return n
}

func TestRecordQueueByteBudget(t *testing.T) {
	// Ten records of 1000 bytes fit by count; the budget only allows a total
	// of 2500.
	const budget = 2500
	sized := func(id int) []byte { return paddedRecord(t, id, 1000) }

	t.Run("drop newest keeps the queue unchanged", func(t *testing.T) {
		q := newRecordQueue(10, budget)
		for i := 0; i < 2; i++ {
			q.put(sized(i), QueueFullDropNewest, 0)
		}
		out := q.put(sized(2), QueueFullDropNewest, 0)
		if out.result != putFull || out.evicted != 0 {
			t.Fatalf("put over the budget = %+v, want putFull", out)
		}
		if n, b := q.usage(); n != 2 || b != 2000 {
			t.Fatalf("queue holds %d records of %d bytes, want 2 of 2000", n, b)
		}
	})

	t.Run("drop oldest evicts until the new record fits", func(t *testing.T) {
		q := newRecordQueue(10, budget)
		for i := 0; i < 2; i++ {
			q.put(sized(i), QueueFullDropOldest, 0)
		}
		// 2000 + 1000 is over the budget, so one record has to go.
		out := q.put(sized(9), QueueFullDropOldest, 0)
		if out.result != putEvicted || out.evicted != 1 || out.evictedBytes != 1000 {
			t.Fatalf("put over the budget = %+v, want one record of 1000 bytes evicted", out)
		}
		if n, b := q.usage(); n != 2 || b != 2000 {
			t.Fatalf("queue holds %d records of %d bytes, want 2 of 2000", n, b)
		}
		for _, id := range []int{1, 9} {
			rec, _ := q.pop(0)
			if got := ids(t, []string{string(rec)})[0]; got != id {
				t.Fatalf("popped record %d, want %d", got, id)
			}
		}
	})

	t.Run("drop oldest evicts several records for one large one", func(t *testing.T) {
		q := newRecordQueue(10, budget)
		for i := 0; i < 2; i++ {
			q.put(sized(i), QueueFullDropOldest, 0)
		}
		out := q.put(paddedRecord(t, 9, 2500), QueueFullDropOldest, 0)
		// Both queued records have to go before the 2500-byte record fits.
		if out.result != putEvicted || out.evicted != 2 || out.evictedBytes != 2000 {
			t.Fatalf("put = %+v, want two records of 2000 bytes evicted", out)
		}
		if n, b := q.usage(); n != 1 || b != 2500 {
			t.Fatalf("queue holds %d records of %d bytes, want 1 of 2500", n, b)
		}
	})

	t.Run("block waits for bytes, not only for a free slot", func(t *testing.T) {
		q := newRecordQueue(10, budget)
		q.put(paddedRecord(t, 1, 2000), QueueFullBlock, 0) // one record out of ten
		done := make(chan putResult, 1)
		go func() { done <- q.put(paddedRecord(t, 2, 1000), QueueFullBlock, 5*time.Second).result }()
		select {
		case got := <-done:
			t.Fatalf("put returned %v while the budget was used up", got)
		case <-time.After(50 * time.Millisecond):
		}
		q.pop(0)
		select {
		case got := <-done:
			if got != putOK {
				t.Fatalf("put = %v, want putOK", got)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("put did not resume once bytes were freed")
		}
	})

	t.Run("a record above the budget is rejected at once", func(t *testing.T) {
		for _, policy := range []QueueFullPolicy{QueueFullDropNewest, QueueFullBlock, QueueFullDropOldest} {
			q := newRecordQueue(10, budget)
			start := time.Now()
			out := q.put(paddedRecord(t, 1, budget+1), policy, time.Minute)
			if out.result != putOversize {
				t.Fatalf("%s: put = %+v, want putOversize", policy, out)
			}
			if elapsed := time.Since(start); elapsed > 5*time.Second {
				t.Fatalf("%s: a record that can never fit was waited for (%v)", policy, elapsed)
			}
			if n, _ := q.usage(); n != 0 {
				t.Fatalf("%s: the queue holds %d records", policy, n)
			}
		}
		// Exactly the budget is allowed.
		q := newRecordQueue(10, budget)
		if out := q.put(paddedRecord(t, 1, budget), QueueFullDropNewest, 0); out.result != putOK {
			t.Fatalf("put of a record as large as the budget = %+v", out)
		}
	})

	t.Run("the byte count follows the records out", func(t *testing.T) {
		q := newRecordQueue(10, budget)
		for i := 0; i < 2; i++ {
			q.put(sized(i), QueueFullDropNewest, 0)
		}
		q.pop(0)
		if n, b := q.usage(); n != 1 || b != 1000 {
			t.Fatalf("queue holds %d records of %d bytes after a pop, want 1 of 1000", n, b)
		}
		if _, b := q.discard(); b != 1000 {
			t.Fatalf("discard reported %d bytes, want 1000", b)
		}
		if n, b := q.usage(); n != 0 || b != 0 {
			t.Fatalf("queue holds %d records of %d bytes after discard", n, b)
		}
	})
}
