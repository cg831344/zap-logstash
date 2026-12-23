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
		q := newRecordQueue(2)
		if got := q.put(rec(1), QueueFullDropNewest, 0); got != putOK {
			t.Fatalf("put = %v", got)
		}
		if got := q.put(rec(2), QueueFullDropNewest, 0); got != putOK {
			t.Fatalf("put = %v", got)
		}
		if got := q.put(rec(3), QueueFullDropNewest, 0); got != putFull {
			t.Fatalf("put on a full queue = %v, want putFull", got)
		}
		if q.len() != 2 {
			t.Fatalf("len = %d, want 2", q.len())
		}
		for _, want := range []string{"1\n", "2\n"} {
			got, ok := q.pop(0)
			if !ok || string(got) != want {
				t.Fatalf("pop = %q, %v, want %q", got, ok, want)
			}
		}
	})

	t.Run("drop oldest evicts the oldest record", func(t *testing.T) {
		q := newRecordQueue(2)
		q.put(rec(1), QueueFullDropOldest, 0)
		q.put(rec(2), QueueFullDropOldest, 0)
		if got := q.put(rec(3), QueueFullDropOldest, 0); got != putEvicted {
			t.Fatalf("put on a full queue = %v, want putEvicted", got)
		}
		if q.len() != 2 {
			t.Fatalf("len = %d, want 2", q.len())
		}
		for _, want := range []string{"2\n", "3\n"} {
			got, _ := q.pop(0)
			if string(got) != want {
				t.Fatalf("pop = %q, want %q", got, want)
			}
		}
	})

	t.Run("block resumes when a record is taken out", func(t *testing.T) {
		q := newRecordQueue(1)
		q.put(rec(1), QueueFullBlock, 0)
		done := make(chan putResult, 1)
		go func() { done <- q.put(rec(2), QueueFullBlock, 5*time.Second) }()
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
		q := newRecordQueue(1)
		q.put(rec(1), QueueFullBlock, 0)
		done := make(chan putResult, 1)
		go func() { done <- q.put(rec(2), QueueFullBlock, time.Minute) }()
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
		if got := q.put(rec(3), QueueFullDropNewest, 0); got != putClosed {
			t.Fatalf("put after close = %v, want putClosed", got)
		}
	})

	t.Run("pop times out", func(t *testing.T) {
		q := newRecordQueue(1)
		if _, ok := q.pop(20 * time.Millisecond); ok {
			t.Fatalf("pop returned a record from an empty queue")
		}
	})

	t.Run("discard empties the queue", func(t *testing.T) {
		q := newRecordQueue(4)
		for i := 0; i < 3; i++ {
			q.put(rec(i), QueueFullDropNewest, 0)
		}
		if n := q.discard(); n != 3 || q.len() != 0 {
			t.Fatalf("discard = %d, len = %d", n, q.len())
		}
	})
}
