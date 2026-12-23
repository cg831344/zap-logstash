package logstash

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap/zapcore"
)

// closeOutcome is the result of the first completed CloseContext call.
type closeOutcome struct {
	err error
}

// asyncWriter is the zapcore.WriteSyncer behind a Client. Write only copies the
// record into a bounded queue; a single worker goroutine forms batches and
// writes them to one TCP connection.
//
// Delivery is best effort. A write that returns nil means the local TCP socket
// accepted the bytes, not that Logstash parsed them or that Elasticsearch
// persisted them. Records still in memory are lost if the process dies.
type asyncWriter struct {
	rc    *resolvedConfig
	queue *recordQueue
	dial  dialFunc // opens connections; tests replace it before the first record is queued

	abortCtx    context.Context
	abortCancel context.CancelFunc

	closing     atomic.Bool // Close started: new records are rejected
	flushNow    atomic.Bool // Sync asked for the batch being assembled to be sent at once
	aborted     atomic.Bool // Close timed out: the worker must stop and discard
	workerDone  chan struct{}
	closeOnce   sync.Once
	closeResult atomic.Pointer[closeOutcome]

	connMu sync.Mutex
	conn   net.Conn

	enqueued         atomic.Uint64
	sentRecords      atomic.Uint64
	sentBytes        atomic.Uint64
	sentBatches      atomic.Uint64
	droppedQueueFull atomic.Uint64
	droppedOldest    atomic.Uint64
	droppedOversize  atomic.Uint64
	droppedClosed    atomic.Uint64
	droppedShutdown  atomic.Uint64
	dialAttempts     atomic.Uint64
	reconnects       atomic.Uint64
	writeErrors      atomic.Uint64
	retriedBatches   atomic.Uint64
	errorsDropped    atomic.Uint64
	lastError        atomic.Pointer[string]

	// errCh carries failures to Config.OnError without holding up the worker.
	// It is nil when no callback is configured.
	errCh chan error

	// backoff belongs to the worker goroutine only.
	backoff *backoff

	// flushSig is closed, and replaced, whenever Sync asks for a flush. It
	// interrupts the worker while it waits for more records.
	flushMu  sync.Mutex
	flushSig chan struct{}

	// progress lets Sync wait for the records that were queued before the call.
	progress progressTracker
}

func newAsyncWriter(rc *resolvedConfig, dial dialFunc) *asyncWriter {
	if dial == nil {
		dial = newDialer(rc)
	}
	abortCtx, abortCancel := context.WithCancel(context.Background())
	w := &asyncWriter{
		rc:          rc,
		queue:       newRecordQueue(rc.QueueSize),
		dial:        dial,
		abortCtx:    abortCtx,
		abortCancel: abortCancel,
		workerDone:  make(chan struct{}),
		backoff:     newBackoff(rc.ReconnectInterval, rc.ReconnectMaxInterval),
	}
	w.progress.changed = make(chan struct{})
	w.flushSig = make(chan struct{})
	if rc.OnError != nil {
		w.errCh = make(chan error, onErrorBuffer)
		go w.deliverErrors()
	}
	go w.run()
	return w
}

// onErrorBuffer is how many failures Config.OnError may lag behind before
// further ones are dropped and counted in Stats.ErrorsDropped.
const onErrorBuffer = 32

// Write implements io.Writer. It copies p into the queue without touching the
// network, so callers may reuse p as soon as it returns. Like every
// zapcore.WriteSyncer it reports len(p) bytes written even for a record that
// was dropped; drops are visible in Stats.
func (w *asyncWriter) Write(p []byte) (int, error) {
	if w.closing.Load() {
		w.droppedClosed.Add(1)
		return 0, ErrClosed
	}
	rec, ok := copyRecord(p, w.rc.MaxRecordBytes)
	if !ok {
		w.droppedOversize.Add(1)
		return len(p), nil
	}
	if rec == nil { // an empty record would only produce an empty line
		return len(p), nil
	}

	switch w.queue.put(rec, w.rc.QueueFullPolicy, w.rc.EnqueueTimeout) {
	case putOK:
		w.enqueued.Add(1)
	case putEvicted:
		w.enqueued.Add(1)
		w.droppedOldest.Add(1)
		w.progress.add(0, 1) // the evicted record will not be sent
	case putFull:
		w.droppedQueueFull.Add(1)
	default: // putClosed: Close started while this call was in progress
		w.droppedClosed.Add(1)
		return 0, ErrClosed
	}
	return len(p), nil
}

// Sync implements zapcore.WriteSyncer.
func (w *asyncWriter) Sync() error {
	ctx, cancel := context.WithTimeout(context.Background(), w.rc.SyncTimeout)
	defer cancel()
	return w.SyncContext(ctx)
}

// SyncContext waits until every record queued before the call has been written
// to the TCP socket, or has been discarded, or ctx is done.
func (w *asyncWriter) SyncContext(ctx context.Context) error {
	// Ask the worker to send the batch it is still assembling instead of
	// waiting for the flush interval.
	w.requestFlush()
	return w.progress.wait(ctx, w.enqueued.Load())
}

// requestFlush makes the worker send the batch it is assembling as soon as it
// has drained what is already queued.
func (w *asyncWriter) requestFlush() {
	w.flushNow.Store(true)
	w.flushMu.Lock()
	close(w.flushSig)
	w.flushSig = make(chan struct{})
	w.flushMu.Unlock()
}

func (w *asyncWriter) flushSignal() <-chan struct{} {
	w.flushMu.Lock()
	defer w.flushMu.Unlock()
	return w.flushSig
}

// Close stops accepting records and drains the queue, bounded by
// Config.ShutdownTimeout.
func (w *asyncWriter) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), w.rc.ShutdownTimeout)
	defer cancel()
	return w.CloseContext(ctx)
}

// CloseContext stops accepting records and waits for the worker to drain the
// queue. If ctx is done first, the worker is stopped and the records it had
// not written are discarded. Later calls return the result of the first one.
func (w *asyncWriter) CloseContext(ctx context.Context) error {
	w.closeOnce.Do(w.beginClose)

	if outcome := w.closeResult.Load(); outcome != nil {
		return outcome.err
	}
	timedOut := false
	select {
	case <-w.workerDone:
	case <-ctx.Done():
		select {
		case <-w.workerDone: // drained just in time
		default:
			timedOut = true
			w.forceClose()
			// Once aborted, the worker is never blocked for longer than it
			// takes to notice; waiting here guarantees it has exited.
			<-w.workerDone
		}
	}

	outcome := &closeOutcome{}
	if timedOut {
		outcome.err = fmt.Errorf("%w: %w", ErrCloseTimeout, ctx.Err())
	}
	if w.closeResult.CompareAndSwap(nil, outcome) {
		return outcome.err
	}
	return w.closeResult.Load().err
}

// beginClose rejects new records and wakes the worker so that it drains.
func (w *asyncWriter) beginClose() {
	w.closing.Store(true)
	w.queue.close()
}

// forceClose makes the worker stop: it cancels dials and back-off sleeps and
// closes the connection, which interrupts a write in progress.
func (w *asyncWriter) forceClose() {
	w.aborted.Store(true)
	w.abortCancel()
	w.connMu.Lock()
	if w.conn != nil {
		_ = w.conn.Close()
	}
	w.connMu.Unlock()
}

// Stats returns a snapshot of the counters.
func (w *asyncWriter) Stats() Stats {
	return Stats{
		Enqueued:         w.enqueued.Load(),
		SentRecords:      w.sentRecords.Load(),
		SentBytes:        w.sentBytes.Load(),
		SentBatches:      w.sentBatches.Load(),
		DroppedQueueFull: w.droppedQueueFull.Load(),
		DroppedOldest:    w.droppedOldest.Load(),
		DroppedOversize:  w.droppedOversize.Load(),
		DroppedClosed:    w.droppedClosed.Load(),
		DroppedShutdown:  w.droppedShutdown.Load(),
		Reconnects:       w.reconnects.Load(),
		WriteErrors:      w.writeErrors.Load(),
		RetriedBatches:   w.retriedBatches.Load(),
		QueueLength:      w.queue.len(),
		QueueCapacity:    w.rc.QueueSize,
		Connected:        w.isConnected(),
		ErrorsDropped:    w.errorsDropped.Load(),
		LastError:        stringOrEmpty(w.lastError.Load()),
	}
}

func stringOrEmpty(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// run is the worker goroutine. It is the only goroutine that writes to the
// connection.
func (w *asyncWriter) run() {
	defer close(w.workerDone)
	defer w.progress.finish()
	defer w.closeConn()
	defer w.abortCancel() // releases the context however the worker exits

	// carry is a record that did not fit into the batch before it.
	var carry []byte
	for {
		b, leftover, ok := w.buildBatch(carry)
		carry = leftover
		if !ok { // closed and drained
			return
		}
		if w.aborted.Load() {
			w.abandon(b, carry)
			return
		}

		// Keep the failed batch and retry it after reconnecting. The batch may
		// have been written partly, so a retry can duplicate records.
		for err := w.send(b); err != nil; {
			if w.aborted.Load() {
				w.abandon(b, carry)
				return
			}
			w.reportFailure(err, b)
			if !w.sleepBackoff() {
				w.abandon(b, carry)
				return
			}
			err = w.send(b)
		}
		w.markSent(b)
	}
}

// batch is a group of records written with a single write.
type batch struct {
	recs    [][]byte
	data    []byte
	bytes   int
	retried bool
}

func (b *batch) add(rec []byte) {
	b.recs = append(b.recs, rec)
	b.data = append(b.data, rec...)
	b.bytes += len(rec)
}

// buildBatch waits for the first record, then collects more until the batch is
// full by count or by bytes, or the flush interval has passed, or the queue is
// closed. A record that does not fit the byte limit is handed back in leftover
// for the next batch. The last result is false when the queue is closed and
// empty.
func (w *asyncWriter) buildBatch(carry []byte) (b *batch, leftover []byte, ok bool) {
	b = &batch{}
	if carry != nil {
		b.add(carry)
	} else {
		rec, got := w.queue.pop(-1)
		if !got {
			return nil, nil, false
		}
		b.add(rec)
	}

	// Sync asks for a flush by setting flushNow and closing flushSig. A request
	// that arrived while the previous batch was being written is still pending:
	// the queue is then drained without waiting. A request that arrives while
	// this batch is being assembled interrupts the wait.
	interrupt := w.flushSignal()
	flush := time.NewTimer(w.rc.FlushInterval)
	defer flush.Stop()
	timeout := flush.C
	if w.flushNow.Load() {
		timeout = closedChan
	}

	for len(b.recs) < w.rc.BatchSize {
		rec, got := w.queue.popWithTimeout(timeout, interrupt)
		if !got {
			// The interval passed, the queue is closed, a flush was
			// requested, or there is nothing left to drain.
			break
		}
		// A single record may exceed MaxBatchBytes; it is sent on its own.
		if b.bytes+len(rec) > w.rc.MaxBatchBytes {
			leftover = rec
			break
		}
		b.add(rec)
	}
	w.flushNow.Store(false)
	return b, leftover, true
}

// send connects if necessary and writes the whole batch.
func (w *asyncWriter) send(b *batch) error {
	conn, err := w.ensureConn()
	if err != nil {
		return err
	}
	if err := writeAll(conn, b.data, w.rc.WriteTimeout); err != nil {
		w.dropConn(conn)
		return err
	}
	return nil
}

// ensureConn returns the current connection, dialing on demand. The first
// connection is made when the first batch is ready, so that an unreachable
// Logstash never keeps New from succeeding.
func (w *asyncWriter) ensureConn() (net.Conn, error) {
	w.connMu.Lock()
	conn := w.conn
	w.connMu.Unlock()
	if conn != nil {
		return conn, nil
	}
	if w.aborted.Load() {
		return nil, context.Canceled
	}

	if w.dialAttempts.Add(1) > 1 {
		w.reconnects.Add(1)
	}
	conn, err := w.dial(w.abortCtx, w.rc.Address)
	if err != nil {
		// Marked so that the caller can tell a failed dial from a failed write.
		return nil, dialError{err}
	}

	w.connMu.Lock()
	defer w.connMu.Unlock()
	if w.aborted.Load() {
		_ = conn.Close()
		return nil, context.Canceled
	}
	w.conn = conn
	go w.watchConn(conn)
	return conn, nil
}

// watchConn reads from the connection for as long as it is open. Logstash never
// sends anything back, so a read can only return because the peer went away:
// it closed the connection, or the connection was reset. Data written to such
// a connection is accepted by the local kernel but never delivered, and a
// single later write would not notice, so the connection is dropped as soon as
// the peer's close arrives. The next batch then goes out over a new one.
//
// Closing the connection locally also ends the read, so the watcher stops with
// the connection and never outlives it.
func (w *asyncWriter) watchConn(conn net.Conn) {
	buf := make([]byte, 256)
	for {
		_, err := conn.Read(buf)
		if err != nil {
			w.dropConn(conn)
			return
		}
		// Unexpected data from the peer is discarded.
	}
}

// dropConn closes conn and forgets it if it is still the current connection.
func (w *asyncWriter) dropConn(conn net.Conn) {
	w.connMu.Lock()
	if w.conn == conn {
		w.conn = nil
	}
	w.connMu.Unlock()
	_ = conn.Close()
}

// closeConn closes the current connection, if any.
func (w *asyncWriter) closeConn() {
	w.connMu.Lock()
	conn := w.conn
	w.conn = nil
	w.connMu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

func (w *asyncWriter) isConnected() bool {
	w.connMu.Lock()
	defer w.connMu.Unlock()
	return w.conn != nil
}

func (w *asyncWriter) setLastError(err error) {
	s := err.Error()
	w.lastError.Store(&s)
}

// onError queues a dial or write failure for Config.OnError. It never waits:
// a callback that is slower than the failures arrive misses some of them, which
// is counted in Stats.ErrorsDropped, rather than stalling the worker.
func (w *asyncWriter) onError(err error) {
	select {
	case w.errCh <- err:
	default:
		w.errorsDropped.Add(1)
	}
}

// deliverErrors calls Config.OnError for every queued failure until the worker
// has exited and the queue is empty. A callback that panics must not take the
// delivery down.
func (w *asyncWriter) deliverErrors() {
	for {
		select {
		case err := <-w.errCh:
			w.callOnError(err)
		case <-w.workerDone:
			for {
				select {
				case err := <-w.errCh:
					w.callOnError(err)
				default:
					return
				}
			}
		}
	}
}

func (w *asyncWriter) callOnError(err error) {
	defer func() {
		_ = recover()
	}()
	w.rc.OnError(err)
}

// reportFailure records why a batch could not be sent. Only a failed write on
// an established connection counts as a write error and as a retry of the
// batch; a failed dial is counted by Reconnects.
func (w *asyncWriter) reportFailure(err error, b *batch) {
	var de dialError
	if !errors.As(err, &de) {
		w.writeErrors.Add(1)
		if !b.retried {
			b.retried = true
			w.retriedBatches.Add(1)
		}
	}
	w.setLastError(err)
	w.onError(err)
}

// sleepBackoff waits before the next attempt. It returns false when the worker
// was told to stop.
func (w *asyncWriter) sleepBackoff() bool {
	timer := time.NewTimer(w.backoff.next())
	defer timer.Stop()
	select {
	case <-timer.C:
		return !w.aborted.Load()
	case <-w.abortCtx.Done():
		return false
	}
}

func (w *asyncWriter) markSent(b *batch) {
	w.sentRecords.Add(uint64(len(b.recs)))
	w.sentBytes.Add(uint64(b.bytes))
	w.sentBatches.Add(1)
	w.backoff.reset()
	w.progress.add(uint64(len(b.recs)), 0)
}

// abandon accounts for the batch in flight and everything still queued as
// discarded.
func (w *asyncWriter) abandon(b *batch, carry []byte) {
	n := uint64(len(b.recs))
	if carry != nil {
		n++
	}
	n += uint64(w.queue.discard())
	w.droppedShutdown.Add(n)
	w.progress.add(0, n)
}

// copyRecord returns p as a complete line: a copy of its content, without any
// trailing line breaks, followed by exactly one '\n'.
//
// The second result is false when the record exceeds max. The first result is
// nil for an empty record.
func copyRecord(p []byte, max int) (rec []byte, ok bool) {
	end := len(p)
	for end > 0 && (p[end-1] == '\n' || p[end-1] == '\r') {
		end--
	}
	if end == 0 {
		return nil, true
	}
	if end+1 > max {
		return nil, false
	}
	rec = make([]byte, end+1)
	copy(rec, p[:end])
	rec[end] = '\n'
	return rec, true
}

// progressTracker counts how many queued records were written and how many
// were discarded, so that Sync can wait for a snapshot of the enqueue counter
// and still tell the two outcomes apart.
type progressTracker struct {
	mu        sync.Mutex
	sent      uint64
	discarded uint64
	done      bool          // the worker has exited
	changed   chan struct{} // closed and replaced whenever the state changes
}

func (p *progressTracker) add(sent, discarded uint64) {
	p.mu.Lock()
	p.sent += sent
	p.discarded += discarded
	wake(&p.changed)
	p.mu.Unlock()
}

func (p *progressTracker) finish() {
	p.mu.Lock()
	p.done = true
	wake(&p.changed)
	p.mu.Unlock()
}

// wait blocks until every one of the first target queued records has been
// written or discarded. It returns nil only if all of them were written; if
// some were discarded it returns ErrSyncDropped, or ErrClosed once the worker
// has exited.
func (p *progressTracker) wait(ctx context.Context, target uint64) error {
	for {
		p.mu.Lock()
		sent, discarded, done := p.sent, p.discarded, p.done
		changed := p.changed
		p.mu.Unlock()

		if sent >= target {
			return nil
		}
		if sent+discarded >= target {
			if done {
				return fmt.Errorf("%w: %d queued records were discarded", ErrClosed, target-sent)
			}
			return fmt.Errorf("%w: %d of them", ErrSyncDropped, target-sent)
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return fmt.Errorf("%w: %d records were still pending: %w", ErrSyncTimeout, target-sent-discarded, ctx.Err())
		}
	}
}

// closedChan is a timeout channel that has already fired.
var closedChan = func() <-chan time.Time {
	ch := make(chan time.Time)
	close(ch)
	return ch
}()

var _ zapcore.WriteSyncer = (*asyncWriter)(nil)
