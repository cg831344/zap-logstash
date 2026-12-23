package logstash

import (
	"sync"
	"time"
)

// putResult reports what recordQueue.put did with a record.
type putResult int

const (
	putOK       putResult = iota // stored
	putFull                      // dropped: the queue is full
	putEvicted                   // stored, the oldest queued records were evicted
	putClosed                    // rejected: the queue is closed
	putOversize                  // rejected: alone it is larger than the byte budget
)

// putOutcome is the result of recordQueue.put. evicted and evictedBytes are
// the number and the total size of the records that were removed from the
// queue to make room; they are only set for putEvicted.
type putOutcome struct {
	result       putResult
	evicted      int
	evictedBytes int64
}

// recordQueue is a bounded FIFO of complete records, bounded by the number of
// records and by their total size. One mutex guards the ring and the two
// wake-up channels, so the three queue-full policies are decided atomically
// with respect to the worker taking records out.
type recordQueue struct {
	mu       sync.Mutex
	ring     [][]byte
	head     int // index of the oldest record
	count    int
	bytes    int64 // total size of the queued records
	capacity int
	maxBytes int64
	closed   bool

	// notFull and notEmpty are closed, and immediately replaced, to wake the
	// goroutines waiting on them. Waiters take the channel under the mutex and
	// then wait without it, so a wake-up is never lost.
	notFull  chan struct{}
	notEmpty chan struct{}
}

func newRecordQueue(capacity int, maxBytes int64) *recordQueue {
	return &recordQueue{
		ring:     make([][]byte, capacity),
		capacity: capacity,
		maxBytes: maxBytes,
		notFull:  make(chan struct{}),
		notEmpty: make(chan struct{}),
	}
}

func wake(ch *chan struct{}) {
	close(*ch)
	*ch = make(chan struct{})
}

// put stores rec according to the queue-full policy. With QueueFullBlock it
// waits up to timeout for room. The queue is full when either limit is
// reached, and a record that is larger than the whole byte budget is rejected
// at once, whatever the policy.
func (q *recordQueue) put(rec []byte, policy QueueFullPolicy, timeout time.Duration) putOutcome {
	size := int64(len(rec))
	var out putOutcome
	var timer *time.Timer
	var timeoutC <-chan time.Time
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			out.result = putClosed
			return out
		}
		if size > q.maxBytes {
			q.mu.Unlock()
			out.result = putOversize
			return out
		}
		if q.roomLocked(size) {
			q.pushLocked(rec)
			wake(&q.notEmpty)
			q.mu.Unlock()
			out.result = putOK
			return out
		}
		switch policy {
		case QueueFullDropNewest:
			q.mu.Unlock()
			out.result = putFull
			return out
		case QueueFullDropOldest:
			// Records leave from the front until the new one fits both limits.
			for !q.roomLocked(size) {
				evicted := q.shiftLocked()
				out.evicted++
				out.evictedBytes += int64(len(evicted))
			}
			q.pushLocked(rec)
			wake(&q.notEmpty)
			q.mu.Unlock()
			out.result = putEvicted
			return out
		default: // QueueFullBlock
			wait := q.notFull
			q.mu.Unlock()
			if timer == nil {
				timer = time.NewTimer(timeout)
				defer timer.Stop()
				timeoutC = timer.C
			}
			select {
			case <-wait:
				// Room may have been made, or the queue was closed; look again.
			case <-timeoutC:
				out.result = putFull
				return out
			}
		}
	}
}

// roomLocked reports whether a record of size bytes fits within both limits.
func (q *recordQueue) roomLocked(size int64) bool {
	return q.count < q.capacity && q.bytes+size <= q.maxBytes
}

// pop takes the oldest record, waiting up to wait for one to arrive. A negative
// wait blocks until a record arrives or the queue is closed. The second result
// is false when no record was available in time.
func (q *recordQueue) pop(wait time.Duration) ([]byte, bool) {
	if wait < 0 {
		return q.popWithTimeout(nil, nil)
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	return q.popWithTimeout(timer.C, nil)
}

// popWithTimeout takes the oldest record, waiting until one arrives, the
// timeout channel fires, the interrupt channel is closed or the queue is
// closed. A nil timeout or interrupt is never signaled. The second result is
// false when no record was available in time.
func (q *recordQueue) popWithTimeout(timeout <-chan time.Time, interrupt <-chan struct{}) ([]byte, bool) {
	for {
		q.mu.Lock()
		if q.count > 0 {
			rec := q.shiftLocked()
			wake(&q.notFull)
			q.mu.Unlock()
			return rec, true
		}
		if q.closed {
			q.mu.Unlock()
			return nil, false
		}
		changed := q.notEmpty
		q.mu.Unlock()

		select {
		case <-changed:
		case <-timeout:
			return nil, false
		case <-interrupt:
			return nil, false
		}
	}
}

// close rejects further records and wakes every waiter. Records already in the
// queue stay available to pop.
func (q *recordQueue) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	q.closed = true
	wake(&q.notEmpty)
	wake(&q.notFull)
}

// usage returns the number of queued records and their total size.
func (q *recordQueue) usage() (count int, bytes int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.count, q.bytes
}

// discard removes every queued record and returns how many there were and how
// large they were in total.
func (q *recordQueue) discard() (count int, bytes int64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	count, bytes = q.count, q.bytes
	for i := 0; i < q.count; i++ {
		q.ring[(q.head+i)%q.capacity] = nil
	}
	q.head, q.count, q.bytes = 0, 0, 0
	return count, bytes
}

func (q *recordQueue) pushLocked(rec []byte) {
	q.ring[(q.head+q.count)%q.capacity] = rec
	q.count++
	q.bytes += int64(len(rec))
}

// shiftLocked removes and returns the oldest record.
func (q *recordQueue) shiftLocked() []byte {
	rec := q.ring[q.head]
	q.ring[q.head] = nil
	q.head = (q.head + 1) % q.capacity
	q.count--
	q.bytes -= int64(len(rec))
	return rec
}
