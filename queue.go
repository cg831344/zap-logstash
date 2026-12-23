package logstash

import (
	"sync"
	"time"
)

// putResult reports what recordQueue.put did with a record.
type putResult int

const (
	putOK      putResult = iota // stored
	putFull                     // dropped: the queue is full
	putEvicted                  // stored, the oldest queued record was evicted
	putClosed                   // rejected: the queue is closed
)

// recordQueue is a bounded FIFO of complete records. One mutex guards the ring
// and the two wake-up channels, so the three queue-full policies are decided
// atomically with respect to the worker taking records out.
type recordQueue struct {
	mu       sync.Mutex
	ring     [][]byte
	head     int // index of the oldest record
	count    int
	capacity int
	closed   bool

	// notFull and notEmpty are closed, and immediately replaced, to wake the
	// goroutines waiting on them. Waiters take the channel under the mutex and
	// then wait without it, so a wake-up is never lost.
	notFull  chan struct{}
	notEmpty chan struct{}
}

func newRecordQueue(capacity int) *recordQueue {
	return &recordQueue{
		ring:     make([][]byte, capacity),
		capacity: capacity,
		notFull:  make(chan struct{}),
		notEmpty: make(chan struct{}),
	}
}

func wake(ch *chan struct{}) {
	close(*ch)
	*ch = make(chan struct{})
}

// put stores rec according to the queue-full policy. With QueueFullBlock it
// waits up to timeout for room.
func (q *recordQueue) put(rec []byte, policy QueueFullPolicy, timeout time.Duration) putResult {
	var timer *time.Timer
	var timeoutC <-chan time.Time
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return putClosed
		}
		if q.count < q.capacity {
			q.pushLocked(rec)
			wake(&q.notEmpty)
			q.mu.Unlock()
			return putOK
		}
		switch policy {
		case QueueFullDropNewest:
			q.mu.Unlock()
			return putFull
		case QueueFullDropOldest:
			q.shiftLocked()
			q.pushLocked(rec)
			wake(&q.notEmpty)
			q.mu.Unlock()
			return putEvicted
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
				return putFull
			}
		}
	}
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

// len returns the number of queued records.
func (q *recordQueue) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.count
}

// discard removes every queued record and returns how many there were.
func (q *recordQueue) discard() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := q.count
	for i := 0; i < q.count; i++ {
		q.ring[(q.head+i)%q.capacity] = nil
	}
	q.head, q.count = 0, 0
	return n
}

func (q *recordQueue) pushLocked(rec []byte) {
	q.ring[(q.head+q.count)%q.capacity] = rec
	q.count++
}

// shiftLocked removes and returns the oldest record.
func (q *recordQueue) shiftLocked() []byte {
	rec := q.ring[q.head]
	q.ring[q.head] = nil
	q.head = (q.head + 1) % q.capacity
	q.count--
	return rec
}
