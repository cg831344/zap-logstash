package logstash

import "errors"

// Sentinel errors returned by the Client. All errors returned by this package
// either are one of these values or wrap one of them, so callers can test with
// errors.Is.
var (
	// ErrClosed is returned by writes and syncs attempted after the client has
	// started closing.
	ErrClosed = errors.New("logstash: client is closed")

	// ErrSyncTimeout is returned when Sync could not observe the local
	// completion of the pending records before the deadline. The records are
	// still queued and may be sent later.
	ErrSyncTimeout = errors.New("logstash: sync timed out")

	// ErrSyncDropped is returned by Sync when some of the records queued before
	// the call were discarded instead of sent, for example because
	// QueueFullDropOldest evicted them.
	ErrSyncDropped = errors.New("logstash: records queued before Sync were discarded")

	// ErrCloseTimeout is returned when Close ran out of time while draining the
	// queue. Records that were still queued at that point have been discarded;
	// see Stats.DroppedShutdown.
	ErrCloseTimeout = errors.New("logstash: close timed out and discarded queued records")

	// ErrWriteTimeout wraps write errors caused by the write deadline expiring.
	ErrWriteTimeout = errors.New("logstash: tcp write timed out")

	// ErrRetriesExhausted is passed to Config.OnError when a batch is discarded
	// because it used up Config.MaxBatchRetries. The error also wraps the
	// last dial or write failure. It is not returned by any method: the
	// records are counted in Stats.DroppedAfterRetries, and Sync reports them
	// as ErrSyncDropped.
	ErrRetriesExhausted = errors.New("logstash: batch discarded after MaxBatchRetries")
)
