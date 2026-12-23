package logstash

// Stats is a point-in-time snapshot of a Client's counters. Every field is safe
// to read from any goroutine, but the snapshot is not atomic across fields: it
// is a set of independently sampled counters.
type Stats struct {
	// Enqueued counts records accepted into the queue. Records rejected before
	// reaching the queue (oversized, or written after Close) are not included.
	Enqueued uint64

	// SentRecords counts records handed to the local TCP socket. This does not
	// mean Logstash parsed them or Elasticsearch persisted them; see the
	// delivery semantics in the README.
	SentRecords uint64

	// SentBytes counts bytes handed to the local TCP socket, line endings
	// included.
	SentBytes uint64

	// SentBatches counts successful batch writes.
	SentBatches uint64

	// DroppedQueueFull counts records dropped because the queue was full under
	// QueueFullDropNewest, or because QueueFullBlock timed out waiting for room.
	DroppedQueueFull uint64

	// DroppedOldest counts records evicted from the queue under
	// QueueFullDropOldest to make room for newer records.
	DroppedOldest uint64

	// DroppedOversize counts records larger than MaxRecordBytes.
	DroppedOversize uint64

	// DroppedClosed counts records rejected because Close had already started.
	DroppedClosed uint64

	// DroppedShutdown counts records discarded when Close timed out before it
	// could drain them.
	DroppedShutdown uint64

	// DroppedAfterRetries counts records discarded because their batch used up
	// Config.MaxBatchRetries. It stays at 0 while retries are unlimited.
	DroppedAfterRetries uint64

	// Reconnects counts dial attempts made after the initial connection
	// attempt, i.e. retries after a failed dial or a lost connection.
	Reconnects uint64

	// WriteErrors counts failed batch writes. A batch that is retried several
	// times is counted once per failed attempt.
	WriteErrors uint64

	// RetriedBatches counts distinct batches that were re-sent after a failed
	// write. Re-sending a batch can produce duplicate records downstream.
	RetriedBatches uint64

	// ErrorsDropped counts failures that were not passed to Config.OnError
	// because the callback was still busy with earlier ones. Without a callback
	// it stays at 0.
	ErrorsDropped uint64

	// QueueLength is the number of records waiting in the queue. It excludes
	// the batch currently being assembled or written.
	QueueLength int

	// QueueCapacity is the configured QueueSize.
	QueueCapacity int

	// QueueBytes is the total size of the records waiting in the queue, line
	// endings included. Like QueueLength it excludes the records the worker
	// has taken out; see InFlightBytes.
	QueueBytes uint64

	// QueueCapacityBytes is the configured MaxQueueBytes.
	QueueCapacityBytes int64

	// InFlightBytes is the size of the records the worker has taken out of the
	// queue and not yet written or discarded: the batch being assembled,
	// written or retried, and one record waiting to start the next batch. It is
	// bounded by MaxBatchBytes plus two records, so it is not part of the
	// queue's budget.
	InFlightBytes uint64

	// DroppedBytes is the total size of the records counted by DroppedQueueFull,
	// DroppedOldest, DroppedOversize, DroppedShutdown and DroppedAfterRetries.
	// Records counted by DroppedClosed are rejected before their size is known
	// and are not included.
	DroppedBytes uint64

	// Connected reports whether a TCP connection is currently established.
	Connected bool

	// LastError is the text of the most recent dial or write failure, or ""
	// if none occurred.
	LastError string
}
