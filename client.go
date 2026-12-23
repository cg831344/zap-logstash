// Package logstash sends Zap logs to a Logstash TCP input as JSON lines.
//
// A Client owns a bounded in-memory queue and one background goroutine that
// batches the records and writes them to a single TCP connection, reconnecting
// with exponential back-off when the connection is lost. Client.Core returns a
// zapcore.Core for use with zap.New:
//
//	client, err := logstash.New(logstash.Config{
//		Address: "127.0.0.1:5000",
//		AppName: "order-service",
//	})
//	if err != nil {
//		return err
//	}
//	logger := zap.New(client.Core(zapcore.InfoLevel))
//
// The core keeps the JSON root schema stable. By default the dynamic Zap fields
// are appended to the message as logfmt-like key=value pairs; a few chosen
// fields can be promoted to the root with Config.PromoteFields.
//
// Delivery is best effort. Records are only in memory until they are written,
// a log call does not fail when its record is dropped, and a write only means
// that the local TCP socket accepted the bytes. See the package README for the
// delivery guarantees and for Stats, which shows what was dropped.
package logstash

import (
	"context"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// A Client sends log records to a Logstash TCP input. Create it with New and
// close it with Close when the application shuts down. All methods are safe
// for concurrent use.
type Client struct {
	rc     *resolvedConfig
	writer *asyncWriter
	enc    *encoder
}

// New validates cfg, applies its defaults and starts the background worker.
// It does not connect: the first connection attempt is made when the first
// batch is ready, so an unreachable Logstash does not make New fail. The only
// errors are configuration errors.
func New(cfg Config) (*Client, error) {
	rc, err := cfg.resolve()
	if err != nil {
		return nil, err
	}
	return &Client{
		rc:     rc,
		writer: newAsyncWriter(rc, nil),
		enc:    newEncoder(rc),
	}, nil
}

// Core returns a zapcore.Core that sends to the client. A nil level falls back
// to Config.Level. Each call returns an independent core; they share the
// client's queue and connection.
func (c *Client) Core(level zapcore.LevelEnabler) zapcore.Core {
	return newCore(c.rc, c.enc, c.writer, level)
}

// NewLogger is a convenience for zap.New(c.Core(level), opts...). It does not
// replace Core: callers who need the core, for example to combine it with
// other cores through zapcore.NewTee, should use Core.
func (c *Client) NewLogger(level zapcore.LevelEnabler, opts ...zap.Option) *zap.Logger {
	return zap.New(c.Core(level), opts...)
}

// WriteSyncer returns the client's transport on its own, for use with another
// zapcore.Encoder. Each Write must be exactly one JSON record; it is queued as
// one line. Fields routed through this writer are not subject to
// Config.FieldMode, PromoteFields or ExcludeFields, which are applied by the
// core returned by Core.
//
// A nil error only means that the record was handed over. It is dropped, and
// still reported as written, when it is larger than MaxRecordBytes or
// MaxQueueBytes, or when the queue is full and QueueFullPolicy says so; Stats
// has the counts. The error wraps ErrClosed once Close has started.
func (c *Client) WriteSyncer() zapcore.WriteSyncer {
	return c.writer
}

// Sync waits, bounded by Config.SyncTimeout, until every record queued before
// the call has been written to the TCP socket or otherwise resolved. It
// returns nil only when all of them were written, ErrSyncTimeout when the
// wait ran out, and an error wrapping ErrSyncDropped or ErrClosed when some
// of them were discarded instead.
//
// Sync only observes the local end of the connection: it does not mean that
// Logstash has parsed the records or that Elasticsearch has stored them.
func (c *Client) Sync() error {
	return c.writer.Sync()
}

// SyncContext is Sync with the caller's deadline or cancellation.
func (c *Client) SyncContext(ctx context.Context) error {
	return c.writer.SyncContext(ctx)
}

// Close stops accepting new records and waits for the queued ones to be
// written, bounded by Config.ShutdownTimeout. If the timeout passes, the
// records that are still queued and the batch being sent are discarded and
// ErrCloseTimeout is returned. While Logstash is unreachable the worker keeps
// retrying, so Close then waits for the whole timeout. Calling Close again is
// safe and returns the same result.
//
// Stop producing logs before calling Close. A write after Close returns
// ErrClosed, which Zap reports on its internal error output once per log
// call. logger.Sync must be called before Close, not after. A service that
// shuts down on a context should use CloseContext, so that one deadline
// governs the whole shutdown.
func (c *Client) Close() error {
	return c.writer.Close()
}

// CloseContext is Close with the caller's deadline or cancellation. When ctx
// ends first the client is closed with ErrCloseTimeout, like a Close that ran
// out of Config.ShutdownTimeout.
func (c *Client) CloseContext(ctx context.Context) error {
	return c.writer.CloseContext(ctx)
}

// Stats returns a snapshot of the client's counters.
func (c *Client) Stats() Stats {
	return c.writer.Stats()
}

// Config returns the effective configuration: the one passed to New with
// defaults applied. The copy is independent of the client.
func (c *Client) Config() Config {
	rc := c.rc
	cfg := rc.Config
	cfg.PromoteFields = append([]string(nil), rc.PromoteFields...)
	if cfg.PromoteFields == nil {
		cfg.PromoteFields = []string{}
	}
	cfg.ExcludeFields = append([]string(nil), rc.ExcludeFields...)
	if cfg.ExcludeFields == nil {
		cfg.ExcludeFields = []string{}
	}
	cfg.StaticFields = copyStringMap(rc.StaticFields)
	if rc.TLSConfig != nil {
		cfg.TLSConfig = rc.TLSConfig.Clone()
	}
	return cfg
}
