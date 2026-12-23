package logstash

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"time"
)

// dialFunc opens a connection to addr. It must return when ctx is done, so that
// a timed-out Close cannot be kept waiting by a dial.
type dialFunc func(ctx context.Context, addr string) (net.Conn, error)

// dialError marks a failure to establish a connection, as opposed to a failure
// to write on an established one.
type dialError struct {
	err error
}

func (e dialError) Error() string { return "dial failed: " + e.err.Error() }

func (e dialError) Unwrap() error { return e.err }

// newDialer returns the dial function for the configured address: plain TCP, or
// TLS with the caller's tls.Config. The handshake is covered by DialTimeout.
func newDialer(rc *resolvedConfig) dialFunc {
	d := &net.Dialer{Timeout: rc.DialTimeout, KeepAlive: rc.KeepAlive}
	if rc.TLSConfig != nil {
		tlsDialer := &tls.Dialer{NetDialer: d, Config: rc.TLSConfig}
		return func(ctx context.Context, addr string) (net.Conn, error) {
			return tlsDialer.DialContext(ctx, "tcp", addr)
		}
	}
	return func(ctx context.Context, addr string) (net.Conn, error) {
		return d.DialContext(ctx, "tcp", addr)
	}
}

// writeAll writes data to conn with a single deadline for the whole batch.
// net.Conn.Write may write less than requested; the remainder is written again
// within the same deadline. An error means the batch is incomplete, and how
// much of it reached the peer is unknown.
func writeAll(conn net.Conn, data []byte, timeout time.Duration) error {
	if err := conn.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return fmt.Errorf("setting write deadline: %w", err)
	}
	written := 0
	for len(data) > 0 {
		n, err := conn.Write(data)
		if n > 0 {
			written += n
			data = data[n:]
		}
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				return fmt.Errorf("%w after %d bytes: %w", ErrWriteTimeout, written, err)
			}
			return fmt.Errorf("write failed after %d bytes: %w", written, err)
		}
		if n == 0 {
			return fmt.Errorf("write made no progress after %d bytes: %w", written, io.ErrShortWrite)
		}
	}
	return nil
}

// backoff produces the delays between failed connection attempts. The delay
// starts at min, doubles after every further failure and never exceeds max.
// A little jitter spreads the retries of many instances over time.
type backoff struct {
	min    time.Duration
	max    time.Duration
	cur    time.Duration
	jitter func(time.Duration) time.Duration
}

func newBackoff(min, max time.Duration) *backoff {
	return &backoff{min: min, max: max, cur: min, jitter: jitterUpTo}
}

// next returns the delay before the next attempt and advances the sequence.
func (b *backoff) next() time.Duration {
	d := b.cur
	if b.cur *= 2; b.cur > b.max {
		b.cur = b.max
	}
	return b.jitter(d)
}

// reset returns to the shortest delay after a successful write.
func (b *backoff) reset() {
	b.cur = b.min
}

// jitterUpTo extends d by up to a fifth, randomly.
func jitterUpTo(d time.Duration) time.Duration {
	return d + time.Duration(rand.Int63n(int64(d/5)+1))
}
