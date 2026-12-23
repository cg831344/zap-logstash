// Command basic sends a few Zap logs to a Logstash TCP input and shuts down
// cleanly on SIGINT or SIGTERM.
//
// Start Logstash first, for example with the Docker Compose setup in
// integration/, then run:
//
//	go run ./examples/basic
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	logstash "github.com/cg831344/zap-logstash"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	// The address of the Logstash TCP input.
	address := os.Getenv("LOGSTASH_ADDR")
	if address == "" {
		address = "127.0.0.1:5000"
	}
	// The host IP is configured explicitly: with several network interfaces
	// there is no way for the library to pick the right one.
	hostIP := os.Getenv("HOST_IP")

	client, err := logstash.New(logstash.Config{
		Address: address,
		AppName: "order-service",
		HostIP:  hostIP,

		// Dynamic fields go into the message by default. Only trace_id is
		// promoted to a root field, so it needs an entry in the index mapping.
		FieldMode:     logstash.FieldModeInline,
		PromoteFields: []string{"trace_id"},

		// Never write these, whatever the log call says.
		ExcludeFields: []string{"password", "token"},

		QueueSize:       10000,
		QueueFullPolicy: logstash.QueueFullDropNewest,
		BatchSize:       100,
		FlushInterval:   time.Second,

		// Called on its own goroutine; it must be quick and must not log
		// through the same logger.
		OnError: func(err error) {
			fmt.Fprintln(os.Stderr, "logstash:", err)
		},
	})
	if err != nil {
		return err
	}

	// The logger is an ordinary zap.Logger.
	logger := zap.New(client.Core(zapcore.InfoLevel))

	logger.Info("service started", zap.String("listen", ":8080"))
	logger.Info("order created",
		zap.String("trace_id", "abc123"),
		zap.String("order_id", "123"),
		zap.Int("amount", 100),
		zap.String("customer_name", "Zhang San"),
		zap.Bool("success", true),
	)
	// Fields added with With are part of every record made with that logger.
	requestLogger := logger.With(zap.String("tenant", "acme"), zap.Namespace("http"))
	requestLogger.Warn("request handled",
		zap.String("method", "GET"),
		zap.Int("status", 429),
		zap.Duration("took", 1500*time.Millisecond),
	)
	requestLogger.Error("payment failed",
		zap.String("trace_id", "def456"),
		zap.Error(errors.New("card declined")),
		zap.String("password", "must-not-be-logged"),
	)

	fmt.Println("sent a few records; press Ctrl-C to stop")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	// Stop producing logs first. Then Sync through the logger, so that
	// everything queued so far is written, and only then Close the client.
	// Calling logger.Sync after Close is too late, and logging after Close
	// only produces errors.
	if err := logger.Sync(); err != nil {
		fmt.Fprintln(os.Stderr, "sync:", err)
	}
	// Close waits for the queue to drain. ctx is already done by now, so the
	// deadline for the drain comes from a fresh context: if it passes,
	// CloseContext returns ErrCloseTimeout and discards what is still queued.
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.CloseContext(shutdown); err != nil {
		fmt.Fprintln(os.Stderr, "close:", err)
	}
	fmt.Printf("final stats: %+v\n", client.Stats())
	return nil
}
