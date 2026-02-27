package worker

import (
	"context"
	"fmt"
	"time"

	"kafka-demo/pkg/logger"

	"github.com/segmentio/kafka-go"
)

// Worker processes messages received from the Kafka consumer.
type Worker struct {
	log *logger.Logger
}

// New creates a Worker backed by the provided logger.
func New(log *logger.Logger) *Worker {
	return &Worker{log: log}
}

// HandleMessage is the kafka.MessageHandler implementation.
// Add your domain logic here – decode, validate, persist, etc.
func (w *Worker) HandleMessage(ctx context.Context, msg kafka.Message) error {
	w.log.Info("message received",
		"topic", msg.Topic,
		"partition", msg.Partition,
		"offset", msg.Offset,
		"key", string(msg.Key),
		"value", string(msg.Value),
		"time", msg.Time.Format(time.RFC3339),
	)

	// ── Your business logic goes here ──────────────────────────────────────
	// Example: unmarshal JSON, call a service, write to a database, etc.
	if err := process(ctx, msg.Value); err != nil {
		return fmt.Errorf("worker: process: %w", err)
	}
	// ───────────────────────────────────────────────────────────────────────

	return nil
}

// process is a placeholder for the real processing logic.
func process(_ context.Context, payload []byte) error {
	// TODO: Replace with actual business logic.
	_ = payload
	return nil
}
