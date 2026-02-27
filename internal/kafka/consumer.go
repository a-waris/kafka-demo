package kafka

import (
	"context"
	"fmt"

	"github.com/segmentio/kafka-go"
)

// MessageHandler is a function that processes a single Kafka message.
// Returning a non-nil error causes the consumer to log the error and continue.
type MessageHandler func(ctx context.Context, msg kafka.Message) error

// Consumer wraps a kafka-go reader and exposes a blocking Consume method.
type Consumer struct {
	reader *kafka.Reader
	cfg    Config
}

// NewConsumer creates a new Kafka consumer from the given Config.
func NewConsumer(cfg Config) (*Consumer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, fmt.Errorf("kafka: at least one broker address is required")
	}
	if cfg.GroupID == "" {
		return nil, fmt.Errorf("kafka: consumer group ID must not be empty")
	}

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        cfg.Brokers,
		Topic:          cfg.Topic,
		GroupID:        cfg.GroupID,
		MinBytes:       1,        // 1 B – fetch as soon as any data is available
		MaxBytes:       10 << 20, // 10 MiB
		CommitInterval: cfg.CommitInterval,
		ReadBackoffMin: cfg.ReadTimeout / 10,
		ReadBackoffMax: cfg.ReadTimeout,
	})

	return &Consumer{reader: r, cfg: cfg}, nil
}

// Consume blocks and feeds every message it receives to handler.
// It returns only when ctx is cancelled or a fatal reader error occurs.
func (c *Consumer) Consume(ctx context.Context, handler MessageHandler) error {
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				// Context cancelled – clean shutdown.
				return nil
			}
			return fmt.Errorf("kafka consumer: fetch: %w", err)
		}

		if err := handler(ctx, msg); err != nil {
			// Log inside the handler; the consumer continues.
			_ = err
			continue
		}

		// Commit the offset only after successful processing.
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("kafka consumer: commit: %w", err)
		}
	}
}

// Close closes the underlying reader, flushing pending commits.
func (c *Consumer) Close() error {
	return c.reader.Close()
}
