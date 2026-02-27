package kafka

import (
	"context"
	"fmt"

	"github.com/segmentio/kafka-go"
)

// Producer wraps a kafka-go writer and exposes a simple Publish method.
type Producer struct {
	writer *kafka.Writer
	cfg    Config
}

// NewProducer creates a new Kafka producer from the given Config.
func NewProducer(cfg Config) (*Producer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, fmt.Errorf("kafka: at least one broker address is required")
	}

	w := &kafka.Writer{
		Addr:         kafka.TCP(cfg.Brokers...),
		Topic:        cfg.Topic,
		Balancer:     &kafka.LeastBytes{},
		BatchSize:    cfg.BatchSize,
		WriteTimeout: cfg.WriteTimeout,
		ReadTimeout:  cfg.ReadTimeout,
		// RequiredAcks: kafka.RequireAll would give you full durability.
		RequiredAcks: kafka.RequireOne,
		// Allow the writer to create the topic automatically when it does not exist.
		AllowAutoTopicCreation: true,
	}

	return &Producer{writer: w, cfg: cfg}, nil
}

// Publish writes a single message to the configured Kafka topic.
// The key is left nil so that Kafka distributes messages across partitions.
func (p *Producer) Publish(ctx context.Context, value []byte) error {
	msg := kafka.Message{Value: value}
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("kafka producer: write: %w", err)
	}
	return nil
}

// PublishKeyed writes a message with an explicit key (useful for ordering guarantees).
func (p *Producer) PublishKeyed(ctx context.Context, key, value []byte) error {
	msg := kafka.Message{Key: key, Value: value}
	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		return fmt.Errorf("kafka producer: write keyed: %w", err)
	}
	return nil
}

// Close flushes any buffered messages and closes the underlying writer.
func (p *Producer) Close() error {
	return p.writer.Close()
}
