package kafka

import "time"

// Config holds all tuneable Kafka parameters.
type Config struct {
	// Brokers is the comma-separated list of broker addresses.
	Brokers []string

	// Topic is the Kafka topic to produce to / consume from.
	Topic string

	// GroupID is the consumer group identifier (consumer only).
	GroupID string

	// DialTimeout is the maximum time to wait when connecting to a broker.
	DialTimeout time.Duration

	// ReadTimeout and WriteTimeout cap individual network operations.
	ReadTimeout  time.Duration
	WriteTimeout time.Duration

	// BatchSize controls how many messages the producer batches before flushing.
	BatchSize int

	// CommitInterval controls how often the consumer commits offsets.
	CommitInterval time.Duration
}

// DefaultConfig returns a Config populated with sensible defaults that work
// against a locally-running Kafka broker (as started by docker-compose).
func DefaultConfig() Config {
	return Config{
		Brokers:        []string{"localhost:9092"},
		Topic:          "demo-topic",
		GroupID:        "demo-group",
		DialTimeout:    10 * time.Second,
		ReadTimeout:    10 * time.Second,
		WriteTimeout:   10 * time.Second,
		BatchSize:      100,
		CommitInterval: time.Second,
	}
}
