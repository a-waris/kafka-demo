package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"kafka-demo/internal/kafka"
	"kafka-demo/internal/worker"
	"kafka-demo/pkg/logger"
)

func main() {
	log := logger.New("consumer")

	cfg := kafka.DefaultConfig()
	cfg.Topic = "demo-topic"
	cfg.GroupID = "demo-group"

	consumer, err := kafka.NewConsumer(cfg)
	if err != nil {
		log.Fatal("failed to create consumer", "error", err)
	}
	defer consumer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Graceful shutdown on SIGINT / SIGTERM
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigs
		log.Info("shutting down consumer…")
		cancel()
	}()

	w := worker.New(log)

	log.Info("consumer started – listening on topic", "topic", cfg.Topic)
	if err := consumer.Consume(ctx, w.HandleMessage); err != nil {
		log.Error("consumer error", "error", err)
		os.Exit(1)
	}
}
