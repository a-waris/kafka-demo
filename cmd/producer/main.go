package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"kafka-demo/internal/kafka"
	"kafka-demo/pkg/logger"
)

func main() {
	log := logger.New("producer")

	cfg := kafka.DefaultConfig()
	cfg.Topic = "demo-topic"

	producer, err := kafka.NewProducer(cfg)
	if err != nil {
		log.Fatal("failed to create producer", "error", err)
	}
	defer producer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Graceful shutdown on SIGINT / SIGTERM
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigs
		log.Info("shutting down producer…")
		cancel()
	}()

	log.Info("producer ready – type messages and press Enter (Ctrl+C to quit)")
	scanner := bufio.NewScanner(os.Stdin)
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		fmt.Print("> ")
		if !scanner.Scan() {
			break
		}
		msg := scanner.Text()
		if msg == "" {
			continue
		}

		if err := producer.Publish(ctx, []byte(msg)); err != nil {
			log.Error("publish failed", "error", err)
			continue
		}
		log.Info("message published", "message", msg)
	}
}
