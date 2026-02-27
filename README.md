# kafka-demo

A minimal but production-shaped Kafka demo written in Go.  
Uses **Apache Kafka 4.0 (KRaft mode — no ZooKeeper)** via Confluent Platform 8.0 and the [`kafka-go`](https://github.com/segmentio/kafka-go) client library.

---

## Table of Contents

1. [Prerequisites](#prerequisites)
2. [Project Structure](#project-structure)
3. [Quick Start](#quick-start)
4. [Managing Topics & Partitions](#managing-topics--partitions)
5. [Running the Producer](#running-the-producer)
6. [Running the Consumer](#running-the-consumer)
7. [Testing End-to-End](#testing-end-to-end)
8. [Kafbat UI](#kafbat-ui)
9. [Configuration Reference](#configuration-reference)
10. [Teardown](#teardown)

---

## Prerequisites

| Tool | Version |
|------|---------|
| Go | 1.22+ |
| Docker | 24+ |
| Docker Compose | v2 (bundled with Docker Desktop) |

---

## Project Structure

```
kafka-demo/
├── cmd/
│   ├── producer/main.go   ← CLI: reads stdin, publishes to Kafka
│   └── consumer/main.go   ← CLI: subscribes and processes messages
│
├── internal/
│   ├── kafka/
│   │   ├── config.go      ← Config struct + DefaultConfig()
│   │   ├── producer.go    ← kafka-go Writer wrapper
│   │   └── consumer.go    ← kafka-go Reader wrapper
│   └── worker/
│       └── worker.go      ← Message handler (add your logic here)
│
├── pkg/
│   └── logger/
│       └── logger.go      ← JSON structured logger (log/slog)
│
├── docker-compose.yml     ← Kafka (KRaft) + Kafbat UI
├── go.mod
└── go.sum
```

---

## Quick Start

### 1. Start Kafka

```bash
docker compose up -d
```

This starts:
- **`kafka-demo-broker`** — Kafka 4.0 in KRaft mode on `localhost:9092`
- **`kafka-demo-ui`** — Kafbat UI on [http://localhost:8090](http://localhost:8090)

Wait ~15 seconds for the broker to become healthy:

```bash
docker compose ps
# kafka-demo-broker   ...   healthy
# kafka-demo-ui       ...   running
```

### 2. Install Go dependencies

```bash
go mod download
```

---

## Managing Topics & Partitions

### Create a topic

```bash
docker exec kafka-demo-broker \
  kafka-topics \
    --bootstrap-server localhost:9092 \
    --create \
    --topic demo-topic \
    --partitions 3 \
    --replication-factor 1
```

### List all topics

```bash
docker exec kafka-demo-broker \
  kafka-topics \
    --bootstrap-server localhost:9092 \
    --list
```

### Describe a topic (partitions, offsets, leaders)

```bash
docker exec kafka-demo-broker \
  kafka-topics \
    --bootstrap-server localhost:9092 \
    --describe \
    --topic demo-topic
```

### Increase partition count

> ⚠️ Partition count can only be **increased**, never decreased.

```bash
docker exec kafka-demo-broker \
  kafka-topics \
    --bootstrap-server localhost:9092 \
    --alter \
    --topic demo-topic \
    --partitions 6
```

### Delete a topic

```bash
docker exec kafka-demo-broker \
  kafka-topics \
    --bootstrap-server localhost:9092 \
    --delete \
    --topic demo-topic
```

---

## Running the Producer

Open a terminal and run:

```bash
go run ./cmd/producer
```

You will see a `>` prompt. Type any message and press **Enter** to publish it to `demo-topic`.

```
> hello world
> {"event":"order_placed","id":42}
> ^C   ← Ctrl+C for graceful shutdown
```

Each message is published with the **LeastBytes** balancer, so messages are distributed evenly across partitions.

To publish a message with an **explicit key** (guarantees ordering within a partition), modify `cmd/producer/main.go` to call `producer.PublishKeyed(ctx, key, value)`.

---

## Running the Consumer

Open a **second** terminal and run:

```bash
go run ./cmd/consumer
```

The consumer joins consumer group `demo-group` and reads from `demo-topic`.  
Every message is passed to `worker.HandleMessage`, which logs it and calls the `process()` stub — replace that stub with your real business logic.

```json
{"time":"...","level":"INFO","component":"consumer","msg":"message received","topic":"demo-topic","partition":0,"offset":0,"key":"","value":"hello world"}
```

Offsets are committed **only after** a message is successfully processed, so no message is lost if the consumer crashes mid-processing.

---

## Testing End-to-End

### Option A — Go CLI (interactive)

1. Terminal 1: `go run ./cmd/consumer`
2. Terminal 2: `go run ./cmd/producer` → type messages

### Option B — kafka-console tools (built into the broker)

**Produce from the shell:**

```bash
docker exec -it kafka-demo-broker \
  kafka-console-producer \
    --bootstrap-server localhost:9092 \
    --topic demo-topic
```

**Consume from the beginning:**

```bash
docker exec -it kafka-demo-broker \
  kafka-console-consumer \
    --bootstrap-server localhost:9092 \
    --topic demo-topic \
    --from-beginning
```

**Consume with keys visible:**

```bash
docker exec -it kafka-demo-broker \
  kafka-console-consumer \
    --bootstrap-server localhost:9092 \
    --topic demo-topic \
    --from-beginning \
    --property print.key=true \
    --property key.separator=":"
```

### Option C — Stress test with kafka-producer-perf-test

Send 100 000 messages of 1 KB each:

```bash
docker exec kafka-demo-broker \
  kafka-producer-perf-test \
    --topic demo-topic \
    --num-records 100000 \
    --record-size 1024 \
    --throughput -1 \
    --producer-props bootstrap.servers=localhost:9092
```

### Option D — Check consumer group lag

```bash
docker exec kafka-demo-broker \
  kafka-consumer-groups \
    --bootstrap-server localhost:9092 \
    --describe \
    --group demo-group
```

Output columns: `PARTITION`, `CURRENT-OFFSET`, `LOG-END-OFFSET`, `LAG`. A `LAG` of 0 means your consumer is caught up.

### Option E — Reset consumer group offset

Re-read all messages from the beginning:

```bash
# Stop the consumer first, then:
docker exec kafka-demo-broker \
  kafka-consumer-groups \
    --bootstrap-server localhost:9092 \
    --group demo-group \
    --topic demo-topic \
    --reset-offsets \
    --to-earliest \
    --execute
```

---

## Kafbat UI

Open [http://localhost:8090](http://localhost:8090) in your browser.

From the UI you can:
- Browse topics, partitions, and offsets
- Produce and consume messages interactively
- Inspect consumer groups and lag
- View broker and cluster configuration

---

## Configuration Reference

All Kafka parameters are centralised in `internal/kafka/config.go`.

| Field | Default | Description |
|-------|---------|-------------|
| `Brokers` | `["localhost:9092"]` | Broker address(es) |
| `Topic` | `demo-topic` | Topic to produce/consume |
| `GroupID` | `demo-group` | Consumer group ID |
| `DialTimeout` | `10s` | Max time to connect to a broker |
| `ReadTimeout` | `10s` | Max time for a read operation |
| `WriteTimeout` | `10s` | Max time for a write operation |
| `BatchSize` | `100` | Messages batched before flush (producer) |
| `CommitInterval` | `1s` | How often offsets are auto-committed |

Override defaults in `cmd/producer/main.go` or `cmd/consumer/main.go`:

```go
cfg := kafka.DefaultConfig()
cfg.Brokers  = []string{"broker1:9092", "broker2:9092"}
cfg.Topic    = "my-topic"
cfg.GroupID  = "my-group"
```

---

## Teardown

Stop containers (data is preserved in the `kafka_data` Docker volume):

```bash
docker compose down
```

Stop containers **and** delete all Kafka data:

```bash
docker compose down -v
```
