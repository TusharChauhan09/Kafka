# Apache Kafka — Complete Notes

## 1. What is Kafka?

Distributed event streaming platform. Originally built at LinkedIn (2011), now Apache project. Used for:
- High-throughput messaging (millions msgs/sec)
- Real-time stream processing
- Event sourcing / CQRS
- Log aggregation
- Decoupling microservices
- Metrics/monitoring pipelines

Think of it as a **distributed, replicated, append-only commit log**.

---

## 2. Core Concepts

### Broker
A single Kafka server. Cluster = multiple brokers. Each broker handles reads/writes for a subset of partitions.

### Topic
Named stream of records. Like a table or folder. Producers write to topics, consumers read from topics.

### Partition
Topics split into partitions for parallelism + scale. Each partition is an ordered, immutable sequence of records. Order guaranteed **within a partition only**, not across partitions.

### Offset
Sequential ID of a record inside a partition. Consumer tracks its position via offset.

### Producer
Publishes records to topics. Chooses partition (round-robin, key-hash, or custom).

### Consumer
Reads records from topics. Belongs to a **consumer group**.

### Consumer Group
Group of consumers sharing work. Each partition consumed by exactly one consumer in the group. Scale consumers up to # of partitions.

### Replication
Each partition has N replicas (replication factor). One **leader**, others **followers**. Producers/consumers talk to leader only. Followers replicate for fault tolerance.

### ISR (In-Sync Replicas)
Replicas caught up with leader. If leader dies, new leader elected from ISR.

### Zookeeper / KRaft
- Old: Zookeeper managed metadata, leader election, configs.
- New (Kafka 2.8+, default in 3.x+): **KRaft** (Kafka Raft) — Kafka manages own metadata, no Zookeeper.

### Log Segments
Each partition stored on disk as series of segment files. Old segments deleted via retention policy (time-based or size-based).

### Retention
- `log.retention.hours` (default 168 = 7 days)
- `log.retention.bytes` (size cap per partition)
- Compacted topics: keep latest value per key forever.

---

## 3. Architecture Diagram (Mental Model)

```
Producer ──► Broker(Leader Partition) ──► Log Segments (disk)
                  │
                  ├──► Follower Replicas (sync)
                  │
Consumer Group ◄──┘  (pulls by offset)
```

---

## 4. Delivery Semantics

| Semantic | Meaning | Config |
|----------|---------|--------|
| At-most-once | May lose messages, no duplicates | `acks=0` |
| At-least-once | No loss, may duplicate | `acks=all` + retries (default) |
| Exactly-once | No loss, no duplicates | `enable.idempotence=true` + transactions |

---

## 5. Installation

### Local (Docker — easiest)

```yaml
# docker-compose.yml
version: '3'
services:
  kafka:
    image: bitnami/kafka:3.7
    ports:
      - "9092:9092"
    environment:
      - KAFKA_CFG_NODE_ID=0
      - KAFKA_CFG_PROCESS_ROLES=controller,broker
      - KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093
      - KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092
      - KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=0@kafka:9093
      - KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER
      - KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
```

```bash
docker compose up -d
```

### Manual (binary)

```bash
# download from kafka.apache.org
tar -xzf kafka_2.13-3.7.0.tgz
cd kafka_2.13-3.7.0

# KRaft mode
bin/kafka-storage.sh format -t $(bin/kafka-storage.sh random-uuid) -c config/kraft/server.properties
bin/kafka-server-start.sh config/kraft/server.properties
```

---

## 6. CLI Commands (Cheatsheet)

All under `bin/` (or `kafka-*.sh` scripts).

### Topic Management

```bash
# create topic
kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic orders --partitions 3 --replication-factor 1

# list topics
kafka-topics.sh --bootstrap-server localhost:9092 --list

# describe topic
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders

# alter partitions (only increase)
kafka-topics.sh --bootstrap-server localhost:9092 \
  --alter --topic orders --partitions 6

# delete topic
kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic orders
```

### Producer (CLI)

```bash
kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders
> hello
> {"id":1,"item":"book"}

# with key
kafka-console-producer.sh --bootstrap-server localhost:9092 --topic orders \
  --property "parse.key=true" --property "key.separator=:"
> user1:order-data
```

### Consumer (CLI)

```bash
# from beginning
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders --from-beginning

# with group
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders --group my-group

# show key + value
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic orders --from-beginning \
  --property print.key=true --property key.separator=" : "
```

### Consumer Groups

```bash
# list groups
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# describe (lag info)
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group my-group

# reset offsets
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group my-group --topic orders --reset-offsets --to-earliest --execute

# delete group
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --delete --group my-group
```

### Configs

```bash
# view topic config
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name orders --describe

# alter retention
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name orders \
  --alter --add-config retention.ms=60000
```

---

## 7. Producer Config Knobs

| Config | Purpose | Common Value |
|--------|---------|--------------|
| `acks` | Durability | `0`, `1`, `all` |
| `retries` | Auto retry on failure | `Integer.MAX_VALUE` |
| `enable.idempotence` | No duplicates per producer | `true` |
| `compression.type` | Compress batches | `lz4`, `snappy`, `zstd` |
| `linger.ms` | Wait to batch msgs | `5–20` |
| `batch.size` | Bytes per batch | `16384–65536` |
| `max.in.flight.requests.per.connection` | Order vs throughput | `5` (with idempotence) |

---

## 8. Consumer Config Knobs

| Config | Purpose |
|--------|---------|
| `group.id` | Consumer group name |
| `auto.offset.reset` | `earliest` / `latest` / `none` |
| `enable.auto.commit` | Auto commit offsets (default true) |
| `auto.commit.interval.ms` | Commit cadence |
| `max.poll.records` | Records per poll |
| `session.timeout.ms` | Heartbeat timeout |
| `isolation.level` | `read_committed` for transactions |

---

## 9. Partition Strategies

- **Default (with key)**: `hash(key) % numPartitions` — same key → same partition (order preserved per key).
- **Default (no key)**: round-robin / sticky.
- **Custom**: implement `Partitioner` interface.

Rule: pick key = ID that needs ordering (userId, orderId, deviceId).

---

## 10. Schema Management

Use **Confluent Schema Registry** + Avro / Protobuf / JSON Schema.

- Producer serializes with schema → registry stores it → message has schema ID.
- Consumer fetches schema by ID → deserializes.
- Compatibility modes: `BACKWARD`, `FORWARD`, `FULL`, `NONE`.

---

## 11. Kafka Connect

Framework for streaming data in/out of Kafka without writing code.

- **Source connector**: external system → Kafka (e.g., Debezium for CDC from Postgres/MySQL).
- **Sink connector**: Kafka → external system (S3, Elasticsearch, JDBC).
- Runs in standalone or distributed mode. REST API on port 8083.

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "pg-source",
    "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "database.hostname": "localhost",
      "database.port": "5432",
      ...
    }
  }'
```

---

## 12. Kafka Streams

JVM library for stream processing on top of Kafka. Stateful, exactly-once. (Java/Scala only.)

For Node/Go, use Kafka + your own logic, or external processors (Flink, ksqlDB).

---

## 13. ksqlDB

SQL on top of Kafka streams.

```sql
CREATE STREAM orders (id INT, amount DOUBLE)
  WITH (KAFKA_TOPIC='orders', VALUE_FORMAT='JSON');

SELECT id, amount FROM orders WHERE amount > 100 EMIT CHANGES;
```

---

## 14. Common Patterns

- **Event-driven microservices**: services publish domain events, others subscribe.
- **CDC (Change Data Capture)**: stream DB changes via Debezium.
- **Outbox Pattern**: write to DB + outbox table in same TX, separate process publishes outbox to Kafka.
- **Saga**: orchestrate distributed transactions via events.
- **Dead Letter Queue (DLQ)**: failed messages routed to separate topic for inspection.

---

## 15. Operations / Monitoring

- **JMX metrics**: under-replicated partitions, request latency, bytes in/out.
- **Tools**: Kafka Manager (CMAK), Conduktor, AKHQ, Confluent Control Center, Prometheus + Grafana.
- **Key alerts**: ISR shrink, consumer lag, disk usage, controller count.

---

# 16. Node.js Integration

Library: **kafkajs** (most popular, pure JS, no native deps).

```bash
npm install kafkajs
```

### Producer

```javascript
const { Kafka, Partitioners } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'my-app',
  brokers: ['localhost:9092'],
});

const producer = kafka.producer({
  createPartitioner: Partitioners.DefaultPartitioner,
  idempotent: true,
});

async function run() {
  await producer.connect();
  await producer.send({
    topic: 'orders',
    messages: [
      { key: 'user-1', value: JSON.stringify({ id: 1, item: 'book' }) },
      { key: 'user-2', value: JSON.stringify({ id: 2, item: 'pen' }) },
    ],
  });
  await producer.disconnect();
}

run().catch(console.error);
```

### Consumer

```javascript
const { Kafka } = require('kafkajs');

const kafka = new Kafka({ clientId: 'my-app', brokers: ['localhost:9092'] });
const consumer = kafka.consumer({ groupId: 'order-processor' });

async function run() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'orders', fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      console.log({
        partition,
        offset: message.offset,
        key: message.key?.toString(),
        value: message.value.toString(),
      });
    },
  });
}

run().catch(console.error);
```

### Batch Consumer

```javascript
await consumer.run({
  eachBatchAutoResolve: true,
  eachBatch: async ({ batch, resolveOffset, heartbeat }) => {
    for (const message of batch.messages) {
      // process
      resolveOffset(message.offset);
      await heartbeat();
    }
  },
});
```

### Manual Commit

```javascript
const consumer = kafka.consumer({
  groupId: 'g1',
  // disable auto commit
});

await consumer.run({
  autoCommit: false,
  eachMessage: async ({ topic, partition, message }) => {
    // process
    await consumer.commitOffsets([
      { topic, partition, offset: (Number(message.offset) + 1).toString() },
    ]);
  },
});
```

### Admin

```javascript
const admin = kafka.admin();
await admin.connect();

await admin.createTopics({
  topics: [{ topic: 'orders', numPartitions: 3, replicationFactor: 1 }],
});

const topics = await admin.listTopics();
console.log(topics);

await admin.disconnect();
```

### Transactions (Exactly-Once)

```javascript
const producer = kafka.producer({
  transactionalId: 'tx-producer-1',
  idempotent: true,
  maxInFlightRequests: 1,
});

await producer.connect();
const tx = await producer.transaction();
try {
  await tx.send({ topic: 'orders', messages: [{ value: 'a' }] });
  await tx.send({ topic: 'audit',  messages: [{ value: 'x' }] });
  await tx.commit();
} catch (e) {
  await tx.abort();
}
```

### SASL / SSL

```javascript
const kafka = new Kafka({
  brokers: ['broker:9093'],
  ssl: true,
  sasl: {
    mechanism: 'plain', // or 'scram-sha-256', 'scram-sha-512'
    username: 'user',
    password: 'pass',
  },
});
```

---

# 17. Go Integration

Two main libraries:

| Library | Pros | Cons |
|---------|------|------|
| **segmentio/kafka-go** | Pure Go, simple API | No transactions, slower |
| **confluent-kafka-go** | Fast (librdkafka wrapper), full features | CGO dependency |

## 17.1 segmentio/kafka-go

```bash
go get github.com/segmentio/kafka-go
```

### Producer (Writer)

```go
package main

import (
	"context"
	"log"
	"github.com/segmentio/kafka-go"
)

func main() {
	w := &kafka.Writer{
		Addr:         kafka.TCP("localhost:9092"),
		Topic:        "orders",
		Balancer:     &kafka.Hash{}, // hash by key
		RequiredAcks: kafka.RequireAll,
		Async:        false,
	}
	defer w.Close()

	err := w.WriteMessages(context.Background(),
		kafka.Message{Key: []byte("user-1"), Value: []byte(`{"id":1}`)},
		kafka.Message{Key: []byte("user-2"), Value: []byte(`{"id":2}`)},
	)
	if err != nil {
		log.Fatal(err)
	}
}
```

### Consumer (Reader)

```go
package main

import (
	"context"
	"fmt"
	"github.com/segmentio/kafka-go"
)

func main() {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{"localhost:9092"},
		GroupID:  "order-processor",
		Topic:    "orders",
		MinBytes: 10e3, // 10KB
		MaxBytes: 10e6, // 10MB
	})
	defer r.Close()

	for {
		m, err := r.ReadMessage(context.Background())
		if err != nil {
			break
		}
		fmt.Printf("partition=%d offset=%d key=%s value=%s\n",
			m.Partition, m.Offset, string(m.Key), string(m.Value))
	}
}
```

### Manual Commit

```go
r := kafka.NewReader(kafka.ReaderConfig{
	Brokers: []string{"localhost:9092"},
	GroupID: "g1",
	Topic:   "orders",
})

for {
	m, err := r.FetchMessage(context.Background())
	if err != nil { break }

	// process message
	fmt.Printf("%s\n", m.Value)

	if err := r.CommitMessages(context.Background(), m); err != nil {
		log.Println("commit failed:", err)
	}
}
```

### Admin (create topic)

```go
conn, _ := kafka.Dial("tcp", "localhost:9092")
defer conn.Close()

controller, _ := conn.Controller()
controllerConn, _ := kafka.Dial("tcp",
    fmt.Sprintf("%s:%d", controller.Host, controller.Port))
defer controllerConn.Close()

controllerConn.CreateTopics(kafka.TopicConfig{
	Topic:             "orders",
	NumPartitions:     3,
	ReplicationFactor: 1,
})
```

### SASL / TLS

```go
import (
	"crypto/tls"
	"github.com/segmentio/kafka-go/sasl/scram"
)

mechanism, _ := scram.Mechanism(scram.SHA512, "user", "pass")
dialer := &kafka.Dialer{
	SASLMechanism: mechanism,
	TLS:           &tls.Config{},
}

w := &kafka.Writer{
	Addr:      kafka.TCP("broker:9093"),
	Topic:     "orders",
	Transport: &kafka.Transport{SASL: mechanism, TLS: &tls.Config{}},
}
```

## 17.2 confluent-kafka-go

```bash
go get github.com/confluentinc/confluent-kafka-go/v2/kafka
```

### Producer

```go
package main

import (
	"fmt"
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func main() {
	p, _ := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers":  "localhost:9092",
		"acks":               "all",
		"enable.idempotence": true,
	})
	defer p.Close()

	// delivery report goroutine
	go func() {
		for e := range p.Events() {
			if m, ok := e.(*kafka.Message); ok {
				if m.TopicPartition.Error != nil {
					fmt.Printf("delivery failed: %v\n", m.TopicPartition)
				}
			}
		}
	}()

	topic := "orders"
	p.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
		Key:            []byte("user-1"),
		Value:          []byte(`{"id":1}`),
	}, nil)

	p.Flush(5000)
}
```

### Consumer

```go
c, _ := kafka.NewConsumer(&kafka.ConfigMap{
	"bootstrap.servers": "localhost:9092",
	"group.id":          "order-processor",
	"auto.offset.reset": "earliest",
})
defer c.Close()

c.SubscribeTopics([]string{"orders"}, nil)

for {
	msg, err := c.ReadMessage(-1)
	if err != nil {
		fmt.Printf("err: %v\n", err)
		continue
	}
	fmt.Printf("key=%s val=%s\n", msg.Key, msg.Value)
}
```

---

## 18. Best Practices

- **Topics**: name with prefix/domain (`orders.created`, `users.signup`). Plan partitions ahead — easy to add, impossible to remove.
- **Keys**: always set a meaningful key when ordering matters.
- **Idempotency**: enable on producers. Make consumers idempotent (dedupe by message ID).
- **Errors**: use DLQ pattern, don't `panic`/crash on poison messages.
- **Backpressure**: tune `max.poll.records` and processing time. Don't block heartbeat.
- **Monitoring**: track consumer lag (`kafka_consumergroup_lag`).
- **Testing**: use **Testcontainers** (Node + Go both have libs) to run real broker in CI.
- **Schemas**: enforce contracts via Schema Registry; avoid raw JSON drift.
- **Security**: always TLS + SASL in prod. Never expose 9092 publicly.

---

## 19. Quick Troubleshooting

| Symptom | Likely cause |
|---------|--------------|
| Consumer stuck, no messages | Wrong `group.id` already at end + `auto.offset.reset=latest` |
| Lag growing | Slow consumer or too few partitions |
| Duplicates | Auto-commit fired before processing finished — switch to manual commit |
| `LEADER_NOT_AVAILABLE` | Wrong `advertised.listeners` (Docker networking) |
| Messages out of order | Different keys → different partitions; use single key for strict order |
| Producer hangs | `acks=all` + ISR < min.insync.replicas |

---

## 20. References

- Docs: https://kafka.apache.org/documentation/
- KafkaJS: https://kafka.js.org/
- segmentio/kafka-go: https://github.com/segmentio/kafka-go
- confluent-kafka-go: https://github.com/confluentinc/confluent-kafka-go
- Confluent blog: https://www.confluent.io/blog/
