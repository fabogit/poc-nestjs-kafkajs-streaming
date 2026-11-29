# nestjs-kafkajs-streaming

> A specialized NestJS event-streaming microservice implementing low-level KafkaJS integration, automated retry policies via `async-retry`, and a MongoDB-backed Dead Letter Queue (DLQ) fallback pattern.

**Inception (First Commit):** `2025-01-06` • **Batch / Horizon:** `Batch 2024–2025` • **Architecture Domain:** `Distributed Messaging / Event Streaming`

---

## 📌 Architecture & Overview

`nestjs-kafkajs-streaming` serves as an architectural proof-of-concept for integrating Apache Kafka into NestJS without relying on the high-level `@nestjs/microservices` transport abstraction. Instead, it encapsulates the official `kafkajs` client within native NestJS dependency injection, lifecycle hooks, and configuration providers to gain fine-grained control over producer pooling, consumer loop execution, retry backoff, and DLQ persistence.

```
                                      +-----------------------------------------+
                                      |            NestJS Application           |
                                      |                                         |
                                      |  +-----------------------------------+  |
[ HTTP Client ]                       |  |           AppController           |  |
      |                               |  |             (GET /)               |  |
      | GET / (topic, message)        |  +-----------------+-----------------+  |
      v                               |                    |                    |
+-------------------------------------+                    v                    |
| ValidationPipe (Whitelist, DTO)     |          +--------------------+         |
+-------------------------------------+          |  ProducerService   |         |
                                      |          +---------+----------+         |
                                      +--------------------|--------------------+
                                                           |
                                                           | Produce message
                                                           v
                                              +-------------------------+
                                              |      Apache Kafka       |
                                              |   (Broker: port 9092)   |
                                              |   Topic: 'testTopic'    |
                                              +------------+------------+
                                                           |
                                                           | Consume message
                                                           v
                                      +-----------------------------------------+
                                      |            TestConsumer                 |
                                      |        (Group: test-consumer)           |
                                      +--------------------+--------------------+
                                                           |
                                                           v
                                              +-------------------------+
                                              |   async-retry loop      |
                                              |      (Max: 3 tries)     |
                                              +------------+------------+
                                                           |
                                            Failed 3x      |   Success
                                                           v   ---------> [ Processed OK ]
                                              +-------------------------+
                                              |    addMessageToDlq()    |
                                              +------------+------------+
                                                           |
                                                           | insertOne({ value, topic })
                                                           v
                                              +-------------------------+
                                              |         MongoDB         |
                                              |     Collection: dlq     |
                                              +-------------------------+
```

### Context & Design Motivation

* **Framework-Agnostic Kafka Control:** Bypasses `@nestjs/microservices` to avoid abstraction overhead and protocol constraints, exposing direct KafkaJS configuration hooks (client configuration, SASL/TLS, producer partitions, consumer group rebalancing, and custom heartbeat timers).
* **At-Least-Once Delivery & Failure Mitigation:** Implements an in-process retry strategy using `async-retry`. If message handling fails consistently across 3 attempts, the message payload is intercepted and routed to a persistent Dead Letter Queue in MongoDB to prevent poison-pill messages from crashing or halting partition consumption.
* **Producer Connection Pooling:** Features a keyed producer cache (`Map<string, IProducer>`) in `ProducerService`. Producers are lazily initialized, connected, and mapped per topic, preventing redundant socket allocations across application modules.
* **Graceful Teardown:** Connects to NestJS lifecycle hooks (`OnApplicationShutdown`) across both `ProducerService` and `ConsumerService`, cleanly disconnecting open Kafka client sockets during `SIGTERM` or `SIGINT`.

---

## 🛠 Tech Stack

* **Runtime & Framework:** Node.js (>= 20.x recommended), TypeScript 5.7, NestJS 10.4 (`@nestjs/core`, `@nestjs/common`, `@nestjs/config`, `@nestjs/platform-express`)
* **Message Broker:** Apache Kafka 7.3.2 (Confluent Platform), Apache ZooKeeper 7.3.2
* **Kafka Client & Utilities:** `kafkajs` 2.2.4, `async-retry` 1.3.3
* **Persistence & ODM:** MongoDB (Official Docker image `latest`), Mongoose 8.9.3, `@nestjs/mongoose` 10.1.0
* **Validation & Data Transformation:** `class-validator` 0.14.1, `class-transformer` 0.5.1
* **Testing & Quality Assurance:** Jest 29.7, Supertest 7.0, ESLint, Prettier
* **Containerization:** Docker Compose (ZooKeeper, Kafka Broker, MongoDB)

---

## ✨ Features & Endpoints

* **Dynamic Producer Pool:** Automatic lazy connection instantiation for target Kafka topics with idempotent map registration.
* **Resilient Consumer with Retry Pipeline:** Consumes from configured topics, executing message handlers within an exponential/linear retry envelope before invoking error escalations.
* **Dead Letter Queue (DLQ) Storage:** Direct capture of unprocessable messages into MongoDB (`dlq` collection), recording the raw value and originating topic for post-mortem analysis.
* **Global Validation Layer:** Automatic incoming payload sanitation utilizing NestJS `ValidationPipe` with DTO transformation and rejection of non-whitelisted attributes.
* **Complete Multi-Service Environment:** Integrated Docker Compose manifest provisioning ZooKeeper, single-broker Kafka with exposed internal/external listeners, and MongoDB on dedicated host ports.

### Key API Routes & Messaging Interfaces

| Interface / Protocol | Route / Topic / Group | Direction | Payload / Parameters | Description |
|---|---|---|---|---|
| `HTTP GET` | `/` | Inbound | Body: `{ "topic": string, "message": string }` | Dispatches a message to the target Kafka topic via `ProducerService.produce()`. |
| `KAFKA TOPIC` | `testTopic` | Internal / Event | Value: `string` (or binary buffer) | Target topic consumed by `TestConsumer`. |
| `KAFKA GROUP` | `test-consumer` | Consumer Group | Partition assignments | Kafka consumer group handling subscriptions to `testTopic`. |
| `MONGODB` | `nestjs-kafka-dlq.dlq` | Fallback Storage | `{ "value": Binary/Buffer, "topic": string[] }` | Dead Letter Queue collection storing messages that failed all 3 consumption attempts. |

> [!NOTE]
> The HTTP entry point currently utilizes `GET /` with a JSON payload body to trigger message emission. In enterprise RESTful conventions, emitting messages with side-effects should be modeled as `POST /messages`. See the architectural critique report for details.

---

## 🚀 Getting Started

### Prerequisites

* **Node.js**: `>= 20.17.x` (or LTS `>= 18.x`)
* **Package Manager**: `pnpm` (uses `pnpm-lock.yaml`) or `npm`
* **Docker & Docker Compose**: Required for ZooKeeper, Kafka, and MongoDB containers

---

### Installation

Clone the repository and install dependencies:

```bash
# Clone the repository
git clone https://github.com/fabogit/poc-nestjs-kafkajs-streaming.git
cd poc-nestjs-kafkajs-streaming

# Install dependencies via pnpm (recommended)
pnpm install

# Alternatively, using npm
npm install
```

---

### Environment Configuration

Copy the sample environment configuration:

```bash
cp ".env copy" .env
```

Verify or update `.env` variables:

```env
KAFKA_BROKER=localhost:9092
MONGODB_URI=mongodb://localhost:27018/nestjs-kafka-dlq
PORT=3000
```

---

### Running External Infrastructure

Start the Kafka broker, ZooKeeper, and MongoDB services via Docker Compose:

```bash
docker compose up -d
```

Verify that all three containers are healthy and running:

```bash
docker compose ps
```

* **ZooKeeper**: Port `2181`
* **Kafka Broker**: Port `9092` (External plaintext listener), `29092` (Docker internal)
* **MongoDB**: Host port `27018` mapped to internal `27017`

---

### Running the Application

```bash
# Development mode with hot reload
pnpm run start:dev

# Production build and run
pnpm run build
pnpm run start:prod
```

Once started, the application connects to Kafka at `localhost:9092`, connects to MongoDB at `localhost:27018`, and binds the HTTP server to port `3000`.

---

### Testing Message Production & DLQ Processing

1. **Send a test message via HTTP:**

```bash
curl -X GET http://localhost:3000/ \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "testTopic",
    "message": "Hello Kafka from NestJS"
  }'
```

Response:
```json
{"message":"Message emitted"}
```

2. **Verify Consumer Output:**
Inspect the application terminal logs:
```text
[Nest] LOG [TestConsumer] Hello Kafka from NestJS
```

3. **Simulating DLQ Failure:**
Uncomment line 30 in `src/kafka/test.consumer.ts` (`throw new Error('Testing error! ');`) and restart the app. Sending a message will trigger:
- 3 sequential retry logs (`Error consuming message, executing retry 1/3...`)
- Error escalation log: `Error consuming message. Adding to DLQ`
- Insertion into MongoDB database `nestjs-kafka-dlq`, collection `dlq`.

---

### Running Tests

```bash
# Execute unit tests
pnpm run test

# Execute test coverage analysis
pnpm run test:cov

# Execute end-to-end tests
pnpm run test:e2e
```

---

## 📄 License & Author

Developed by [@fabogit](https://github.com/fabogit).
