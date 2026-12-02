# Event-Driven Microservices with the Saga Pattern

![Java](https://img.shields.io/badge/Java-21-orange)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.5.3-brightgreen)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9-black)
![Docker](https://img.shields.io/badge/Docker-Compose-blue)
![License: MIT](https://img.shields.io/badge/License-MIT-yellow)

A hands-on e-commerce order flow built from **independent Spring Boot microservices** that talk to each other only through **Apache Kafka events**.
It implements the **choreography-based Saga pattern** to keep data consistent across services without a distributed transaction, including **compensating transactions** that roll back work when something fails.

If you have never heard of the Saga pattern, start with [What is a Saga?](#what-is-a-saga). If you just want to run it, jump to [How to run](#how-to-run).

---

## Table of contents

- [The problem this project solves](#the-problem-this-project-solves)
- [What is a Saga?](#what-is-a-saga)
- [Choreography vs. orchestration](#choreography-vs-orchestration)
- [Architecture](#architecture)
- [How the saga flows in this project](#how-the-saga-flows-in-this-project)
- [Kafka topics and events](#kafka-topics-and-events)
- [Key design decisions](#key-design-decisions)
- [Tech stack](#tech-stack)
- [Project structure](#project-structure)
- [How to run](#how-to-run)
- [Try the three saga scenarios](#try-the-three-saga-scenarios)
- [API reference](#api-reference)
- [Troubleshooting](#troubleshooting)
- [Possible improvements](#possible-improvements)
- [License](#license)

---

## The problem this project solves

When a customer places an order, three things must happen:

1. An **order** is recorded.
2. **Stock** is reserved for the product.
3. The customer is **charged**.

In a monolith, all three tables live in one database, so you wrap them in **one ACID transaction**: either everything commits or everything rolls back.

In a microservice architecture, each service **owns its own database** (Order DB, Product DB, Payment DB). There is no single transaction that spans all three. So what happens if stock is reserved but the payment is declined? Without a plan, you end up with stock that is "reserved" forever for an order that never completes.

Classic distributed transactions (two-phase commit, 2PC) are one answer, but they lock resources across services, scale poorly, and are not supported by most modern databases and message brokers. The **Saga pattern** is the widely used alternative.

---

## What is a Saga?

A **saga** is a sequence of **local transactions**. Each service:

1. Does its own work in its **own database** (a normal, local transaction).
2. **Publishes an event** saying what happened.
3. The next service **reacts to that event** and performs its own local transaction.

If a step fails, the saga does not "roll back" in the database sense (earlier steps are already committed). Instead, it runs **compensating transactions**: business actions that **undo** the effect of earlier steps.

| Step | Action | Compensating action (undo) |
|------|--------|----------------------------|
| 1 | Create order (`PENDING`) | Mark order `REJECTED` |
| 2 | Reserve stock | Release stock back to inventory |
| 3 | Charge payment | *(last step: nothing after it can fail, so no undo needed)* |

### A real-life analogy

Booking a holiday: you book a **flight**, then a **hotel**, then a **car**. If the car rental fails, you don't "un-happen" the flight booking. You **cancel** the hotel and **cancel** the flight. Each cancellation is a compensating transaction. That is exactly what a saga does.

### Trade-off: eventual consistency

With a saga, the system is **eventually consistent**: for a short moment an order is `PENDING` while the other services do their work. That's why the order API returns **`202 Accepted`** and the client checks the final status afterwards.

---

## Choreography vs. orchestration

There are two ways to coordinate a saga:

| | **Choreography** (used here) | **Orchestration** |
|---|---|---|
| Who decides the next step? | Each service listens to events and decides for itself | A central "orchestrator" tells each service what to do |
| Coupling | Services only know about **events**, not each other | Services are coordinated by one component |
| Good for | Small/medium flows with few steps | Complex flows with many steps and branches |
| Downside | The overall flow is spread across services | The orchestrator is an extra component to build and run |

This project uses **choreography**: no service calls another service directly; they only publish and consume Kafka events.

---

## Architecture

```mermaid
flowchart LR
    Client([Client / Postman / curl])

    subgraph Services
        OS[Order Service<br/>:8081<br/>H2: ordersdb]
        PS[Products Service<br/>:8082<br/>H2: productsdb]
        PAY[Payment Service<br/>:8083<br/>H2: paymentsdb]
        ES[Email Notification<br/>Service :8084]
    end

    K[(Apache Kafka<br/>:9092)]
    CORE[[core module<br/>shared event classes<br/>+ topic names]]

    Client -- REST --> OS
    Client -- REST --> PS
    Client -- REST --> PAY

    OS <-- events --> K
    PS <-- events --> K
    PAY <-- events --> K
    K -- events --> ES

    CORE -. used by .-> OS
    CORE -. used by .-> PS
    CORE -. used by .-> PAY
    CORE -. used by .-> ES
```

| Module | Port | Responsibility | Database |
|---|---|---|---|
| [`core`](core) | – | Shared library: event classes (Java records) and Kafka topic names | – |
| [`OrderService`](OrderService) | 8081 | Creates orders, starts the saga, and approves or rejects the order at the end | H2 `ordersdb` |
| [`ProductsMicroservice`](ProductsMicroservice) | 8082 | Manages products and stock; reserves stock and releases it (compensation) | H2 `productsdb` |
| [`PaymentService`](PaymentService) | 8083 | Charges the customer; uses a fake payment gateway that declines amounts above a limit | H2 `paymentsdb` |
| [`EmailNotificationService`](EmailNotificationService) | 8084 | Listens to final saga outcomes and "sends" an email (logs it) | – |

Each service follows the **database-per-service** pattern: no service reads another service's tables.

---

## How the saga flows in this project

### 1. Happy path: order approved

```mermaid
sequenceDiagram
    autonumber
    actor C as Client
    participant O as Order Service
    participant K as Kafka
    participant P as Products Service
    participant Pay as Payment Service
    participant E as Email Service

    C->>O: POST /orders
    O->>O: Save order (PENDING)
    O-->>C: 202 Accepted (orderId)
    O->>K: OrderCreatedEvent
    K->>P: OrderCreatedEvent
    P->>P: Reserve stock (quantity -= n)
    P->>K: ProductReservedEvent
    K->>Pay: ProductReservedEvent
    Pay->>Pay: Charge (amount <= limit) → SUCCESS
    Pay->>K: PaymentProcessedEvent
    K->>O: PaymentProcessedEvent
    O->>O: Order → APPROVED
    O->>K: OrderApprovedEvent
    K->>E: OrderApprovedEvent
    E->>E: "Your order is CONFIRMED"
```

### 2. Failure at step 2: not enough stock

Nothing was changed yet, so the only compensation is rejecting the order.

```mermaid
sequenceDiagram
    autonumber
    participant O as Order Service
    participant K as Kafka
    participant P as Products Service
    participant E as Email Service

    O->>K: OrderCreatedEvent
    K->>P: OrderCreatedEvent
    P->>P: Stock too low / product not found
    P->>K: ProductReservationFailedEvent
    K->>O: ProductReservationFailedEvent
    O->>O: Order → REJECTED (reason saved)
    O->>K: OrderRejectedEvent
    K->>E: OrderRejectedEvent
    E->>E: "Sorry, your order FAILED"
```

### 3. Failure at step 3: payment declined (compensation)

Stock was already reserved, so it has to be **given back**. This is the compensating transaction.

```mermaid
sequenceDiagram
    autonumber
    participant O as Order Service
    participant K as Kafka
    participant P as Products Service
    participant Pay as Payment Service
    participant E as Email Service

    O->>K: OrderCreatedEvent
    K->>P: OrderCreatedEvent
    P->>P: Reserve stock
    P->>K: ProductReservedEvent
    K->>Pay: ProductReservedEvent
    Pay->>Pay: amount > limit → FAILED
    Pay->>K: PaymentFailedEvent
    K->>P: PaymentFailedEvent
    Note over P: COMPENSATION
    P->>P: Release stock (quantity += n)
    P->>K: ProductReservationCancelledEvent
    K->>O: ProductReservationCancelledEvent
    O->>O: Order → REJECTED
    O->>K: OrderRejectedEvent
    K->>E: OrderRejectedEvent
```

### Order state machine

```mermaid
stateDiagram-v2
    [*] --> PENDING: POST /orders
    PENDING --> APPROVED: PaymentProcessedEvent
    PENDING --> REJECTED: ProductReservationFailedEvent
    PENDING --> REJECTED: ProductReservationCancelledEvent
    APPROVED --> [*]
    REJECTED --> [*]
```

---

## Kafka topics and events

All topic names live in one place, [`KafkaTopics`](core/src/main/java/com/pavithran/core/events/KafkaTopics.java), so producers and consumers can never disagree on a name. Each service **creates the topics it produces to** (3 partitions each).

| Topic | Event | Produced by | Consumed by |
|---|---|---|---|
| `product-created-events-topic` | `ProductCreatedEvent` | Products | Email |
| `order-created-events` | `OrderCreatedEvent` | Order | Products |
| `product-reserved-events` | `ProductReservedEvent` | Products | Payment |
| `product-reservation-failed-events` | `ProductReservationFailedEvent` | Products | Order |
| `payment-processed-events` | `PaymentProcessedEvent` | Payment | Order |
| `payment-failed-events` | `PaymentFailedEvent` | Payment | Products |
| `product-reservation-cancelled-events` | `ProductReservationCancelledEvent` | Products | Order |
| `order-approved-events` | `OrderApprovedEvent` | Order | Email |
| `order-rejected-events` | `OrderRejectedEvent` | Order | Email |

---

## Key design decisions

These are the details that make a saga reliable in practice:

- **Idempotent consumers.** Kafka guarantees *at-least-once* delivery, so the same event can arrive twice. Every handler checks first whether it has already done the work (an existing reservation, payment, or a non-`PENDING` order) and skips duplicates.
- **Order ID as the message key.** Every event for one order goes to the **same partition**, so events for one order are processed **in order**.
- **Reliable producers.** `acks=all` and `enable.idempotence=true` make sure an event is stored by Kafka and isn't duplicated by producer retries.
- **Safe deserialization.** `ErrorHandlingDeserializer` wraps the `JsonDeserializer`, so one malformed message doesn't crash the consumer in an endless loop. `trusted.packages` only allows classes from `com.pavithran.core.events`.
- **Shared event contract.** Events live in the `core` module as immutable Java `record`s, shared by every service, so producers and consumers always agree on the message format.
- **Explicit topic creation.** `allow.auto.create.topics=false` stops consumers from auto-creating a topic with the wrong settings. The producing service creates it with 3 partitions.
- **Async API semantics.** `POST /orders` returns **`202 Accepted`** (not `201 Created`) because the result is decided later by the saga. The client polls `GET /orders/{id}`.
- **Database per service.** Each service has its own H2 in-memory database; services share data only through events.

---

## Tech stack

| Area | Technology |
|---|---|
| Language | Java 21 |
| Framework | Spring Boot 3.5.3 (Web, Data JPA) |
| Messaging | Apache Kafka 3.9 (KRaft mode, no ZooKeeper), Spring for Apache Kafka |
| Database | H2 in-memory (one per service) |
| Build | Maven (Maven Wrapper included in each module) |
| Infrastructure | Docker Compose |

---

## Project structure

```text
event-driven-microservices-saga/
├── docker-compose.yml            # Single-node Kafka broker
├── core/                         # Shared events + topic names (plain library jar)
│   └── src/main/java/com/pavithran/core/events/
├── OrderService/                 # :8081 – starts and finishes the saga
│   └── src/main/java/com/pavithran/orderservice/
│       ├── controller/  service/  handler/OrderSagaHandler.java
│       ├── entity/      repository/  config/KafkaConfig.java
├── ProductsMicroservice/         # :8082 – stock reservation + compensation
│   └── src/main/java/com/pavithranApp/ProductsMicroservice/
│       ├── Controllers/ Service/InventoryService.java  Handler/OrderEventsHandler.java
├── PaymentService/               # :8083 – payment step
│   └── src/main/java/com/pavithran/paymentservice/
│       ├── controller/  service/  handler/ProductReservedHandler.java
└── EmailNotificationService/     # :8084 – final notification
    └── src/main/java/com/pavithran/EmailNotificationService/Handler/
```

---

## How to run

### Prerequisites

- **JDK 21** (`java -version`)
- **Docker Desktop** (or Docker Engine with Compose), running
- **Git**
- Free ports: `9092`, `8081`, `8082`, `8083`, `8084`

Maven does **not** need to be installed; each module includes the Maven Wrapper (`mvnw` / `mvnw.cmd`).

### 1. Clone the repository

```bash
git clone https://github.com/pavithrang-dev/event-driven-microservices-saga.git
cd event-driven-microservices-saga
```

### 2. Start Kafka

```bash
docker compose up -d
docker ps          # the "kafka" container should be Up
```

### 3. Install the shared `core` module

Every service depends on `core`, so it must be installed into your local Maven repository (`~/.m2`) **first**.

```bash
# macOS / Linux
cd core && ./mvnw install && cd ..
```

```powershell
# Windows (PowerShell)
cd core; .\mvnw.cmd install; cd ..
```

> Run this step again whenever you change a class in `core`.

### 4. Start the four services

Open **four terminals** (one per service) from the project root:

```bash
# Terminal 1
cd ProductsMicroservice && ./mvnw spring-boot:run

# Terminal 2
cd OrderService && ./mvnw spring-boot:run

# Terminal 3
cd PaymentService && ./mvnw spring-boot:run

# Terminal 4
cd EmailNotificationService && ./mvnw spring-boot:run
```

On Windows use `.\mvnw.cmd spring-boot:run` instead of `./mvnw spring-boot:run`.

You can also run each `*Application` class directly from IntelliJ IDEA or VS Code.

> **Start-up order:** each service creates only the topics it **produces** to. Until all four services are up, you may see warnings like `UNKNOWN_TOPIC_OR_PARTITION` in the logs. These are harmless; they stop once every service has started and created its topics. Wait until all four are up before sending requests.

### 5. Stop everything

Press `Ctrl + C` in each service terminal, then:

```bash
docker compose down
```

> The databases are **in-memory**, so all products and orders are lost when a service restarts.

---

## Try the three saga scenarios

The examples use `curl` (Git Bash / macOS / Linux). PowerShell equivalents follow below.

### Step 0: create a product with 10 units in stock

```bash
curl -X POST http://localhost:8082/products \
  -H "Content-Type: application/json" \
  -d '{"title":"iPhone 15","price":800,"quantity":10}'
```

The response body is the new **product ID**. Copy it; it's used as `<PRODUCT_ID>` below.
The Email service logs `Received a new Event: iPhone 15`.

### Scenario 1: happy path (order approved)

```bash
curl -X POST http://localhost:8081/orders \
  -H "Content-Type: application/json" \
  -d '{"productId":"<PRODUCT_ID>","quantity":2,"amount":1600,"customerEmail":"john@example.com"}'
```

You get `202 Accepted` with `"status":"PENDING"` and an order `id`. A moment later:

```bash
curl http://localhost:8081/orders/<ORDER_ID>             # "status": "APPROVED"
curl http://localhost:8082/products/<PRODUCT_ID>         # "quantity": 8
curl http://localhost:8083/payments/order/<ORDER_ID>     # "status": "SUCCESS"
```

Email service log: `EMAIL to john@example.com: Your order ... is CONFIRMED`

### Scenario 2: not enough stock (rejected at step 2)

```bash
curl -X POST http://localhost:8081/orders \
  -H "Content-Type: application/json" \
  -d '{"productId":"<PRODUCT_ID>","quantity":100,"amount":500,"customerEmail":"john@example.com"}'
```

`GET /orders/<ORDER_ID>` returns `"status":"REJECTED"`, `"reason":"Insufficient stock"`. Stock is unchanged and no payment is created.

### Scenario 3: payment declined (compensation)

The fake payment gateway declines any amount above **10000** (`payment.max-amount` in [PaymentService/src/main/resources/application.properties](PaymentService/src/main/resources/application.properties)).

```bash
curl -X POST http://localhost:8081/orders \
  -H "Content-Type: application/json" \
  -d '{"productId":"<PRODUCT_ID>","quantity":1,"amount":50000,"customerEmail":"john@example.com"}'
```

Watch the logs:

1. **Products:** `Reserved 1 of product ... Stock left: 7`
2. **Payment:** `Payment FAILED for order ...: Payment declined: amount 50000 exceeds limit 10000`
3. **Products:** `COMPENSATION: released 1 of product ... Stock now: 8`
4. **Order:** `Order ... REJECTED: Payment declined ...`
5. **Email:** `EMAIL to john@example.com: Sorry, your order ... FAILED`

The stock is back to its previous value: the compensating transaction undid the reservation.

### PowerShell equivalents (Windows)

```powershell
$productId = Invoke-RestMethod -Method Post -Uri http://localhost:8082/products `
  -ContentType "application/json" -Body '{"title":"iPhone 15","price":800,"quantity":10}'

$order = Invoke-RestMethod -Method Post -Uri http://localhost:8081/orders -ContentType "application/json" `
  -Body (@{ productId = $productId; quantity = 2; amount = 1600; customerEmail = "john@example.com" } | ConvertTo-Json)

Start-Sleep -Seconds 2
Invoke-RestMethod http://localhost:8081/orders/$($order.id)
Invoke-RestMethod http://localhost:8082/products/$productId
Invoke-RestMethod http://localhost:8083/payments/order/$($order.id)
```

### Inspect the databases (H2 console)

| Service | URL | JDBC URL |
|---|---|---|
| Order | http://localhost:8081/h2-console | `jdbc:h2:mem:ordersdb` |
| Products | http://localhost:8082/h2-console | `jdbc:h2:mem:productsdb` |
| Payment | http://localhost:8083/h2-console | `jdbc:h2:mem:paymentsdb` |

Username `sa`, empty password.

### Inspect Kafka topics

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic order-created-events --from-beginning
```

---

## API reference

| Service | Method | Endpoint | Body / notes |
|---|---|---|---|
| Products | `POST` | `/products` | `{"title","price","quantity"}` → `201` + product ID |
| Products | `GET` | `/products/{productId}` | Product with current stock |
| Order | `POST` | `/orders` | `{"productId","quantity","amount","customerEmail"}` → `202` + order (`PENDING`) |
| Order | `GET` | `/orders/{orderId}` | Order with `status` (`PENDING` / `APPROVED` / `REJECTED`) and `reason` |
| Payment | `GET` | `/payments/order/{orderId}` | Payment for the order (`SUCCESS` / `FAILED`) |

---

## Troubleshooting

| Problem | Fix |
|---|---|
| `Could not find artifact com.pavithran:core:jar:0.0.1-SNAPSHOT` | Run `mvnw install` in the `core` folder first (step 3). |
| `Connection to node -1 (localhost:9092) could not be established` | Kafka isn't running. Start Docker Desktop, then `docker compose up -d`. |
| `UNKNOWN_TOPIC_OR_PARTITION` warnings | Not all services are started yet. Start all four and wait a few seconds. |
| `Port 808x was already in use` | Stop the other process or change `server.port` in that service's `application.properties`. |
| Order stays `PENDING` | Check that the Products and Payment services are running and look at their logs. |
| Windows: `Cannot start maven from wrapper` on first run | The wrapper's first download was interrupted (often by antivirus). Just run the command again. |

---

## Possible improvements

This project focuses on the saga pattern itself. A production system would also add:

- **Transactional Outbox pattern**: today the database save and the Kafka send are two separate operations; an outbox table would guarantee an event is published if and only if the local transaction commits.
- **Retries and Dead Letter Topics** (`DefaultErrorHandler` + `DeadLetterPublishingRecoverer`) for messages that keep failing.
- **Real email sending** with `JavaMailSender`.
- **Persistent databases** (PostgreSQL/MySQL) and **Dockerfiles** so the whole system starts with one `docker compose up`.
- **Integration tests** with Testcontainers or embedded Kafka covering all three scenarios.
- **Observability**: distributed tracing (Micrometer + Zipkin) to follow one order across all services.
- **Orchestration-based variant** for comparison.

---

## License

This project is licensed under the [MIT License](LICENSE).

---

## Author

**Pavithran G** – [GitHub @pavithrang-dev](https://github.com/pavithrang-dev)

If you found this project useful for learning the Saga pattern, consider giving it a ⭐.
