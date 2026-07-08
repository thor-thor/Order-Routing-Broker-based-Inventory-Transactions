<<<<<<< HEAD
# Event-Driven Order Processing Pipeline

An event-driven microservices architecture simulating real-world e-commerce checkout and order processing. The system implements production-grade distributed system patterns using **FastAPI**, **PostgreSQL**, **RabbitMQ**, and **Redis** under **Docker Compose**.

This repository is designed to demonstrate distributed systems fundamentals for interviews at both top product companies (Google, Amazon, Microsoft) and service companies (TCS, Infosys, Accenture).

---

## System Architecture

The pipeline consists of four independent microservices interacting via a **Choreography-based Saga pattern** over a RabbitMQ topic exchange:

```mermaid
flowchart TD
    subgraph Client [Client / Frontend]
        C[Place Order / POST /orders]
    end

    subgraph Broker [RabbitMQ Event Broker]
        EX((order_pipeline exchange))
        DLX((dlx_exchange))
        DLQ[(dead_letter_queue)]
    end

    subgraph Services [Microservices & Databases]
        subgraph Order Service
            OS[Order API] --> O_DB[(order_db)]
        end
        
        subgraph Inventory Service
            IS[Inventory Listener] --> I_DB[(inventory_db)]
            IS --> R_Cache[(Redis Cache)]
        end
        
        subgraph Payment Service
            PS[Payment Listener] --> P_DB[(payment_db)]
        end
        
        subgraph Notification Service
            NS[Notification Listener] --> N_DB[(notification_db)]
        end
    end

    C -->|1. Submit Order with Idempotency-Key| OS
    OS -->|2. Publish OrderCreated| EX
    
    EX -->|3. Route order.created| IS
    IS -->|4. Reserve Stock & Invalidate Cache| IS
    
    IS -->|5. Publish InventoryReserved| EX
    IS -.->|5. Publish InventoryInsufficient| EX
    
    EX -->|6. Route inventory.reserved| PS
    PS -->|7. Process Payment| PS
    
    PS -->|8. Publish PaymentCompleted| EX
    PS -.->|8. Publish PaymentFailed| EX
    
    EX -->|9. Route payment.completed| OS
    EX -->|9. Route payment.failed / compensating rollback| OS
    EX -->|9. Route terminal events| NS
    
    OS -->|10. Publish OrderCancelled| EX
    EX -->|11. Route order.cancelled / compensating release| IS
    
    %% Error Flow to DLQ
    Services -.->|Failures after 3 retries| DLX
    DLX --> DLQ
```

### Core Flow Stages
1. **Order Service** accepts a checkout payload, creates an order in `PENDING` status, and publishes `OrderCreated`.
2. **Inventory Service** consumes `OrderCreated`, checks stock levels using **Redis (Cache-Aside)**, locks rows in **PostgreSQL** using pessimistic locking (`FOR UPDATE`), deducts stock, creates a `RESERVED` reservation, and publishes `InventoryReserved`. (If stock is unavailable, it publishes `InventoryInsufficient`).
3. **Payment Service** consumes `InventoryReserved`, charges the client (simulated transaction with configurable failure rate), and publishes `PaymentCompleted`. (If payment fails, it publishes `PaymentFailed`).
4. **Order Service** consumes final state events:
   - On `PaymentCompleted`: Transitions order to `COMPLETED`.
   - On `PaymentFailed` or `InventoryInsufficient`: Transitions order to `CANCELLED` and publishes `OrderCancelled`.
5. **Inventory Service** consumes `OrderCancelled` (Compensating action): Releases the reserved stock back to active inventory.
6. **Notification Service** listens to terminal events (`PaymentCompleted`, `PaymentFailed`, `InventoryInsufficient`) and sends mock notifications.

---

## Setup & Running Instructions

### Prerequisites
- Docker & Docker Compose installed.
- Python 3.11+ (optional, only needed if running validation script directly).

### Option A: Run with Docker Compose (Recommended)
1. **Spin up the stack**:
   ```bash
   docker compose up --build -d
   ```
2. **Verify containers are running**:
   ```bash
   docker compose ps
   ```

### Option B: Run Locally (Without Docker Fallback)
If you do not have Docker installed, the codebase supports an in-memory fallback. It uses SQLite files (via `aiosqlite`) for databases, an in-memory queue dispatcher for RabbitMQ, and in-memory key-value lists for Redis cache.

1. **Install python packages**:
   ```bash
   pip install fastapi uvicorn sqlalchemy aiosqlite pydantic pydantic-settings python-json-logger tenacity aio-pika
   ```
2. **Launch all services concurrently in mock mode**:
   ```bash
   python scripts/run_no_docker.py
   ```
   *This boots up Order (8000), Inventory (8001), Payment (8002), and Notification (8003) services in a single asyncio event loop.*

---

- **Order Service**: `http://localhost:8000`
- **Inventory Service**: `http://localhost:8001`
- **Payment Service**: `http://localhost:8002`
- **Notification Service**: `http://localhost:8003`
- **RabbitMQ Dashboard**: `http://localhost:15672` (Username: `guest` | Password: `guest` - Option A only)

---

## Manual Verification & Testing (curl)

### 1. Seed Stock (Inventory Service)
Seed 10 items of product `laptop` in the database:
```bash
curl -X POST http://localhost:8001/inventory/stock \
  -H "Content-Type: application/json" \
  -d '{"product_id": "laptop", "quantity": 10}'
```

### 2. Place Order - Happy Path (Payment Succeeds)
Ensure payment failure rate is set to 0.0:
```bash
curl -X POST http://localhost:8002/payment/failure-rate \
  -H "Content-Type: application/json" \
  -d '{"rate": 0.0}'
```

Submit order using a unique **Idempotency-Key**:
```bash
curl -X POST http://localhost:8000/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: key-happy-123" \
  -d '{
    "customer_id": "cust_alex",
    "items": [
      {"product_id": "laptop", "quantity": 2, "unit_price": 1200.0}
    ]
  }'
```
*Observe response header `X-Correlation-ID`.*

### 3. Check Order Status
Replace `{order_id}` with the UUID from the response:
```bash
curl http://localhost:8000/orders/{order_id}
```
Status should transition to `COMPLETED` after ~3 seconds.

### 4. Trace the Order (Structured JSON Logging)
Verify the distributed tracing log outputs using docker logs:
```bash
docker compose logs | grep "<correlation_id>"
```
You will see the correlation ID traverse from `order-service` -> `inventory-service` -> `payment-service` -> `notification-service`.

### 5. Place Order - Rollback Path (Payment Fails)
Set payment failure rate to 1.0 (100% fail):
```bash
curl -X POST http://localhost:8002/payment/failure-rate \
  -H "Content-Type: application/json" \
  -d '{"rate": 1.0}'
```

Submit order:
```bash
curl -X POST http://localhost:8000/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: key-fail-123" \
  -d '{
    "customer_id": "cust_bob",
    "items": [
      {"product_id": "laptop", "quantity": 1, "unit_price": 1200.0}
    ]
  }'
```

Poll status:
```bash
curl http://localhost:8000/orders/{order_id}
```
The status will resolve to `CANCELLED`.
Checking inventory stock of `laptop` will verify that the stock reserved was released back to `8` (was 10, happy path reserved 2, fail path reserved 1 and released it).
```bash
curl http://localhost:8001/inventory/laptop
```

---

## Automated E2E Verification
Run the verification script to automatically execute these test flows:
```bash
python scripts/test_flow.py
```

---

## Design Decisions & Interview Q&A

### 1. Choreography vs. Orchestration Saga
* **Q: Why did you choose Choreography over Orchestration for this Saga?**
  * **Answer**: 
    - **No Single Point of Failure**: Orchestration requires a central engine to direct transactions. If that orchestrator crashes, the entire workflow halts. Choreography is decentralized; services interact reactively by listening to event streams.
    - **Low Coupling**: Services don't need to know about the internals of other services. Inventory Service listens to `OrderCreated` and payment listens to `InventoryReserved`. Adding new steps (e.g., shipping, loyalty points) only requires subscribing to an event, without modifying a central orchestration script.
    - **Performance**: High throughput as there is no central orchestrator causing bottlenecks.
  * **Q: When would Orchestration be a better choice?**
    - **Answer**: When the business flow is highly complex (e.g., 10+ steps) and hard to reason about, or when we need a central authority to view the state of the transaction. Choreography can suffer from "brain-spaghetti" where it's hard to trace the entire flow without distributed tracing tools.

### 2. Database-per-Service Pattern & Concurrency
* **Q: Why Database-per-Service? How do you ensure data consistency?**
  * **Answer**: 
    - **Loose Coupling**: Services can modify their schemas without breaking other services. They can also use different databases (e.g., PostgreSQL for orders, MongoDB for catalogs).
    - **No Shared Resource Bottleneck**: Databases aren't shared, avoiding cross-service connection pool exhaustion.
    - **Consistency**: We use the **Saga Pattern** for eventual consistency. Since we don't have distributed transactions (2-Phase Commit is slow and blocks resources), we execute local transactions. If a downstream service fails, we publish compensating events to rollback upstream local changes.
* **Q: How do you prevent stock double-booking under high concurrent requests?**
  * **Answer**: We use **Pessimistic Locking** (`SELECT ... FOR UPDATE` in SQLAlchemy) on the physical `stock` row inside the transaction. During stock check, the service locks the row, validates stock, subtracts the quantity, creates a reservation, and commits. Concurrently competing requests block until the lock is released.

### 3. Message Broker Choice (RabbitMQ vs. Kafka)
* **Q: Why choose RabbitMQ over Apache Kafka for this pipeline?**
  * **Answer**: 
    - **Message Broker vs. Event Streaming Log**: RabbitMQ is a traditional message broker designed for routing tasks/messages with high-granularity routing rules. Kafka is an append-only distributed commit log designed for streaming high volumes of real-time history data.
    - **Routing Flexibility**: RabbitMQ has built-in exchange configurations (Direct, Topic) and routing keys that allow us to route events easily.
    - **Poison Pills & DLQ**: RabbitMQ handles failures elegantly on a per-message level, allowing dead-letter routing to a DLQ without blocking other messages in a partition (which happens in Kafka due to ordered partition processing).
    - **Resource Efficiency**: RabbitMQ runs easily on developer environments, whereas Kafka demands a KRaft/Zookeeper cluster consuming heavy memory and CPU.

### 4. Resilient Message Consumption (Idempotency, Retries & DLQ)
* **Q: Why do you need Idempotency? How did you implement it?**
  * **Answer**: In distributed systems, **at-least-once message delivery** is the norm. Network drops during acknowledgments can cause RabbitMQ to re-deliver a message. To prevent duplicate executions (e.g. charging a card twice or double-deducting stock), we must process events idempotently:
    1. **Message Deduplication**: We store consumed `event_id`s in a `processed_events` table in the database.
    2. **Atomic Checks**: The check and insertion are executed *inside* the same database transaction as the business logic. If `event_id` exists, we discard the message and ack. If not, we insert it, run the logic, and commit.
* **Q: What is your retry strategy? What happens when a message keeps failing?**
  * **Answer**: 
    - We use **Exponential Backoff** using the `tenacity` library. If a transient error occurs (e.g., database deadlock or temporary broker drop), we retry up to 3 times, increasing wait times between retries.
    - **Dead-Letter Queue (DLQ)**: If a message fails all 3 attempts (indicating a non-transient bug or "poison pill"), we reject the message *without* requeuing. RabbitMQ automatically routes this rejected message to the `dead_letter_queue` via the Dead Letter Exchange (DLX). This prevents blocking other messages and lets engineers inspect/replay it.

### 5. Distributed Tracing & Correlation ID
* **Q: Explain how you track an order through all microservices.**
  * **Answer**: We implement **Correlation IDs**:
    1. The client sends a request (or order-service generates a UUID) which is stored as `correlation_id` in Python's `contextvars`.
    2. Any log statement uses a custom JSON formatter that automatically pulls the `correlation_id` from the context and prints it in the log record.
    3. When publishing an event to RabbitMQ, we inject the `correlation_id` into the message header properties.
    4. The downstream consumer extracts the `correlation_id` from the AMQP headers, stores it in its local `contextvars` before executing the handler, and passes it forward in any subsequent events.
=======
# Order-Routing-Broker-based-Inventory-Transactions
>>>>>>> 2fab5e249d634608233a172b94ffcab450805225
