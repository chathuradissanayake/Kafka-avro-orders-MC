# Kafka Avro Orders Assignment

## Project Overview

This project demonstrates a **Kafka-based order processing system** using **Python** and **Avro serialization**.

The system includes:

- **Producer**: Sends order messages to a Kafka topic.
- **Consumer**: Reads orders, processes them with:
  - **Retry logic** for temporary failures
  - **Dead Letter Queue (DLQ)** for permanently failed messages
  - **Real-time aggregation** of order prices
- **Topics**:
  - `orders`: Main topic for order messages
  - `orders-dlq`: For permanently failed orders
  - `orders-aggregates`: For running averages of prices
- Demonstrates live Kafka messaging with Avro serialization.

**Technologies Used:**

- Kafka & Zookeeper (via Docker)
- Python 3.11+
- kafka-python
- fastavro (Avro serialization)
- Docker & Docker Compose

---

## Project Structure

```
kafka-avro-orders/
│
├── producer.py              # Producer script
├── consumer.py              # Consumer script with retry & DLQ
├── schemas/                 # Avro schema files
│   ├── order.avsc
│   ├── dlq.avsc
│   └── aggregate.avsc
├── requirements.txt
├── README.md
└── .venv/                   # Python virtual environment (ignored in git)
```

---

## Setup Instructions

### 1. Install prerequisites

- Install **Python 3.11+**  
- Install **Docker & Docker Compose**  
- Install Python packages:

```bash
python -m venv .venv
.venv\Scripts\activate        # Windows
# OR
source .venv/bin/activate     # Linux / Mac

pip install -r requirements.txt
```

---

### 2. Start Kafka & Zookeeper (Docker)

```bash
docker compose up -d
```

Check containers:

```bash
docker ps
```

You should see:

```
kafka-avro-orders-kafka-1
kafka-avro-orders-zookeeper-1
```

---

### 3. Create Kafka Topics

Enter Kafka container:

```bash
docker exec -it kafka-avro-orders-kafka-1 bash
```

Create topics:

```bash
kafka-topics --create --topic orders --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
kafka-topics --create --topic orders-dlq --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
kafka-topics --create --topic orders-aggregates --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

Verify topics:

```bash
kafka-topics --list --bootstrap-server localhost:9092
```

Expected output:

```
orders
orders-dlq
orders-aggregates
```

Exit container:

```bash
exit
```

---

### 4. Running the Producer

```bash
python producer.py
```

- Produces **50 orders** by default (adjustable)  
- Order IDs are **integers** starting from 1  
- Prints each produced order in terminal

---

### 5. Running the Consumer

```bash
python consumer.py
```

Expected output:

```
Processed order 1 price=123.45 -> runningAvg=123.45 count=1
Processed order 2 price=210.12 -> runningAvg=166.78 count=2
Temporary failure (attempt 1): downstream unavailable
Sent to DLQ: {...}
```

---

### 6. Viewing DLQ / Aggregate Messages

```bash
docker exec -it kafka-avro-orders-kafka-1 bash

kafka-console-consumer --bootstrap-server localhost:9092 \
    --topic orders-dlq --from-beginning
```

For aggregates:

```bash
kafka-console-consumer --bootstrap-server localhost:9092 \
    --topic orders-aggregates --from-beginning
```

---

### 7. Stop Kafka & Docker

```bash
docker compose down
```

---

## Notes

- Producer and Consumer **both use Avro serialization** via `fastavro`  
- Running average calculation is **global** across all orders; can be modified per product  
- DLQ ensures **permanently failed messages are not lost**  
- Temporary failures are retried with **exponential backoff**

---

## Requirements File (`requirements.txt`)

```
kafka-python==2.2.0
fastavro==1.8.3
```

---

## Optional Improvements

- Add logging instead of print statements for better demo output  
- Modify aggregation logic to calculate running average **per product**  
- Add more products or dynamic data generation for testing
