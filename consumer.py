# consumer.py
import time
import json
import pathlib
import random
import sqlite3
from kafka import KafkaConsumer, KafkaProducer
from fastavro import parse_schema, schemaless_reader, schemaless_writer
from io import BytesIO

BROKER = "localhost:9092"
SRC_TOPIC = "orders"
DLQ_TOPIC = "orders-dlq"
AGG_TOPIC = "orders-aggregates"
DB_PATH = pathlib.Path("data/orders.db")

# Ensure data folder exists
DB_PATH.parent.mkdir(parents=True, exist_ok=True)

# load schemas
ORDER_SCHEMA = parse_schema(json.loads(pathlib.Path("schemas/order.avsc").read_text()))
DLQ_SCHEMA = parse_schema(json.loads(pathlib.Path("schemas/dlq.avsc").read_text()))
AGG_SCHEMA = parse_schema(json.loads(pathlib.Path("schemas/aggregate.avsc").read_text()))

consumer = KafkaConsumer(
    SRC_TOPIC,
    bootstrap_servers=[BROKER],
    auto_offset_reset='earliest',
    enable_auto_commit=False,
    group_id='orders-processor'
)

producer = KafkaProducer(bootstrap_servers=[BROKER])

def avro_deserialize(schema, raw_bytes):
    bio = BytesIO(raw_bytes)
    return schemaless_reader(bio, schema)

def avro_serialize(schema, record):
    bio = BytesIO()
    schemaless_writer(bio, schema, record)
    return bio.getvalue()

# DB helpers
def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        CREATE TABLE IF NOT EXISTS aggregates (
            product TEXT PRIMARY KEY,
            avgPrice REAL,
            count INTEGER,
            last_updated INTEGER
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS dlq (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            order_json TEXT,
            error_message TEXT,
            attempts INTEGER,
            failed_at INTEGER
        )
    """)
    conn.commit()
    conn.close()

def upsert_aggregate(product, avgPrice, count):
    ts = int(time.time() * 1000)
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        INSERT INTO aggregates(product, avgPrice, count, last_updated)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(product) DO UPDATE SET
          avgPrice=excluded.avgPrice,
          count=excluded.count,
          last_updated=excluded.last_updated
    """, (product, avgPrice, count, ts))
    conn.commit()
    conn.close()

def insert_dlq(order, error_message, attempts):
    ts = int(time.time() * 1000)
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        INSERT INTO dlq(order_json, error_message, attempts, failed_at)
        VALUES (?, ?, ?, ?)
    """, (json.dumps(order) if order is not None else None, str(error_message), attempts, ts))
    conn.commit()
    conn.close()

# running stats per product (keep in-memory for speed; persisted to DB anyway)
stats = {}  # product -> {count: int, total: float}

MAX_RETRIES = 3
BASE_BACKOFF = 1.0

def process_order(order):
    """
    Business logic to process an order.
    Simulate temporary/permanent failures randomly for demo.
    """
    x = random.random()
    if x < 0.05:
        raise RuntimeError("permanent: invalid data (simulated)")
    elif x < 0.18:
        raise Exception("temporary: downstream unavailable (simulated)")

    product = order["product"]
    price = float(order["price"])
    if product not in stats:
        stats[product] = {"count": 0, "total": 0.0}
    stats[product]["count"] += 1
    stats[product]["total"] += price
    avg = stats[product]["total"] / stats[product]["count"]
    return product, avg, stats[product]["count"]

def send_to_dlq_and_persist(original_order, err_msg, attempts):
    # Avro-produce to orders-dlq (optional)
    rec = {
        "order": original_order,
        "errorMessage": str(err_msg),
        "attempts": attempts,
        "failedAt": int(time.time() * 1000)
    }
    try:
        producer.send(DLQ_TOPIC, value=avro_serialize(DLQ_SCHEMA, rec))
        producer.flush()
    except Exception as e:
        print("Warning: failed to publish to DLQ topic:", e)
    # persist to sqlite
    insert_dlq(original_order, err_msg, attempts)
    print("Persisted to DLQ DB:", rec)

def publish_aggregate_and_persist(product, avg, cnt):
    rec = {"product": product, "avgPrice": float(avg), "count": cnt, "timestamp": int(time.time()*1000)}
    try:
        producer.send(AGG_TOPIC, value=avro_serialize(AGG_SCHEMA, rec))
        producer.flush()
    except Exception as e:
        print("Warning: failed to publish aggregate topic:", e)
    upsert_aggregate(product, avg, cnt)
    print(f"Persisted aggregate: {product} avg={avg:.2f} count={cnt}")

def main_loop():
    init_db()
    print("Starting consumer...")

    for msg in consumer:
        raw = msg.value
        try:
            order = avro_deserialize(ORDER_SCHEMA, raw)
        except Exception as e:
            print("Deserialization failed:", e)
            insert_dlq(None, f"deserialization error: {e}", 0)
            consumer.commit()
            continue

        attempts = 0
        while attempts < MAX_RETRIES:
            try:
                attempts += 1
                product, avg, cnt = process_order(order)
                print(f"Processed order {order['orderId']} product={product} price={order['price']} -> runningAvg={avg:.2f} count={cnt}")
                publish_aggregate_and_persist(product, avg, cnt)
                consumer.commit()
                break
            except RuntimeError as perm:
                print("Permanent failure:", perm)
                send_to_dlq_and_persist(order, perm, attempts)
                consumer.commit()
                break
            except Exception as temp:
                print(f"Temporary failure (attempt {attempts}):", temp)
                if attempts >= MAX_RETRIES:
                    print("Retries exhausted; moving to DLQ")
                    send_to_dlq_and_persist(order, temp, attempts)
                    consumer.commit()
                    break
                backoff = BASE_BACKOFF * (2 ** (attempts - 1))
                print(f"Backing off for {backoff:.1f}s before retry")
                time.sleep(backoff)

if __name__ == "__main__":
    main_loop()
