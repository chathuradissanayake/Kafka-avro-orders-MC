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

# ---- DB helpers ----
def get_conn():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    conn = get_conn()
    c = conn.cursor()
    c.execute("""
        CREATE TABLE IF NOT EXISTS orders (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            orderId TEXT,
            product TEXT,
            price REAL,
            processed_at INTEGER
        )
    """)
    c.execute("""
        CREATE TABLE IF NOT EXISTS retries (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            orderId TEXT,
            product TEXT,
            price REAL,
            attempt INTEGER,
            logged_at INTEGER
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
    c.execute("""
        CREATE TABLE IF NOT EXISTS aggregates (
            product TEXT PRIMARY KEY,
            avgPrice REAL,
            count INTEGER,
            last_updated INTEGER
        )
    """)
    conn.commit()
    conn.close()

def insert_order(order):
    ts = int(time.time() * 1000)
    conn = get_conn()
    c = conn.cursor()
    c.execute("INSERT INTO orders(orderId, product, price, processed_at) VALUES (?, ?, ?, ?)",
              (order.get("orderId"), order.get("product"), float(order.get("price")), ts))
    conn.commit()
    conn.close()

def insert_retry(order, attempt):
    ts = int(time.time() * 1000)
    conn = get_conn()
    c = conn.cursor()
    c.execute("INSERT INTO retries(orderId, product, price, attempt, logged_at) VALUES (?, ?, ?, ?, ?)",
              (order.get("orderId"), order.get("product"), float(order.get("price")), attempt, ts))
    conn.commit()
    conn.close()

def insert_dlq(order, error_message, attempts):
    ts = int(time.time() * 1000)
    conn = get_conn()
    c = conn.cursor()
    c.execute("INSERT INTO dlq(order_json, error_message, attempts, failed_at) VALUES (?, ?, ?, ?)",
              (json.dumps(order) if order is not None else None, str(error_message), attempts, ts))
    conn.commit()
    conn.close()

def upsert_aggregate(product, avgPrice, count):
    ts = int(time.time() * 1000)
    conn = get_conn()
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

# in-memory per-product stats for speed (persisted to aggregates)
stats = {}  # product -> {count, total}

MAX_RETRIES = 3
BASE_BACKOFF = 1.0

def process_order(order):
    """
    Replace this with real logic. For demo, we simulate failures.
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

def publish_aggregate(product, avg, cnt):
    rec = {"product": product, "avgPrice": float(avg), "count": cnt, "timestamp": int(time.time()*1000)}
    try:
        producer.send(AGG_TOPIC, value=avro_serialize(AGG_SCHEMA, rec))
        producer.flush()
    except Exception as e:
        print("Warn: failed to publish aggregate to kafka:", e)

# ---- Main loop ----
def main_loop():
    init_db()
    print("Consumer started, awaiting messages...")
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
                # success: persist order and aggregate
                insert_order(order)
                upsert_aggregate(product, avg, cnt)
                publish_aggregate(product, avg, cnt)
                print(f"Processed order {order['orderId']} product={product} price={order['price']} avg={avg:.2f}")
                consumer.commit()
                break
            except RuntimeError as perm:
                print("Permanent failure:", perm)
                # store to dlq and commit
                insert_dlq(order, perm, attempts)
                # optionally publish to DLQ_TOPIC
                try:
                    rec = {"order": order, "errorMessage": str(perm), "attempts": attempts, "failedAt": int(time.time()*1000)}
                    producer.send(DLQ_TOPIC, value=avro_serialize(DLQ_SCHEMA, rec))
                    producer.flush()
                except Exception as e:
                    print("Warn: failed to publish to DLQ topic:", e)
                consumer.commit()
                break
            except Exception as temp:
                print(f"Temporary failure (attempt {attempts}):", temp)
                # log retry
                insert_retry(order, attempts)
                if attempts >= MAX_RETRIES:
                    print("Retries exhausted; moving to DLQ")
                    insert_dlq(order, temp, attempts)
                    consumer.commit()
                    break
                backoff = BASE_BACKOFF * (2 ** (attempts - 1))
                print(f"Backing off {backoff}s")
                time.sleep(backoff)

if __name__ == "__main__":
    main_loop()
