# consumer.py
import time, json, pathlib, random
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from fastavro import parse_schema, schemaless_reader, schemaless_writer
from io import BytesIO
import struct

BROKER = "localhost:9092"
SRC_TOPIC = "orders"
DLQ_TOPIC = "orders-dlq"
AGG_TOPIC = "orders-aggregates"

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

# running stats (global)
count = 0
total = 0.0

MAX_RETRIES = 3
BASE_BACKOFF = 1.0

def process_order(order):
    """
    Business logic to process an order.
    For demo, randomly fail to show retry & DLQ behavior.
    Replace with real processing (DB insert, downstream call, etc.)
    """
    # simulate a temporary failure randomly
    x = random.random()
    if x < 0.1:
        raise RuntimeError("permanent: invalid data (simulated)")
    elif x < 0.25:
        raise Exception("temporary: downstream unavailable (simulated)")

    # success path: update running average
    global count, total
    price = float(order["price"])
    count += 1
    total += price
    avg = total / count
    return avg, count

def send_to_dlq(original_order, err_msg, attempts):
    rec = {
        "order": original_order,
        "errorMessage": str(err_msg),
        "attempts": attempts,
        "failedAt": int(time.time() * 1000)
    }
    producer.send(DLQ_TOPIC, value=avro_serialize(DLQ_SCHEMA, rec))
    producer.flush()
    print("Sent to DLQ:", rec)

def publish_aggregate(product, avg, cnt):
    rec = {"product": product, "avgPrice": float(avg), "count": cnt, "timestamp": int(time.time()*1000)}
    producer.send(AGG_TOPIC, value=avro_serialize(AGG_SCHEMA, rec))
    producer.flush()

print("Starting consumer...")

for msg in consumer:
    raw = msg.value
    try:
        order = avro_deserialize(ORDER_SCHEMA, raw)
    except Exception as e:
        print("Deserialization failed:", e)
        # If you cannot deserialize, send raw payload and error to DLQ (wrap order=null)
        send_to_dlq(None, f"deserialization error: {e}", 0)
        consumer.commit()
        continue

    attempts = 0
    while attempts < MAX_RETRIES:
        try:
            attempts += 1
            avg, cnt = process_order(order)
            print(f"Processed order {order['orderId']} price={order['price']} -> runningAvg={avg:.2f} count={cnt}")
            # publish aggregate (optional)
            publish_aggregate(order["product"], avg, cnt)
            # commit offset AFTER successful processing
            consumer.commit()
            break
        except RuntimeError as perm:
            # treat as permanent error -> send to DLQ immediately
            print("Permanent failure:", perm)
            send_to_dlq(order, perm, attempts)
            consumer.commit()
            break
        except Exception as temp:
            print(f"Temporary failure (attempt {attempts}):", temp)
            if attempts >= MAX_RETRIES:
                print("Retries exhausted; sending to DLQ")
                send_to_dlq(order, temp, attempts)
                consumer.commit()
                break
            backoff = BASE_BACKOFF * (2 ** (attempts - 1))
            print(f"Backing off for {backoff:.1f}s before retry")
            time.sleep(backoff)
