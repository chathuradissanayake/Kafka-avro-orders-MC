import time
import uuid
import random
import json
import pathlib
from kafka import KafkaProducer
from fastavro import parse_schema, schemaless_writer
from io import BytesIO

BROKER = "localhost:9092"
TOPIC = "orders"

# Load Avro schema
SCHEMA_PATH = pathlib.Path("schemas/order.avsc").read_text()
ORDER_SCHEMA = parse_schema(json.loads(SCHEMA_PATH))

# Kafka producer
producer = KafkaProducer(bootstrap_servers=[BROKER])

def avro_serialize(schema, record):
    bio = BytesIO()
    schemaless_writer(bio, schema, record)
    return bio.getvalue()

PRODUCTS = ["Item1", "Item2", "Item3"]

def produce_orders(total_orders=50, delay=0.5):
    """
    Produce a finite number of orders.
    total_orders: number of messages to send
    delay: seconds between each message
    """
    for _ in range(total_orders):
        order = {
            "orderId": str(uuid.uuid4()),
            "product": random.choice(PRODUCTS),
            "price": round(random.uniform(100.0, 500.0), 2)
        }
        value = avro_serialize(ORDER_SCHEMA, order)
        producer.send(TOPIC, value=value)
        print(f"Produced: {order}")
        time.sleep(delay)
    producer.flush()
    print("Finished producing orders!")

if __name__ == "__main__":
    produce_orders()
