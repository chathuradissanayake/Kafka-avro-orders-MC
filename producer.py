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

def produce_orders(total_orders=100, delay=0.5):   #Produce a finite number of orders with integer orderId
    
    for i in range(1, total_orders + 1):
        order = {
            "orderId": str(i),  # <-- incremental integer as string
            "product": random.choice(PRODUCTS),
            "price": round(random.uniform(100.0, 500.0), 2)
        }
        value = avro_serialize(ORDER_SCHEMA, order)
        producer.send(TOPIC, value=value)
        print(f"Produced: {order}")
        time.sleep(delay)
    producer.flush()
    print("Finished producing orders!")


# at bottom of producer.py
if __name__ == "__main__":
    import sys
    qty = 50
    if len(sys.argv) > 1:
        try:
            qty = int(sys.argv[1])
        except:
            pass
    produce_orders(total_orders=qty)

