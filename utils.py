# utils.py
import json
import io
import uuid
import random
from fastavro import schemaless_writer, schemaless_reader

with open("schemas/order.avsc", "r") as f:
    ORDER_SCHEMA = json.load(f)

PRODUCTS = ["Item1", "Item2", "Widget", "Gadget", "Thingamajig"]

def serialize_avro(record: dict, schema: dict) -> bytes:
    buf = io.BytesIO()
    schemaless_writer(buf, schema, record)
    return buf.getvalue()

def deserialize_avro(payload: bytes, schema: dict) -> dict:
    buf = io.BytesIO(payload)
    return schemaless_reader(buf, schema)

def random_order():
    return {
        "orderId": str(uuid.uuid4()),
        "product": random.choice(PRODUCTS),
        "price": round(random.uniform(5.0, 200.0), 2)
    }
