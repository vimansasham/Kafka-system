# consumer.py
import time
import random
import json
from kafka import KafkaConsumer, KafkaProducer
from utils import deserialize_avro, ORDER_SCHEMA

KAFKA_BROKER = "localhost:9092"
TOPIC = "orders"
DLQ_TOPIC = "orders_dlq"

MAX_RETRIES = 3
RETRY_BACKOFF = 1.0  # base seconds

class RunningAverage:
    def __init__(self):
        self.count = 0
        self.sum = 0.0

    def add(self, value: float):
        self.count += 1
        self.sum += float(value)

    @property
    def avg(self):
        return (self.sum / self.count) if self.count else 0.0

def process_order(order: dict):
    """
    Replace this function with real processing logic.
    For demonstration we randomly throw exceptions to exercise retries.
    Raise ValueError for permanent failure; raise Exception for transient failure.
    """
    # Simulate transient failure 10% and permanent failure 2%
    r = random.random()
    if r < 0.02:
        raise ValueError("Permanent failure: bad data")
    if r < 0.12:
        raise Exception("Temporary network hiccup")
    # otherwise processing succeeds
    # e.g., store to DB, compute metrics, etc.
    return True

def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=[KAFKA_BROKER],
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=1000  # so it can exit gracefully if needed
    )

    producer_for_dlq = KafkaProducer(bootstrap_servers=[KAFKA_BROKER], value_serializer=lambda v: v)
    avg = RunningAverage()
    print("Consumer started, listening to", TOPIC)

    try:
        for msg in consumer:
            raw = msg.value
            try:
                order = deserialize_avro(raw, ORDER_SCHEMA)
            except Exception as e:
                # schema/deserialize failures -> treat as permanent
                print(f"[DESERIALIZE-ERROR] {e}. Sending to DLQ.")
                dlq_payload = json.dumps({
                    "error": "deserialization_failed",
                    "reason": str(e),
                    "raw": raw.hex()
                }).encode("utf-8")
                producer_for_dlq.send(DLQ_TOPIC, dlq_payload)
                producer_for_dlq.flush()
                continue

            print(f"[RECEIVED] {order}")
            # Retry loop
            attempt = 0
            while attempt < MAX_RETRIES:
                try:
                    attempt += 1
                    process_order(order)
                    # if success:
                    avg.add(order["price"])
                    print(f"[PROCESSED] orderId={order['orderId']} price={order['price']} running_avg={avg.avg:.2f}")
                    break
                except Exception as e:
                    print(f"[ERROR] attempt {attempt} for order {order['orderId']}: {e}")
                    # If it's a ValueError we treat as permanent
                    if isinstance(e, ValueError):
                        print("[PERMANENT] sending to DLQ")
                        dlq_payload = json.dumps({
                            "error": "permanent_processing_failure",
                            "reason": str(e),
                            "order": order
                        }).encode("utf-8")
                        producer_for_dlq.send(DLQ_TOPIC, dlq_payload)
                        producer_for_dlq.flush()
                        break
                    # else transient -> backoff and retry
                    if attempt >= MAX_RETRIES:
                        print("[RETRY-EXHAUSTED] sending to DLQ")
                        dlq_payload = json.dumps({
                            "error": "retry_exhausted",
                            "reason": str(e),
                            "order": order
                        }).encode("utf-8")
                        producer_for_dlq.send(DLQ_TOPIC, dlq_payload)
                        producer_for_dlq.flush()
                        break
                    backoff = RETRY_BACKOFF * (2 ** (attempt - 1))
                    print(f"Backing off for {backoff:.2f}s before retry...")
                    time.sleep(backoff)
    except KeyboardInterrupt:
        print("Consumer interrupted, shutting down.")
    finally:
        consumer.close()
        producer_for_dlq.close()

if __name__ == "__main__":
    main()
