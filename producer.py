
import time
import argparse
from kafka import KafkaProducer
from utils import serialize_avro, random_order, ORDER_SCHEMA

KAFKA_BROKER = "localhost:9092"
TOPIC = "orders"


def main(count: int = 0, rate: float = 0.5):
    """Send `count` orders (0 means infinite) at `rate` seconds interval."""
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: v  
    )
    print("Producer connected to", KAFKA_BROKER)

    try:
        i = 0
        while True:
            order = random_order()
            payload = serialize_avro(order, ORDER_SCHEMA)
            producer.send(TOPIC, value=payload)
            producer.flush()
            i += 1
            print(f"[SENT] {order}")
            if i % 50 == 0:
                print(f"Sent {i} orders so far.")
            if count and i >= count:
                print(f"Reached requested count: {i}. Stopping producer.")
                break
            time.sleep(rate)  
    except KeyboardInterrupt:
        print("Stopping producer (keyboard interrupt)...")
    finally:
        producer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Produce random Avro orders to Kafka")
    parser.add_argument("--count", type=int, default=0, help="Number of orders to send (0 = infinite)")
    parser.add_argument("--rate", type=float, default=0.5, help="Seconds between sends")
    args = parser.parse_args()
    main(count=args.count, rate=args.rate)
