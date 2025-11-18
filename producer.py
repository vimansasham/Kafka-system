# producer.py
import time
from kafka import KafkaProducer
from utils import serialize_avro, random_order, ORDER_SCHEMA

KAFKA_BROKER = "localhost:9092"
TOPIC = "orders"

def main():
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: v  # already bytes
    )
    print("Producer connected to", KAFKA_BROKER)

    try:
        i = 0
        while True:
            order = random_order()
            payload = serialize_avro(order, ORDER_SCHEMA)
            producer.send(TOPIC, value=payload)
            producer.flush()
            print(f"[SENT] {order}")
            i += 1
            if i % 50 == 0:
                print(f"Sent {i} orders so far.")
            time.sleep(0.5)  # adjust rate as desired
    except KeyboardInterrupt:
        print("Stopping producer...")
    finally:
        producer.close()

if __name__ == "__main__":
    main()
