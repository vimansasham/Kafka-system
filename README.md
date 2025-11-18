# Kafka Avro Orders (Python)

This project demonstrates a Kafka-based system that produces and consumes order messages serialized with Avro. It includes:

- Producer (`producer.py`) that sends Avro-serialized orders to `orders` topic.
- Consumer (`consumer.py`) that:
  - deserializes Avro messages,
  - maintains running average of prices,
  - retries transient failures,
  - sends permanently-failed messages to Dead Letter Queue (`orders_dlq`).

## Prerequisites

- Python 3.8+
- Docker & Docker Compose (for local Kafka)
- `pip` to install Python dependencies

## Setup

1. Clone repo:
```bash
git clone <your-repo-url>
cd kafka-avro-orders
