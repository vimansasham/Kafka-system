
from kafka import KafkaConsumer
import json

c = KafkaConsumer(
    "orders_dlq",
    bootstrap_servers=["localhost:9092"],
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="dlq-viewer"
)

print("Listening to orders_dlq (Ctrl+C to stop)...\n")
for msg in c:
    try:
        data = json.loads(msg.value.decode())
        print(f"[DLQ Message]")
        print(json.dumps(data, indent=2))
        print()
    except Exception as e:
        print(f"Raw: {msg.value}")
