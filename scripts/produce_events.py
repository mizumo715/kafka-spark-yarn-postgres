import json
import os
import random
import time
from datetime import datetime, timezone
from uuid import uuid4

from kafka import KafkaProducer


bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
topic = os.getenv("KAFKA_TOPIC", "raw-events")
count = int(os.getenv("PRODUCER_COUNT", "20"))
interval_seconds = float(os.getenv("PRODUCER_INTERVAL_SECONDS", "1"))

producer = KafkaProducer(
    bootstrap_servers=bootstrap_servers,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)

event_types = ["view", "click", "checkout", "refund"]

for index in range(count):
    event = {
        "event_id": str(uuid4()),
        "user_id": f"user-{random.randint(1, 5)}",
        "event_type": random.choice(event_types),
        "amount": round(random.uniform(5, 250), 2),
        "event_ts": datetime.now(timezone.utc).isoformat(),
    }
    producer.send(topic, event)
    producer.flush()
    print(f"sent {index + 1}/{count}: {event}")
    time.sleep(interval_seconds)

producer.close()
