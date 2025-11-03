import json
import time
from kafka import KafkaConsumer

def main():
    consumer = KafkaConsumer(
        "mlflow.metrics",
        "mlflow.params",
        bootstrap_servers=["localhost:9092"],
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="mlflow-consumer",
    )

    print("✅ Kafka consumer started (listening to mlflow.* topics)")
    count = 0
    for message in consumer:
        count += 1
        print(f"[{message.topic}] {message.value}")
        print(f"got {count} messages")

if __name__ == "__main__":
    # Wait a bit for Kafka to be ready
    time.sleep(5)
    main()