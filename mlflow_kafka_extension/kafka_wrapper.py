import json
from typing import List, Dict, Any
from kafka import KafkaProducer

class KafkaProducerWrapper:
    """Encapsulates Kafka producer setup and sending."""

    def __init__(self, brokers: str, topic_prefix: str = "mlflow"):
        self.producer = KafkaProducer(
            bootstrap_servers=brokers.split(","),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        self.topic_prefix = topic_prefix

    def send(self, topic_suffix: str, messages: List[Dict[str, Any]]):
        """Send a batch of messages to Kafka."""
        topic = f"{self.topic_prefix}.{topic_suffix}"
        for msg in messages:
            self.producer.send(topic, msg)
        self.producer.flush()
