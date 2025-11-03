import time
from typing import Any, Optional

from mlflow.utils.async_logging.run_operations import RunOperations
from mlflow.tracking import MlflowClient
from batch_sender import BatchSender
from kafka_wrapper import KafkaProducerWrapper

class KafkaMlflowClient(MlflowClient):
    """MLflow client that logs params/metrics and batches them to Kafka."""

    def __init__(self, kafka_brokers: str, topic_prefix="mlflow", batch_size=1000, flush_interval=5.0, **kwargs):
        super().__init__(**kwargs)
        kafka = KafkaProducerWrapper(kafka_brokers, topic_prefix)
        self.sender = BatchSender(kafka, batch_size, flush_interval)

    def log_param(self, run_id: str, key: str, value: Any, synchronous: Optional[bool] = None):
        #super().log_param(run_id, key, value, synchronous)
        self.sender.add("params", {"run_id": run_id, "key": key, "value": value})

    def log_metric(self,
        run_id: str,
        key: str,
        value: float,
        timestamp: Optional[int] = None,
        step: Optional[int] = None,
        synchronous: Optional[bool] = None,
        dataset_name: Optional[str] = None,
        dataset_digest: Optional[str] = None,
        model_id: Optional[str] = None,
    ) -> Optional[RunOperations]:
        data = {
            "run_id": run_id,
            "key": key,
            "value": value,
            "timestamp": timestamp or int(time.time() * 1000),
            "step": step or 0,
        }
        self.sender.add("metrics", data)

    def close(self):
        """Ensure buffered data is sent."""
        self.sender.close()