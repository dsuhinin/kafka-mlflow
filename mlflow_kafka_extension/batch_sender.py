import threading
from typing import Dict, Any
from kafka_wrapper import KafkaProducerWrapper

class BatchSender:
    """Accumulates messages and sends them in batches or by timeout."""

    def __init__(self, kafka: KafkaProducerWrapper, batch_size: int = 1000, flush_interval: float = 5.0):
        self.kafka = kafka
        self.batch_size = batch_size
        self.flush_interval = flush_interval

        self._lock = threading.Lock()
        self._batches = {"metrics": [], "params": []}
        self._timer = None

    def add(self, kind: str, data: Dict[str, Any]):
        """Add an item (metric or param)."""
        with self._lock:
            batch = self._batches[kind]
            batch.append(data)

            if len(batch) >= self.batch_size:
                print(f"flushing by batch size {len(batch)}")
                self._flush_locked(kind)
            elif self._timer is None:
                self._start_timer()

    def _start_timer(self):
        self._timer = threading.Timer(self.flush_interval, self._flush_all)
        self._timer.daemon = True
        self._timer.start()

    def _flush_all(self):
        print(f"flushing by interval:{self.flush_interval}")
        with self._lock:
            self._flush_locked("metrics")
            self._flush_locked("params")
            self._timer = None

    def _flush_locked(self, kind: str):
        batch = self._batches[kind]
        if batch:
            self.kafka.send(kind, batch)
            self._batches[kind] = []

    def close(self):
        """Flush everything before exit."""
        with self._lock:
            self._flush_locked("metrics")
            self._flush_locked("params")
        if self._timer:
            self._timer.cancel()