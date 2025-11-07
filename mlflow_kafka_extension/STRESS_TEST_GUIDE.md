# Stress Testing Guide

This guide provides specific scenarios for stress testing the Kafka-MLflow extension with the PyTorch training script.

## What This Tests

**This MVP validates Kafka batching throughput**, not end-to-end MLflow integration.

### Where to See Results

✅ **Consumer output** (`python consumer.py`):
- All metrics streaming through Kafka
- Proof that batching works (messages arrive in bursts)

✅ **Training script output**:
- "flushing by batch size 1000" messages
- "flushing by interval:5.0" messages

❌ **MLflow UI** (http://localhost:5001):
- Only shows experiment/run metadata
- **Does NOT show metrics or parameters** (they're in Kafka)

## Test Scenarios

### Scenario 1: Light Load (Baseline)

**Purpose:** Verify basic functionality with minimal load

```bash
python pytorch_training.py \
  --n-samples 1000 \
  --epochs 3 \
  --batch-size 64 \
  --log-interval 50 \
  --kafka-batch-size 500 \
  --flush-interval 5.0
```

**Expected Metrics:**
- ~47 batches (1000 samples / 64 batch size * 0.8 train split)
- ~3 metric logs per epoch (47 / log_interval=50)
- ~9 total batch metrics
- ~15 total messages to Kafka

**Expected Behavior:**
- Training completes in < 1 minute
- All metrics flush correctly
- Consumer receives all messages
- No errors or warnings

---

### Scenario 2: Medium Load (Realistic Training)

**Purpose:** Simulate a typical training run with moderate logging

```bash
python pytorch_training.py \
  --n-samples 10000 \
  --epochs 20 \
  --batch-size 32 \
  --log-interval 10 \
  --kafka-batch-size 1000 \
  --flush-interval 5.0
```

**Expected Metrics:**
- ~250 batches per epoch (10000 * 0.8 / 32)
- ~25 metric logs per epoch
- ~500 total batch metrics
- ~50 Kafka flushes (500 / batch_size=1000 + time-based flushes)

**Expected Behavior:**
- Training completes in 5-10 minutes
- Metrics batched efficiently
- Periodic Kafka flushes visible in logs
- Consumer keeps up with producer

---

### Scenario 3: High Logging Frequency

**Purpose:** Stress test with frequent metric logging (every batch)

```bash
python pytorch_training.py \
  --n-samples 20000 \
  --epochs 10 \
  --batch-size 32 \
  --log-interval 1 \
  --kafka-batch-size 1000 \
  --flush-interval 3.0
```

**Expected Metrics:**
- ~500 batches per epoch (20000 * 0.8 / 32)
- ~500 metric logs per epoch
- ~5000 total batch metrics
- ~5+ Kafka batch flushes per epoch

**Expected Behavior:**
- High volume of metrics
- Frequent batch-size-based flushes
- Test batching efficiency
- Minimal performance impact on training

---

### Scenario 4: Maximum Pressure

**Purpose:** Maximum stress test with large dataset and frequent logging

```bash
python pytorch_training.py \
  --n-samples 50000 \
  --epochs 50 \
  --batch-size 32 \
  --log-interval 1 \
  --kafka-batch-size 2000 \
  --flush-interval 1.0 \
  --hidden-size 256 \
  --num-layers 4
```

**Expected Metrics:**
- ~1,250 batches per epoch
- ~1,250 metric logs per epoch
- ~62,500 total batch metrics
- Multiple metrics per batch (loss, lr, batch_idx)
- Additional epoch metrics

**Expected Behavior:**
- Training takes 30+ minutes
- Continuous Kafka traffic
- Test system under sustained load
- Verify no message loss
- Monitor memory usage

---

### Scenario 5: Rapid Flush Test

**Purpose:** Test frequent flushing with short intervals

```bash
python pytorch_training.py \
  --n-samples 10000 \
  --epochs 10 \
  --batch-size 64 \
  --log-interval 5 \
  --kafka-batch-size 100 \
  --flush-interval 0.5
```

**Expected Metrics:**
- Small Kafka batches (100)
- Frequent time-based flushes (every 0.5s)
- ~25 flushes per epoch

**Expected Behavior:**
- Many small Kafka sends
- Test throughput with frequent flushes
- Higher network overhead
- Verify batching still works efficiently

---

## Monitoring During Tests

### Terminal 1: Run Consumer
```bash
python consumer.py
```

Watch for:
- Messages arriving in batches
- Message timestamps
- No gaps or missing messages

### Terminal 2: Run Training
```bash
python pytorch_training.py [args]
```

Watch for:
- Batch flush messages ("flushing by batch size" or "flushing by interval")
- Training progress
- Any errors or warnings

### Terminal 3: Monitor Kafka
```bash
make kafka
```

Watch for:
- Topic creation
- Consumer group activity
- Any errors

### Browser: MLflow UI (Optional - Limited Data)
```
http://localhost:5001
```

**What you'll see:**
- ✅ Runs appear in the experiment
- ✅ Run timestamps and IDs
- ❌ NO metrics (they're in Kafka)
- ❌ NO parameters (they're in Kafka)

**This MVP sends metrics/params to Kafka only.** The MLflow UI just shows that runs were created. To see actual data, watch the consumer output.

---

## What to Measure

### Performance Metrics

1. **Throughput**
   - Metrics logged per second
   - Kafka messages sent per second
   - Training speed (batches/sec)

2. **Latency**
   - Time from metric generation to Kafka send
   - Consumer lag

3. **Resource Usage**
   - Memory consumption (client, producer, consumer)
   - CPU usage
   - Network bandwidth

4. **Reliability**
   - Message delivery success rate
   - No lost metrics
   - Proper cleanup on exit

### Commands for Monitoring

**Check Kafka consumer lag:**
```bash
docker exec -it kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group mlflow-consumer \
  --describe
```

**Monitor topic messages:**
```bash
docker exec -it kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic mlflow.metrics \
  --from-beginning \
  --max-messages 10
```

**Count messages in topic:**
```bash
docker exec -it kafka kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic mlflow.metrics
```

---

## Expected Results

### Batching Efficiency

For log_interval=1, batch_size=32, 10000 samples:
- ~250 batches per epoch
- ~3 metrics per batch (loss, batch_idx, lr)
- ~750 metric messages per epoch

With kafka_batch_size=1000:
- 1 Kafka send per ~1.3 epochs (time-based)
- Efficient batching reduces network calls

### Success Criteria

✅ **Test Passes If:**
- All metrics arrive at consumer (this is where you see the data!)
- No errors in producer or consumer
- Training completes successfully
- Training shows "flushing by batch size" messages
- Performance overhead is minimal

❌ **Test Fails If:**
- Missing metrics
- Consumer lag increases unbounded
- Out of memory errors
- Training significantly slowed
- Data corruption or incorrect values

---

## Debugging Tips

### Missing Metrics

1. Check if metrics were sent:
   ```bash
   # Look for flush messages in training output
   ```

2. Verify Kafka received them:
   ```bash
   make topics
   # Check message counts
   ```

3. Confirm consumer is running:
   ```bash
   ps aux | grep consumer
   ```

### Performance Issues

1. Reduce logging frequency:
   ```bash
   --log-interval 100
   ```

2. Increase Kafka batch size:
   ```bash
   --kafka-batch-size 5000
   ```

3. Adjust flush interval:
   ```bash
   --flush-interval 10.0
   ```

### Consumer Lag

1. Check consumer group lag:
   ```bash
   docker exec -it kafka kafka-consumer-groups.sh \
     --bootstrap-server localhost:9092 \
     --group mlflow-consumer \
     --describe
   ```

2. Add more consumers or partitions if needed

---

## Advanced Testing

### Concurrent Training Runs

Run multiple training scripts simultaneously:

```bash
# Terminal 1
python pytorch_training.py --experiment-name "run1" &

# Terminal 2
python pytorch_training.py --experiment-name "run2" &

# Terminal 3
python pytorch_training.py --experiment-name "run3" &
```

This tests:
- Concurrent Kafka writes
- Thread safety of BatchSender
- MLflow experiment isolation

### Network Interruption

Simulate network issues:

```bash
# Pause Kafka container
docker pause kafka

# Wait 10 seconds
sleep 10

# Resume Kafka
docker unpause kafka
```

Verify:
- Metrics buffer correctly
- No data loss
- Graceful recovery

### Large Batch Test

Test with very large batch sizes:

```bash
python pytorch_training.py \
  --n-samples 100000 \
  --epochs 100 \
  --batch-size 16 \
  --log-interval 1 \
  --kafka-batch-size 10000
```

This generates ~500,000+ metric messages.

---

## Comparison with Standard MLflow

Run the same training with standard MLflow client to compare:

1. Measure training time
2. Measure network traffic
3. Measure MLflow server load
4. Compare resource usage

Expected benefits of Kafka approach:
- Reduced MLflow server load
- Lower latency for metric logging
- Better handling of burst traffic
- Decoupled telemetry from storage
