from client import KafkaMlflowClient
import time

def main():
    client = KafkaMlflowClient(
        kafka_brokers="localhost:9092",
        batch_size=500,
        flush_interval=5,
    )

    # create a dummy experiment and run
    run = client.create_run("0")

    for i in range(5000):
        client.log_metric(run.info.run_id, f"metric_{i}", 0.1 * i)
        client.log_param(run.info.run_id, f"param_{i}", i)

        time.sleep(0.001)

    # we should flash by flush_interval timeout = 5s.
    #time.sleep(5)

    # flush all remaining messages
    client.close()

if __name__ == "__main__":
    main()