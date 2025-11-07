#!/bin/bash
# Quick demo script to run the full pipeline

set -e

echo "=========================================="
echo "Kafka-MLflow Extension Demo"
echo "=========================================="

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "Error: Docker is not running. Please start Docker and try again."
    exit 1
fi

echo ""
echo "Step 1: Starting infrastructure (Kafka, Zookeeper, MLflow)..."
make up

echo ""
echo "Waiting for services to initialize (15 seconds)..."
sleep 15

echo ""
echo "Step 2: Verifying Kafka topics..."
make topics || echo "Topics will be created automatically when producer runs"

echo ""
echo "=========================================="
echo "Infrastructure is ready!"
echo ""
echo "MLflow UI: http://localhost:5001"
echo "Kafka broker: localhost:9092"
echo "=========================================="
echo ""

echo "You can now run:"
echo ""
echo "  1. Simple test producer:"
echo "     python producer.py"
echo ""
echo "  2. PyTorch training (in another terminal):"
echo "     python pytorch_training.py"
echo ""
echo "  3. Monitor Kafka messages (in another terminal):"
echo "     python consumer.py"
echo ""
echo "  4. View MLflow UI:"
echo "     open http://localhost:5001"
echo ""
echo "To stop services: make down"
