"""
PyTorch time series forecasting training script integrated with Kafka-MLflow.

This script trains an LSTM model on synthetic time series data and logs
comprehensive metrics to Kafka via the KafkaMlflowClient.
"""

import argparse
import time
import torch
import torch.nn as nn
import torch.optim as optim
from torch.utils.data import Dataset, DataLoader
import numpy as np
from typing import Tuple

from client import KafkaMlflowClient


class TimeSeriesDataset(Dataset):
    """Synthetic time series dataset for training."""

    def __init__(self, n_samples: int = 10000, seq_length: int = 50, n_features: int = 1):
        """
        Args:
            n_samples: Number of time series samples to generate
            seq_length: Length of each sequence
            n_features: Number of features in the time series
        """
        self.seq_length = seq_length
        self.n_features = n_features

        # Generate synthetic time series data with trend + seasonality + noise
        t = np.linspace(0, 100, n_samples + seq_length)
        trend = 0.02 * t
        seasonality = 10 * np.sin(2 * np.pi * t / 50)
        noise = np.random.normal(0, 1, len(t))
        series = trend + seasonality + noise

        # Create sequences
        self.X = []
        self.y = []
        for i in range(len(series) - seq_length):
            self.X.append(series[i:i+seq_length])
            self.y.append(series[i+seq_length])

        self.X = torch.FloatTensor(self.X).unsqueeze(-1)  # Add feature dimension
        self.y = torch.FloatTensor(self.y)

    def __len__(self):
        return len(self.X)

    def __getitem__(self, idx):
        return self.X[idx], self.y[idx]


class LSTMForecaster(nn.Module):
    """LSTM-based time series forecasting model."""

    def __init__(self, input_size: int = 1, hidden_size: int = 64, num_layers: int = 2, dropout: float = 0.2):
        super(LSTMForecaster, self).__init__()
        self.hidden_size = hidden_size
        self.num_layers = num_layers

        self.lstm = nn.LSTM(
            input_size=input_size,
            hidden_size=hidden_size,
            num_layers=num_layers,
            dropout=dropout if num_layers > 1 else 0,
            batch_first=True
        )
        self.fc = nn.Linear(hidden_size, 1)

    def forward(self, x):
        # x shape: (batch_size, seq_length, input_size)
        lstm_out, _ = self.lstm(x)
        # Take the output from the last time step
        last_output = lstm_out[:, -1, :]
        predictions = self.fc(last_output)
        return predictions.squeeze()


def train_epoch(model, train_loader, criterion, optimizer, device, client, run_id, epoch, log_interval=10):
    """Train for one epoch and log metrics."""
    model.train()
    total_loss = 0
    batch_losses = []

    for batch_idx, (data, target) in enumerate(train_loader):
        data, target = data.to(device), target.to(device)

        optimizer.zero_grad()
        output = model(data)
        loss = criterion(output, target)
        loss.backward()
        optimizer.step()

        batch_loss = loss.item()
        total_loss += batch_loss
        batch_losses.append(batch_loss)

        # Log metrics at specified intervals to create pressure
        if batch_idx % log_interval == 0:
            step = epoch * len(train_loader) + batch_idx
            client.log_metric(run_id, "train_loss_batch", batch_loss, step=step)
            client.log_metric(run_id, "batch_idx", batch_idx, step=step)

            # Log learning rate
            current_lr = optimizer.param_groups[0]['lr']
            client.log_metric(run_id, "learning_rate", current_lr, step=step)

            print(f"Epoch {epoch}, Batch {batch_idx}/{len(train_loader)}, Loss: {batch_loss:.4f}")

    avg_loss = total_loss / len(train_loader)
    return avg_loss, batch_losses


def validate(model, val_loader, criterion, device):
    """Validate the model."""
    model.eval()
    total_loss = 0

    with torch.no_grad():
        for data, target in val_loader:
            data, target = data.to(device), target.to(device)
            output = model(data)
            loss = criterion(output, target)
            total_loss += loss.item()

    avg_loss = total_loss / len(val_loader)
    return avg_loss


def main():
    parser = argparse.ArgumentParser(description='PyTorch Time Series Forecasting with Kafka-MLflow')
    parser.add_argument('--kafka-brokers', type=str, default='localhost:9092',
                        help='Kafka broker addresses')
    parser.add_argument('--batch-size', type=int, default=32,
                        help='Training batch size (default: 32)')
    parser.add_argument('--kafka-batch-size', type=int, default=1000,
                        help='Kafka batch size for metrics (default: 1000)')
    parser.add_argument('--flush-interval', type=float, default=5.0,
                        help='Kafka flush interval in seconds (default: 5.0)')
    parser.add_argument('--epochs', type=int, default=10,
                        help='Number of training epochs (default: 10)')
    parser.add_argument('--lr', type=float, default=0.001,
                        help='Learning rate (default: 0.001)')
    parser.add_argument('--hidden-size', type=int, default=64,
                        help='LSTM hidden size (default: 64)')
    parser.add_argument('--num-layers', type=int, default=2,
                        help='Number of LSTM layers (default: 2)')
    parser.add_argument('--dropout', type=float, default=0.2,
                        help='Dropout rate (default: 0.2)')
    parser.add_argument('--seq-length', type=int, default=50,
                        help='Sequence length for time series (default: 50)')
    parser.add_argument('--n-samples', type=int, default=10000,
                        help='Number of training samples (default: 10000)')
    parser.add_argument('--log-interval', type=int, default=10,
                        help='How many batches to wait before logging (default: 10)')
    parser.add_argument('--experiment-name', type=str, default='time_series_forecasting',
                        help='MLflow experiment name')

    args = parser.parse_args()

    # Set device
    device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
    print(f"Using device: {device}")

    # Initialize Kafka-MLflow client
    print(f"Connecting to Kafka at {args.kafka_brokers}...")
    client = KafkaMlflowClient(
        kafka_brokers=args.kafka_brokers,
        batch_size=args.kafka_batch_size,
        flush_interval=args.flush_interval,
    )

    # Create or get experiment
    try:
        experiment_id = client.create_experiment(args.experiment_name)
    except:
        experiment_id = client.get_experiment_by_name(args.experiment_name).experiment_id

    # Start MLflow run
    run = client.create_run(experiment_id)
    run_id = run.info.run_id
    print(f"Started MLflow run: {run_id}")

    # Log hyperparameters
    client.log_param(run_id, "batch_size", args.batch_size)
    client.log_param(run_id, "kafka_batch_size", args.kafka_batch_size)
    client.log_param(run_id, "flush_interval", args.flush_interval)
    client.log_param(run_id, "epochs", args.epochs)
    client.log_param(run_id, "learning_rate", args.lr)
    client.log_param(run_id, "hidden_size", args.hidden_size)
    client.log_param(run_id, "num_layers", args.num_layers)
    client.log_param(run_id, "dropout", args.dropout)
    client.log_param(run_id, "seq_length", args.seq_length)
    client.log_param(run_id, "n_samples", args.n_samples)
    client.log_param(run_id, "device", str(device))
    client.log_param(run_id, "model_type", "LSTM")

    # Create datasets
    print("Creating datasets...")
    full_dataset = TimeSeriesDataset(
        n_samples=args.n_samples,
        seq_length=args.seq_length
    )

    # Split into train and validation
    train_size = int(0.8 * len(full_dataset))
    val_size = len(full_dataset) - train_size
    train_dataset, val_dataset = torch.utils.data.random_split(
        full_dataset, [train_size, val_size]
    )

    train_loader = DataLoader(train_dataset, batch_size=args.batch_size, shuffle=True)
    val_loader = DataLoader(val_dataset, batch_size=args.batch_size, shuffle=False)

    print(f"Train samples: {len(train_dataset)}, Val samples: {len(val_dataset)}")

    # Initialize model
    model = LSTMForecaster(
        input_size=1,
        hidden_size=args.hidden_size,
        num_layers=args.num_layers,
        dropout=args.dropout
    ).to(device)

    criterion = nn.MSELoss()
    optimizer = optim.Adam(model.parameters(), lr=args.lr)

    # Log model info
    total_params = sum(p.numel() for p in model.parameters())
    trainable_params = sum(p.numel() for p in model.parameters() if p.requires_grad)
    client.log_param(run_id, "total_parameters", total_params)
    client.log_param(run_id, "trainable_parameters", trainable_params)

    print(f"Model parameters: {total_params} (trainable: {trainable_params})")
    print(f"Starting training for {args.epochs} epochs...")

    # Training loop
    best_val_loss = float('inf')
    training_start_time = time.time()

    for epoch in range(args.epochs):
        epoch_start_time = time.time()

        # Train
        train_loss, batch_losses = train_epoch(
            model, train_loader, criterion, optimizer, device,
            client, run_id, epoch, args.log_interval
        )

        # Validate
        val_loss = validate(model, val_loader, criterion, device)

        epoch_time = time.time() - epoch_start_time

        # Log epoch metrics
        client.log_metric(run_id, "train_loss_epoch", train_loss, step=epoch)
        client.log_metric(run_id, "val_loss_epoch", val_loss, step=epoch)
        client.log_metric(run_id, "epoch_time_seconds", epoch_time, step=epoch)

        # Additional metrics
        if len(batch_losses) > 0:
            client.log_metric(run_id, "train_loss_std", np.std(batch_losses), step=epoch)
            client.log_metric(run_id, "train_loss_min", min(batch_losses), step=epoch)
            client.log_metric(run_id, "train_loss_max", max(batch_losses), step=epoch)

        print(f"\nEpoch {epoch} Summary:")
        print(f"  Train Loss: {train_loss:.4f}")
        print(f"  Val Loss: {val_loss:.4f}")
        print(f"  Epoch Time: {epoch_time:.2f}s")

        # Track best model
        if val_loss < best_val_loss:
            best_val_loss = val_loss
            client.log_metric(run_id, "best_val_loss", best_val_loss, step=epoch)
            print(f"  New best validation loss: {best_val_loss:.4f}")

    total_training_time = time.time() - training_start_time
    client.log_metric(run_id, "total_training_time_seconds", total_training_time)

    print(f"\nTraining completed in {total_training_time:.2f}s")
    print(f"Best validation loss: {best_val_loss:.4f}")

    # Ensure all metrics are flushed
    print("Flushing remaining metrics to Kafka...")
    client.close()
    print("Done! Metrics have been sent to Kafka.")


if __name__ == "__main__":
    main()
