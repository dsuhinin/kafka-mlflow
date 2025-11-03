# -----------------------
# Makefile for MLflow + Kafka local dev
# -----------------------

PROJECT_NAME := mlflow-kafka-ext
COMPOSE := docker-compose -f docker/docker-compose.yml

.PHONY: help up down restart logs mlflow kafka topics exec-mlflow exec-kafka build

help:
	@echo "Useful targets:"
	@echo "  make up          - start Zookeeper, Kafka, MLflow"
	@echo "  make down        - stop and remove containers"
	@echo "  make restart     - restart the stack"
	@echo "  make logs        - show logs for all services"
	@echo "  make kafka       - show Kafka container logs"
	@echo "  make mlflow      - show MLflow logs"
	@echo "  make topics      - list Kafka topics"
	@echo "  make exec-kafka  - open Kafka shell"
	@echo "  make exec-mlflow - open MLflow container shell"

build:
	$(COMPOSE) build

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down -v

restart: down up

logs:
	$(COMPOSE) logs -f

mlflow:
	$(COMPOSE) logs -f mlflow

kafka:
	$(COMPOSE) logs -f kafka

topics:
	@docker exec -it kafka kafka-topics.sh --bootstrap-server localhost:9092 --list || echo "Kafka not ready yet."

exec-kafka:
	docker exec -it kafka bash

exec-mlflow:
	docker exec -it mlflow bash
