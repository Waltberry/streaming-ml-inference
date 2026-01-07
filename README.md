# Streaming ML Inference Pipeline (Redpanda/Kafka → Spark → MLflow)

A fully local, free, production-style demo of a streaming machine learning inference pipeline.

## What it does
- Produces synthetic transaction events into a Kafka-compatible stream (Redpanda)
- Uses Spark Structured Streaming to:
  - parse events
  - compute stateful windowed features (per-user)
  - load the latest ML model from MLflow
  - score each event in near-real-time
- Prints predictions to console (easy to demo in interviews)

## Tech
- Redpanda (Kafka-compatible)
- Apache Spark Structured Streaming
- MLflow (local tracking server)
- Python producer

## Quickstart
1) Start services
```bash
docker compose -f infra/docker-compose.yml up -d
