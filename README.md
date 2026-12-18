# Bitcoin Mempool Analytics

A real-time Bitcoin transaction analytics pipeline built using Python, Apache Kafka, Apache Spark Structured Streaming, Elasticsearch, and Grafana.

## Architecture

Mempool.space WebSocket
        |
        v
Python Producer
        |
        v
Apache Kafka (Raw Events)
        |
        v
Transaction Enricher
        |
        v
Apache Kafka (Enriched Events)
        |
        v
Spark Structured Streaming
        |
        v
Elasticsearch
        |
        v
Grafana

## Technology Stack

- Python
- Mempool.space WebSocket API
- Apache Kafka
- Apache Spark Structured Streaming
- Elasticsearch
- Grafana

## Project Structure

- bitcoin_kafka_producer.py
- bitcoin_kafka_producer_v2.py
- transaction_enricher.py
- test_bitcoin_stream.py
- test_es_connector.py
- spark/bitcoin_streaming.py
- spark/bitcoin_analytics.py
- spark/bitcoin_event_time.py
- spark/test_kafka_spark.py

## Pipeline Overview

1. Collect live Bitcoin transaction events through the Mempool.space WebSocket API.
2. Publish raw events to Kafka.
3. Enrich transaction events using Python.
4. Publish enriched events to Kafka.
5. Process streaming data using Spark Structured Streaming.
6. Store analytical results in Elasticsearch.
7. Visualize metrics using Grafana.

## Configuration

The current scripts use local Kafka broker addresses such as localhost:9092 and localhost:9093.

Update broker addresses and other service settings to match your environment before running the pipeline.

## Project Status

This project is a hands-on Big Data and Real-Time Data Engineering implementation and is under continuous development.
