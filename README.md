# Go + Kafka Coffee Order System

A microservices-based coffee order system demonstrating asynchronous message processing using Go and Apache Kafka.

## Overview

This project implements a producer-consumer pattern where orders are submitted via HTTP, queued in Kafka, and processed asynchronously. The system consists of two independent services communicating through Apache Kafka message broker.

## Architecture

```
Client → Producer (HTTP API) → Kafka → Consumer (Order Processor)
```

-  **Producer**: REST API service accepting coffee orders via HTTP POST requests
-  **Apache Kafka**: Message broker running in Docker (v3.7.0 on port 9092)
-  **Consumer**: Background worker processing orders from the Kafka queue

## Prerequisites

-  Go 1.25.1 or higher
-  Docker
-  Apache Kafka 3.7.0 (Docker container)

## Setup

### 1. Start Kafka

Launch Apache Kafka in a Docker container on port 9092:

```bash
docker run -d --name kafka \
  -p 9092:9092 \
  apache/kafka:3.7.0
```

### 2. Install Dependencies

```bash
go mod download
```

## Running the Application

### Start the Producer

```bash
cd producer
go run main.go
```

The producer starts an HTTP server on port 3000.

### Start the Consumer

```bash
cd consumer
go run main.go
```

The consumer connects to Kafka and begins processing messages from the `coffee_orders` topic.

## Usage

### Place an Order

Send a POST request to the producer:

```bash
curl -X POST http://localhost:3000/order \
  -H "Content-Type: application/json" \
  -d '{
    "customer_name": "John Doe",
    "coffee_type": "Espresso"
  }'
```

**Response:**

```json
{
   "success": true,
   "msg": "Order for John Doe placed successfully!"
}
```

The consumer will automatically receive and process the order, displaying:

```
Received order Count 1: | Topic (coffee_orders) | Message({"customer_name":"John Doe","coffee_type":"Espresso"})
Brewing coffee for order: {"customer_name":"John Doe","coffee_type":"Espresso"}
```

## Technical Details

### Producer Configuration

-  **Acknowledgment**: WaitForAll (ensures all replicas acknowledge)
-  **Retries**: Maximum of 5 retry attempts
-  **Topic**: `coffee_orders`

### Consumer Configuration

-  **Offset**: Reads from oldest available message
-  **Partition**: Consumes from partition 0
-  **Error Handling**: Graceful shutdown on SIGINT/SIGTERM signals

## Dependencies

-  `github.com/IBM/sarama` - Kafka client library for Go
