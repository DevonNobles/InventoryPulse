# InventoryPulse

A real-time inventory management system built with Apache Kafka, Apache Spark, and PostgreSQL to demonstrate streaming data architecture patterns.

## 🎯 Project Overview

InventoryPulse is a learning-focused portfolio project that simulates a real-time inventory management system. The application generates, processes, and monitors inventory events (deliveries, sales, returns) using modern streaming technologies. When inventory drops below reorder points, the system automatically generates replenishment orders and sends email alerts for critical stock-outs.

## ✨ Key Features

### Event-Driven Architecture
- Decoupled components communicating via Kafka
- Scalable producer-consumer pattern
- Fault-tolerant message delivery

### Real-Time Processing
- Micro-batch processing with Spark Streaming
- Sub-second latency from event to database
- Automatic aggregation of concurrent events

### Intelligent Monitoring
- Asynchronous change detection with PostgreSQL NOTIFY
- Automatic reorder generation when stock is low
- Email alerts for critical inventory conditions

### Production-Ready Patterns
- Graceful shutdown with signal handling
- Rotating log files (2MB max, 8 backups)
- Checkpointing for streaming fault tolerance
- Environment-based configuration
- Comprehensive error handling and logging

## 🏗️ Architecture

```
┌─────────────────┐
│  inventory_mgr  │  Generates random inventory events
│  (Event Source) │  (Delivery, Sale, Return)
└────────┬────────┘
         │
         ↓ publishes to
    ┌────────────┐
    │   Kafka    │  Event streaming platform
    │   Topic    │  (inventory topic)
    └─────┬──────┘
          │
          ↓ consumed by
┌─────────────────────┐
│ inventory_updater   │  Spark Structured Streaming
│ (Stream Processor)  │  - Aggregates events by SKU
└──────────┬──────────┘  - Upserts to PostgreSQL
           │
           ↓ writes to
      ┌──────────┐
      │PostgreSQL│  Inventory database
      └────┬─────┘  + NOTIFY triggers
           │
           ↓ notifies
┌──────────────────────┐
│  inventory_monitor   │  Async listener
│  (Change Detector)   │  - Detects low stock
└──────────────────────┘  - Auto-generates reorders
                          - Sends email alerts
```

## 🛠️ Technology Stack

| Component | Technology | Purpose |
|-----------|-----------|---------|
| **Event Streaming** | Apache Kafka 8.0.0 (KRaft) | Message broker for event distribution |
| **Stream Processing** | Apache Spark 4.0.1 | Structured streaming and aggregation |
| **Database** | PostgreSQL | Inventory persistence and change notifications |
| **Language** | Python 3.x | Application development |
| **Async Framework** | asyncio + asyncpg | Non-blocking database monitoring |

## 📋 Prerequisites

Before running InventoryPulse, ensure you have:

- **Python 3.8+** with `venv` module
- **PostgreSQL** installed and running
  - Default expects: `localhost:5432` with user `postgres`
- **Confluent Kafka 8.0.0** installed in `./confluent-8.0.0/`
  - Download from: https://www.confluent.io/download/
- **Java 11+** (required by Spark and Kafka)
- **Unix-like environment** (Linux/macOS or WSL)

## 🚀 Quick Start

### 1. Clone and Setup

```bash
# Clone the repository
git clone "https://github.com/DevonNobles/InventoryPulse"
cd InventoryPulse

# Install Confluent Kafka in the project directory
wget https://packages.confluent.io/archive/8.0/confluent-8.0.0.tar.gz
tar -xzf confluent-8.0.0.tar.gz
```

### 2. Configure PostgreSQL (Optional)

By default, the system uses `localhost` with user `postgres`. To customize:

```bash
export POSTGRES_HOST=localhost
export POSTGRES_DB=inventory
export POSTGRES_USER=postgres
export POSTGRES_PASSWORD=your_password
```

### 3. Launch the System

```bash
./start.sh
```

You'll be prompted for the PostgreSQL password. The script will:
1. ✅ Stop any existing processes
2. ✅ Clean all data and logs
3. ✅ Create a fresh Python virtual environment
4. ✅ Set up the PostgreSQL database
5. ✅ Start Kafka (controller + broker)
6. ✅ Initialize inventory with 1500 SKUs
7. ✅ Start all three applications
8. ✅ Display the current inventory

### 4. Monitor the System

**Watch logs in real-time:**
```bash
tail -f logs/inventory.log
```

**Simulate a stock out with email alerts:**
```Bash
psql -h localhost -U postgres -d inventory -f postgres/force_stockout.sql
tail -f logs/smtp.log
```

**Query inventory status:**
```bash
psql -h localhost -U postgres -d inventory -c "SELECT * FROM inventory ORDER BY quantity LIMIT 10"
```

### 5. Stop the System
```bash
./stop.sh
```

## 🔄 How It Works

### 1. Event Generation
The `inventory_mgr` application generates three types of events:
- **Delivery**: Adds inventory (initial setup or reorders)
- **Sale**: Removes inventory (20x more frequent than returns)
- **Return**: Adds back returned items

Each event contains:
```json
{
  "event_type": "Sale",
  "sku": "ABC-0X1F-2301",
  "quantity": -5,
  "reorder_point": 500
}
```

### 2. Stream Processing
The `inventory_updater` uses Spark Structured Streaming to:
1. Consume events from Kafka's `inventory` topic
2. Parse and deserialize JSON payloads
3. Aggregate events by SKU within each micro-batch
4. Perform upsert operations to PostgreSQL:
   - **New SKUs**: Insert as new rows
   - **Existing SKUs**: Add quantities, update metadata
5. Send PostgreSQL NOTIFY on each batch completion

### 3. Change Detection
The `inventory_monitor` uses async PostgreSQL listening to:
1. Receive notifications on the `inventory_change` channel
2. Query for SKUs below reorder point
3. Generate delivery events (10x reorder point)
4. Publish reorder events back to Kafka
5. Send critical email alerts for stock-outs

### 4. Database Schema

```sql
CREATE TABLE inventory (
    sku VARCHAR(100) PRIMARY KEY,
    quantity INTEGER,
    "reorderPoint" INTEGER,
    "lastKey" TEXT,
    "lastEvent" VARCHAR(50),
    "lastOffset" BIGINT,
    "lastUpdated" TIMESTAMP
);
```

## 📊 Monitoring and Logs

### Log Files

| File                            | Content |
|---------------------------------|---------|
| `logs/inventory.log`            | All application logs |
| `logs/setup_YYYYMMDD_HHMMSS.log` | Startup sequence logs |
| `logs/kafka-controller.log`     | Kafka controller logs |
| `logs/kafka-broker.log`         | Kafka broker logs |
| `logs/smtp.log`                  | aiosmtpd server logs|

## 🧪 Testing Latency

InventoryPulse includes a latency measurement tool to verify event processing time from Kafka ingestion to PostgreSQL persistence.

### Running the Latency Test

**1. Generate a test event:**
```bash
python3 testing/test_latency.py
```

This queues a special `Latency_Test` event to Kafka and prints the queue timestamp:
```
Test sku generated...
Run the following in the terminal:
cat logs/inventory.log* | grep "Test Batch"
```

**2. Query the completion timestamp:**
```bash
cat logs/inventory.log* | grep "Test Batch"
```

Expected output:
```
2025-11-22 22:25:18,863 - 227313 - kafka_pipeline_utils.py - 241 - DEBUG - Test Batch: ID=16, Event=['TEST-0x00-0000', 0, 100, '04753da4-2cae-4a7f-82b9-032303c30b26', 'Latency_Test', 2835, Timestamp('2025-11-22 22:25:16.043000')]
2025-11-22 22:25:18,863 - 227313 - kafka_pipeline_utils.py - 242 - INFO - Test Batch: SKU=TEST-0x00-0000, Completed=2025-11-22 22:25:18.863585
```

**3. Calculate end-to-end latency:**

Manually compare the two timestamps:
- **Event Timestamp**: From first line of grep output
- **Completion time**: From second line of grep output

**Example:**
```
Event queued at:  2025-11-21 14:32:45.123456
Batch completed:  2025-11-21 14:32:48.456789
─────────────────────────────────────────────
Latency:         ~3.3 seconds
```

This measures the complete pipeline latency:
1. Kafka message delivery
2. Spark micro-batch consumption
3. Event aggregation
4. PostgreSQL upsert
5. Database commit

## 🐛 Troubleshooting

### Kafka Won't Start
- **Issue**: Port 9092 already in use
- **Solution**: `pkill -9 -f kafka.Kafka` then `./start.sh`

### PostgreSQL Connection Failed
- **Issue**: Database not running or wrong credentials
- **Solution**: Check PostgreSQL is running: `pg_isready -h localhost`

### No Events Processing
- **Issue**: Spark streaming not consuming
- **Solution**: Check `logs/inventory.log` for errors. Verify Kafka topic exists: `kafka-topics --list --bootstrap-server localhost:9092`

### Checkpoint Errors
- **Issue**: Incompatible checkpoint from previous run
- **Solution**: Remove checkpoint: `rm -rf inventory_mgr/checkpoint`

## 🎓 Learning Outcomes

This project demonstrates proficiency in:

1. **Distributed Systems**: Understanding of event streaming architectures and message brokers
2. **Stream Processing**: Real-time data aggregation and stateful processing with Spark
3. **Database Design**: Proper use of constraints, transactions, and notification mechanisms
4. **Async Programming**: Non-blocking I/O patterns with Python's asyncio
5. **Error Handling**: Graceful degradation, signal handling, and resource cleanup
6. **DevOps Practices**: Process management, logging strategies, and deployment scripts
7. **System Integration**: Connecting multiple technologies into a cohesive application

## 🔒 Security Notes

⚠️ **This is a development/learning project**. For production use:

1. Never use default passwords
2. Enable Kafka authentication (SASL/SSL)
3. Use PostgreSQL connection pooling
4. Implement proper secret management
5. Add authentication to email alerts
6. Enable Spark security features
7. Implement rate limiting on event generation

## 📄 License

This project is for educational and portfolio purposes.


**Note**: This system simulates inventory management for learning purposes. The email alerts use a local test SMTP server (aiosmtpd) and do not send real emails.