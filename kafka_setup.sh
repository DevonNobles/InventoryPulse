#!/bin/bash

################################################################################
# Kafka Local Cluster Startup Script
################################################################################
#
# Description:
#   Initializes and starts a local Apache Kafka cluster in KRaft mode
#   This script sets up a single controller and broker instance
#
# Prerequisites:
#   - Confluent Kafka must be installed and available in the current directory
#   - Write permissions in the current working directory
#
# What This Script Does:
#   1. Generates a unique cluster ID for KRaft metadata
#   2. Creates and configures isolated data directories
#   3. Formats storage for controller and broker
#   4. Starts the Kafka controller and waits for initialization
#   5. Starts the Kafka broker and waits for initialization
#   6. Verifies cluster connectivity
#   7. Creates a default 'inventory' topic
#
# Usage:
#   ./kafka_setup.sh
#
# Output:
#   - controller.log: Controller process logs
#   - broker.log: Broker process logs
#   - kafka-data/: Data directory containing all Kafka state
#
# Notes:
#   - This script removes existing kafka-data directory on each run
#   - Processes run in background using nohup
#   - Script waits for log stability to ensure proper initialization
#
################################################################################

# Set environment variables
CONFLUENT_DIR="$PWD/confluent-8.0.0"
KAFKA_DATA_DIR="$PWD/kafka-data"
PATH="$CONFLUENT_DIR/bin:$PATH"
CLUSTER_ID=$($CONFLUENT_DIR/bin/kafka-storage random-uuid)

# Create new log directories
rm -rf "$KAFKA_DATA_DIR"
mkdir -p "$KAFKA_DATA_DIR/controller-data" "$KAFKA_DATA_DIR/broker-data" "$KAFKA_DATA_DIR/tmp"

# Create temporary config files
# This avoids modifying the original configurations
cp confluent-8.0.0/etc/kafka/controller.properties "$KAFKA_DATA_DIR/tmp/controller-temp.properties"
cp confluent-8.0.0/etc/kafka/broker.properties "$KAFKA_DATA_DIR/tmp/broker-temp.properties"

# Dynamically set the log.dirs path to ensure Kafka stores all data in the local kafka-data folder
sed -i "s|log.dirs=.*|log.dirs=$KAFKA_DATA_DIR/controller-data|g" "$KAFKA_DATA_DIR/tmp/controller-temp.properties"
sed -i "s|log.dirs=.*|log.dirs=$KAFKA_DATA_DIR/broker-data|g" "$KAFKA_DATA_DIR/tmp/broker-temp.properties"


# Format storage
$CONFLUENT_DIR/bin/kafka-storage format -t "$CLUSTER_ID" -c "$KAFKA_DATA_DIR/tmp/controller-temp.properties"
$CONFLUENT_DIR/bin/kafka-storage format -t "$CLUSTER_ID" -c "$KAFKA_DATA_DIR/tmp/broker-temp.properties"

# Start Kafka controller
nohup kafka-server-start "$KAFKA_DATA_DIR/tmp/controller-temp.properties" > logs/kafka-controller.log 2>&1 &

# Wait for controller logs to stabilize (no new activity)
echo "Waiting for controller initialization to complete..."
LOG_SIZE_BEFORE=$(wc -l < logs/kafka-controller.log 2>/dev/null || echo 0)
sleep 10

while true; do
  LOG_SIZE_AFTER=$(wc -l < logs/kafka-controller.log 2>/dev/null || echo 0)
  if [ "$LOG_SIZE_BEFORE" -eq "$LOG_SIZE_AFTER" ]; then
    echo "Controller logs stable - initialization complete!"
    break
  fi
  echo "Controller still initializing (logs growing)..."
  LOG_SIZE_BEFORE=$LOG_SIZE_AFTER
  sleep 5
done

# Start Kafka broker
nohup kafka-server-start "$KAFKA_DATA_DIR/tmp/broker-temp.properties" > logs/kafka-broker.log 2>&1 &

# Wait for controller logs to stabilize (no new activity)
echo "Waiting for broker initialization to complete..."
LOG_SIZE_BEFORE=$(wc -l < logs/kafka-broker.log 2>/dev/null || echo 0)
sleep 10

while true; do
  LOG_SIZE_AFTER=$(wc -l < logs/kafka-broker.log 2>/dev/null || echo 0)
  if [ "$LOG_SIZE_BEFORE" -eq "$LOG_SIZE_AFTER" ]; then
    echo "Broker logs stable - initialization complete!"
    break
  fi
  echo "Broker still initializing (logs growing)..."
  LOG_SIZE_BEFORE=$LOG_SIZE_AFTER
  sleep 10
done

# Print Kafka ready to the console
kafka-broker-api-versions --bootstrap-server localhost:9092
if [ $? -eq 0 ] ;then
  echo "Kafka ready!"
fi

# Create "inventory" topic
kafka-topics --create --topic inventory --bootstrap-server localhost:9092 --partitions 2 --replication-factor 1