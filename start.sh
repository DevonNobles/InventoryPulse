#!/bin/bash

################################################################################
# InventoryPulse - Complete Environment Reset and Startup
################################################################################
#
# Description:
#   Full teardown and initialization script for the InventoryPulse application.
#   This script stops all running services, cleans all data and logs, rebuilds
#   the environment, and starts all components in the correct order.
#
# Components Started:
#   - PostgresSQL database (inventory schema)
#   - Confluent Kafka cluster (controller + broker)
#   - Inventory Manager (event generator)
#   - Inventory Updater (event processor)
#   - Inventory Monitor (monitoring service)
#
# Prerequisites:
#   - Python 3 with venv support
#   - PostgresSQL installation
#   - Confluent Kafka (in ./confluent-8.0.0/)
#   - Write permissions in current directory
#
# Warning:
#   This script performs destructive operations:
#   - Kills all Kafka and inventory application processes
#   - Deletes all Kafka data, logs, and checkpoints
#   - Removes and recreates Python virtual environment
#   - Rebuilds application from source
#
# Usage:
#   ./start.sh
#
# Output Logs:
#   - logs/setup_+%Y%m%d_%H%M%S.log: Initial inventory generation
#   - logs/inventory.log: Inventory manager runtime logs
#
################################################################################
# Kill existing processes
pkill -fe "inventory_mgr --run" || true
pkill -fe "inventory_updater" || true
pkill -fe "inventory_monitor" || true
sleep 5
(cd confluent-8.0.0 && kafka-server-stop)
pkill -9 -fe kafka.Kafka
sleep 5

# Create new logs directory
rm -Rfv logs
mkdir -p logs

# Set up logging - everything from here on is logged AND shown on screen
LOG_FILE="logs/setup_$(date +%Y%m%d_%H%M%S).log"
exec 1> >(tee -a "$LOG_FILE")
exec 2>&1

# Remove all state files
rm -Rfv inventory_mgr/checkpoint
rm -Rfv InventoryPulse.egg-info
rm -Rfv inventory_mgr/init_inv.pkl
rm -Rfv kafka-data

# Restart Python virtual environment
if command -v deactivate &> /dev/null; then
    deactivate
fi
rm -rf .venv
python3 -m venv .venv
source .venv/bin/activate
pip install -e .

# Create  inventory PostgresSQL database
(cd postgres && ./postgres_setup.sh)

# Start Kafka
./kafka_setup.sh

# Generate inventory events
inventory_mgr --init 1500 > logs/inventory.log 2>&1
sleep 5
nohup inventory_mgr --run >> logs/inventory.log 2>&1 &

# Run updater application
nohup inventory_updater >> logs/inventory.log 2>&1 &

# Start Email server
nohup python -m aiosmtpd -n -d -l localhost:1025 > logs/smtp.log 2>&1 &

# Run monitor application
nohup inventory_monitor >> logs/inventory.log 2>&1 &
sleep 10

# Query inventory table
psql -h localhost -U postgres -d inventory -c "SELECT * FROM inventory"