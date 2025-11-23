#!/bin/bash

################################################################################
# InventoryPulse - Stop script
################################################################################
#
# Description:
#   Stops all InventoryPulse application running services
#
# Usage:
#   ./stop.sh
#
################################################################################

# Kill existing processes
pkill -f "inventory_mgr --run" || true
pkill -f "inventory_updater" || true
pkill -f "inventory_monitor" || true
pkill -f "aiosmtpd" || true
sleep 5
(cd confluent-8.0.0 && kafka-server-stop)
pkill -9 -f kafka.Kafka
sleep 5
