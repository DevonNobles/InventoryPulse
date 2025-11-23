#!/bin/bash

# Create "inventory" database
if ! psql -l | grep "inventory" &> /dev/null; then
  echo "Creating 'inventory' database"
  createdb -h localhost -U postgres inventory
fi
echo "Using 'inventory' database"

echo '======= Running create_table.sql ======='
echo '===== Creating new inventory table ====='
psql -h localhost -U postgres -d inventory -f create_table.sql
echo '========================================'