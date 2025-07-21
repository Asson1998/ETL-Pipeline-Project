#!/bin/sh
set -e

# Wait for MinIO to be ready
until mc alias set local http://localhost:9000 minioadmin minioadmin >/dev/null 2>&1; do
  echo "Waiting for MinIO to start..."
  sleep 1
done

# Create buckets
mc mb local/raw-data --ignore-existing
mc mb local/processed-data --ignore-existing
mc mb local/staging --ignore-existing

echo "MinIO initialized successfully!"
