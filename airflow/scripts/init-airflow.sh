#!/bin/bash

# Wait for PostgreSQL
echo "Waiting for PostgreSQL to be ready..."
until PGPASSWORD=airflow psql -h postgres -U airflow -d airflow -c "SELECT 1" >/dev/null 2>&1; do
  sleep 2
done

# Initialize Airflow
echo "Initializing Airflow database..."
airflow db init

# Create admin user
echo "Creating admin user..."
airflow users create \
    --username admin \
    --password admin \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@example.com

echo "Initialization complete!"
