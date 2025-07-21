
## 2. SETUP_GUIDE.md

````markdown
# ETL Pipeline Setup Guide

This guide provides step-by-step instructions to set up and run the ETL pipeline on your local machine.

## Prerequisites
- **Docker**: [Install Docker](https://docs.docker.com/get-docker/)
- **Docker Compose**: [Install Docker Compose](https://docs.docker.com/compose/install/)
- **Git**: [Install Git](https://git-scm.com/downloads)
- **4GB+ RAM**: Spark requires significant memory
- **10GB+ Disk Space**: For Docker images and data storage

## Step 1: Clone the Repository
```bash
git clone https://github.com/<your-username>/etl-pipeline-project.git
cd etl-pipeline-project

Step 2: Configure Environment
Create a .env file with environment variables:

# Airflow Configuration
AIRFLOW_UID=1000
AIRFLOW_GID=0
AIRFLOW__CORE__EXECUTOR=LocalExecutor
AIRFLOW__CORE__LOAD_EXAMPLES=False
AIRFLOW__WEBSERVER__WEB_SERVER_WORKER_TIMEOUT=300

# MinIO Configuration
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin
MINIO_BUCKETS=raw-data,processed-data

# PostgreSQL Configuration
POSTGRES_USER=airflow
POSTGRES_PASSWORD=airflow
POSTGRES_DB=airflow

Step 3: Build and Start Services

# Build Docker images and start containers
docker-compose up -d --build

# Monitor startup logs
docker-compose logs -f

This will start:

PostgreSQL (database)

MinIO (S3-compatible storage)

Airflow webserver

Airflow scheduler

Flower (monitoring)

Step 4: Initialize Services
Airflow Initialization
Airflow will automatically:

Initialize the database

Create an admin user (admin/admin)

Load DAG definitions

MinIO Initialization
Buckets will be created automatically via the init script.

To verify manually:
docker-compose exec minio mc ls local/

Step 5: Access Services
Airflow UI
Open http://localhost:8080

Login with:

Username: admin

Password: admin

Enable the advanced_etl DAG

MinIO Console
Open http://localhost:9001

Login with:

Username: minioadmin

Password: minioadmin

Verify buckets: raw-data, processed-data

docker-compose exec postgres psql -U airflow -d airflow -c "SELECT * FROM customer_metrics;"

Step 6: Run the ETL Pipeline
In Airflow UI, find the advanced_etl DAG

Click the play button (▶) to trigger a run

Monitor progress in the UI

Step 7: Verify Results
Check MinIO Data
Access MinIO Console at http://localhost:9001

Check raw-data for CSV files

Check processed-data for Parquet files

Check PostgreSQL Data
docker-compose exec postgres psql -U airflow -d airflow -c "SELECT * FROM customer_metrics;"

Sample output:

 customer_id | total_spent | order_count |         created_at         
-------------+-------------+-------------+----------------------------
         101 |      250.75 |           3 | 2023-08-15 10:23:45.123456
         102 |      189.50 |           2 | 2023-08-15 10:23:45.123456

Step 8: Monitoring

View Logs
# Airflow webserver logs
docker-compose logs -f airflow-webserver

# Airflow scheduler logs
docker-compose logs -f airflow-scheduler

# Specific task logs
docker-compose exec airflow-webserver airflow tasks logs dag_id task_id execution_date

Step 9: Stopping Services

# Stop and preserve data
docker-compose down

# Stop and remove all data
docker-compose down -v

Troubleshooting
Common Issues
Airflow webserver not starting:
docker-compose logs -f airflow-webserver
docker-compose restart airflow-webserver

MinIO bucket not found:
docker-compose exec minio mc mb local/processed-data

Spark memory errors:
Increase memory in airflow/dags/utils/spark_utils.py:
.config("spark.driver.memory", "4g") \
.config("spark.executor.memory", "4g") \

DAG not appearing:
docker-compose restart airflow-scheduler

**Reset Environment
# Full cleanup
docker-compose down -v --remove-orphans
sudo rm -rf pgdata minio_data
docker system prune -a -f

# Rebuild
docker-compose build
docker-compose up -d