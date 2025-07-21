-- Create Airflow database if not exists
SELECT 'CREATE DATABASE airflow'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec

-- Create ETL database and user
CREATE DATABASE etl_data;
CREATE USER etl_user WITH PASSWORD 'free_pipeline';
GRANT ALL PRIVILEGES ON DATABASE etl_data TO etl_user;


CREATE TABLE IF NOT EXISTS customer_metrics (
    customer_id INTEGER NOT NULL,
    total_spent DECIMAL(10, 2) NOT NULL,
    order_count INTEGER NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
