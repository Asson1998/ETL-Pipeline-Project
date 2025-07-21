from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
import psycopg2

def simple_etl():
    records = [("Alice", 34), ("Bob", 45)]
    
    conn = psycopg2.connect(
        dbname="etl_data",
        user="etl_user",
        password="free_pipeline",
        host="postgres"
    )
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS users (
            id SERIAL PRIMARY KEY,
            name TEXT NOT NULL,
            age INTEGER NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    for name, age in records:
        cur.execute("INSERT INTO users (name, age) VALUES (%s, %s)", (name, age))
    conn.commit()
    conn.close()
    print("ETL completed successfully!")

with DAG(
    dag_id="simple_etl_v2",
    start_date=datetime(2023, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["etl"]
) as dag:
    
    etl_task = PythonOperator(
        task_id="run_simple_etl",
        python_callable=simple_etl
    )
