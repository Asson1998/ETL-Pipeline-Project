from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from pyspark.sql import SparkSession
import psycopg2

def extract_transform():
    spark = SparkSession.builder \
        .appName("ETL_Pipeline") \
        .master("local[*]") \
        .getOrCreate()
    
    # Simulate data extraction
    data = [("Alice", 34), ("Bob", 45), ("Charlie", 28)]
    df = spark.createDataFrame(data, ["name", "age"])
    
    # Transformation: Filter age > 30
    transformed_df = df.filter(df.age > 30)
    return [(row.name, row.age) for row in transformed_df.collect()]

def load(ti):
    records = ti.xcom_pull(task_ids="extract_transform_task")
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

with DAG(
    dag_id="simple_etl",
    start_date=datetime(2023, 1, 1),
    schedule_interval="@daily",
    catchup=False
) as dag:
    
    etl_task = PythonOperator(
        task_id="extract_transform_task",
        python_callable=extract_transform
    )
    
    load_task = PythonOperator(
        task_id="load_task",
        python_callable=load
    )
    
    etl_task >> load_task
