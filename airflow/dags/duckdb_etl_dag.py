from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import duckdb
import pandas as pd
import logging
from minio import Minio
from io import BytesIO
from sklearn.datasets import load_iris

# Constants
MINIO_ENDPOINT = "minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin"
RAW_BUCKET = "raw-data"
PROCESSED_BUCKET = "processed-data"
DB_PATH = "/data/iris_metrics.db"  # Mounted volume path

logger = logging.getLogger(__name__)

def create_minio_client():
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False
    )

def ensure_bucket_exists(bucket_name):
    minio_client = create_minio_client()
    found = minio_client.bucket_exists(bucket_name)
    if not found:
        minio_client.make_bucket(bucket_name)

def extract(**kwargs):
    """Load Iris dataset and upload to MinIO"""
    logger.info("Loading Iris dataset")
    iris = load_iris()
    df = pd.DataFrame(iris.data, columns=iris.feature_names)
    df['species'] = [iris.target_names[t] for t in iris.target]
    
    # Upload to MinIO
    minio_client = create_minio_client()
    ensure_bucket_exists(RAW_BUCKET)
    
    csv_data = df.to_csv(index=False).encode()
    minio_client.put_object(
        RAW_BUCKET,
        "iris_raw.csv",
        BytesIO(csv_data),
        len(csv_data),
        content_type="text/csv"
    )
    logger.info("Uploaded raw data to MinIO")
    return "iris_raw.csv"

def transform(**kwargs):
    """Process data with DuckDB"""
    ti = kwargs['ti']
    file_name = ti.xcom_pull(task_ids='extract_task')
    
    minio_client = create_minio_client()
    ensure_bucket_exists(PROCESSED_BUCKET)
    
    # Get data from MinIO
    response = minio_client.get_object(RAW_BUCKET, file_name)
    csv_data = response.data.decode('utf-8')
    
    # Process with DuckDB - FIXED APPROACH
    conn = duckdb.connect()
    
    # Create a temporary table from the CSV string
    # Method 1: Using pandas as intermediate (more reliable)
    df = pd.read_csv(BytesIO(csv_data.encode()))
    conn.execute("CREATE TABLE iris AS SELECT * FROM df")
    
    # Method 2: Using DuckDB's string reader (alternative)
    # conn.execute("CREATE TABLE iris AS SELECT * FROM read_csv_auto(['" + csv_data.replace("'", "''") + "'])")
    
    # Calculate stats per species
    result = conn.execute("""
        SELECT 
            species,
            AVG(sepal_length) AS avg_sepal_length,
            AVG(sepal_width) AS avg_sepal_width,
            AVG(petal_length) AS avg_petal_length,
            AVG(petal_width) AS avg_petal_width
        FROM iris 
        GROUP BY species
    """).df()
    
    # Upload processed data
    parquet_buffer = BytesIO()
    result.to_parquet(parquet_buffer)
    minio_client.put_object(
        PROCESSED_BUCKET,
        "iris_processed.parquet",
        parquet_buffer,
        parquet_buffer.tell(),
        content_type="application/parquet"
    )
    logger.info("Uploaded processed data to MinIO")
    return result.to_dict()
    
def load(**kwargs):
    """Load to DuckDB persistent database"""
    ti = kwargs['ti']
    data = ti.xcom_pull(task_ids='transform_task')
    df = pd.DataFrame(data)
    
    # Connect to persistent DuckDB
    conn = duckdb.connect(DB_PATH)
    conn.execute("CREATE TABLE IF NOT EXISTS iris_metrics (species VARCHAR, avg_sepal_length DOUBLE, avg_sepal_width DOUBLE, avg_petal_length DOUBLE, avg_petal_width DOUBLE)")
    conn.execute("INSERT INTO iris_metrics SELECT * FROM df")
    
    # Verify load
    count = conn.execute("SELECT COUNT(*) FROM iris_metrics").fetchone()[0]
    logger.info(f"Loaded data to DuckDB. Total records: {count}")
    return f"Loaded {count} records"

def validate(**kwargs):
    """Validate data quality"""
    ti = kwargs['ti']
    data = ti.xcom_pull(task_ids='transform_task')
    df = pd.DataFrame(data)
    
    # Check 1: 3 unique species
    species_check = len(df['species'].unique()) == 3
    
    # Check 2: Positive averages
    positive_check = df.filter(like='avg_').gt(0).all().all()
    
    if species_check and positive_check:
        logger.info("Data validation passed")
        return "Validation successful"
    raise ValueError("Data validation failed!")

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
}

with DAG(
    'duckdb_etl',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['duckdb', 'minio']
) as dag:
    
    extract_task = PythonOperator(
        task_id='extract_task',
        python_callable=extract
    )
    
    transform_task = PythonOperator(
        task_id='transform_task',
        python_callable=transform
    )
    
    load_task = PythonOperator(
        task_id='load_task',
        python_callable=load
    )
    
    validate_task = PythonOperator(
        task_id='validate_task',
        python_callable=validate
    )

    extract_task >> transform_task >> load_task >> validate_task
