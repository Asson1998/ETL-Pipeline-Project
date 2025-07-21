from datetime import datetime, timedelta
import pandas as pd
import numpy as np
import logging
from airflow import DAG
from airflow.operators.python import PythonOperator
from dags.utils.s3_utils import upload_to_minio
from dags.utils.spark_utils import get_spark_session
from sqlalchemy import create_engine

# Constants
RAW_BUCKET = "raw-data"
PROCESSED_BUCKET = "processed-data"
DB_CONN_STR = "postgresql://airflow:airflow@postgres/airflow"

# Configure logging
logger = logging.getLogger(__name__)

def generate_mock_data():
    """Generate sample e-commerce data"""
    np.random.seed(42)
    data = {
        "order_id": range(1001, 1021),
        "customer_id": np.random.randint(100, 120, 20),
        "product_id": np.random.choice(["A-101", "B-202", "C-303", "D-404"], 20),
        "quantity": np.random.randint(1, 5, 20),
        "price": np.round(np.random.uniform(10, 100, 20), 2),
        "order_date": pd.date_range(start="2023-01-01", periods=20, freq="D").strftime("%Y-%m-%d")
    }
    return pd.DataFrame(data)

def extract(**kwargs):
    """Extract data and upload to MinIO"""
    ti = kwargs['ti']
    logger.info("Generating mock data...")
    df = generate_mock_data()
    
    # Upload as CSV to MinIO
    csv_data = df.to_csv(index=False).encode()
    file_name = f"orders_{datetime.today().strftime('%Y%m%d')}.csv"
    logger.info(f"Uploading {file_name} to MinIO bucket {RAW_BUCKET}")
    upload_to_minio(RAW_BUCKET, file_name, csv_data)
    
    ti.xcom_push(key='file_name', value=file_name)
    return file_name

def transform(**kwargs):
    """Process data with PySpark"""
    ti = kwargs['ti']
    file_name = ti.xcom_pull(task_ids='extract_task')

    # Ensure bucket exists
    from dags.utils.s3_utils import create_bucket_if_not_exists
    create_bucket_if_not_exists("processed-data")
    
    logger.info(f"Starting transformation for file: {file_name}")
    
    spark = None
    try:
        logger.info("Creating Spark session...")
        spark = get_spark_session()
        logger.info("Spark session created successfully")
        
        # Read from MinIO
        s3_path = f"s3a://{RAW_BUCKET}/{file_name}"
        logger.info(f"Reading from: {s3_path}")
        df = spark.read.csv(s3_path, header=True, inferSchema=True)
        logger.info(f"Successfully read data. Row count: {df.count()}")
        
        # Perform transformations
        logger.info("Calculating total sales...")
        df = df.withColumn("total_sale", df["quantity"] * df["price"])
        
        # Aggregate data
        logger.info("Aggregating customer data...")
        agg_df = df.groupBy("customer_id").agg(
            {"total_sale": "sum", "order_id": "count"}
        ).withColumnRenamed("sum(total_sale)", "total_spent").withColumnRenamed("count(order_id)", "order_count")
        
        logger.info(f"Aggregated data. Row count: {agg_df.count()}")
        
        # Write processed data to MinIO
        output_path = f"s3a://{PROCESSED_BUCKET}/customer_stats_{datetime.today().strftime('%Y%m%d')}.parquet"
        logger.info(f"Writing data to: {output_path}")
        agg_df.write.mode("overwrite").parquet(output_path)
        
        logger.info("Data transformation complete")
        ti.xcom_push(key='output_path', value=output_path)
        return output_path
    except Exception as e:
        logger.error(f"Transform task failed: {str(e)}", exc_info=True)
        raise
    finally:
        if spark:
            logger.info("Stopping Spark session")
            spark.stop()

def load(**kwargs):
    """Load data to PostgreSQL"""
    ti = kwargs['ti']
    output_path = ti.xcom_pull(task_ids='transform_task')
    logger.info(f"Loading data from: {output_path}")
    
    spark = None
    try:
        logger.info("Creating Spark session for loading...")
        spark = get_spark_session()
        
        # Read processed data
        logger.info(f"Reading processed data from {output_path}")
        df = spark.read.parquet(output_path)
        pandas_df = df.toPandas()
        logger.info(f"Converted to Pandas DataFrame with {len(pandas_df)} rows")
        
        # Load to PostgreSQL
        logger.info("Connecting to PostgreSQL...")
        engine = create_engine(DB_CONN_STR)
        
        logger.info("Writing to customer_metrics table...")
        pandas_df.to_sql('customer_metrics', engine, if_exists='append', index=False)
        
        logger.info("Data loaded successfully")
        return f"Loaded {len(pandas_df)} records to PostgreSQL"
    except Exception as e:
        logger.error(f"Load task failed: {str(e)}", exc_info=True)
        raise
    finally:
        if spark:
            logger.info("Stopping Spark session")
            spark.stop()

def validate(**kwargs):
    """Validate data quality"""
    ti = kwargs['ti']
    output_path = ti.xcom_pull(task_ids='transform_task')
    logger.info(f"Validating data from: {output_path}")
    
    spark = None
    try:
        logger.info("Creating Spark session for validation...")
        spark = get_spark_session()
        df = spark.read.parquet(output_path)
        
        # Check 1: No negative values
        negative_check = df.filter(df.total_spent < 0).count() == 0
        logger.info(f"Negative values check: {negative_check}")
        
        # Check 2: Order count >= 1
        order_check = df.filter(df.order_count < 1).count() == 0
        logger.info(f"Order count check: {order_check}")
        
        # Check 3: At least 5 records
        count = df.count()
        count_check = count >= 5
        logger.info(f"Record count check: {count_check} (count={count})")
        
        if not all([negative_check, order_check, count_check]):
            raise ValueError("Data validation failed!")
        
        logger.info("Data validation passed")
        return "Data validation passed"
    except Exception as e:
        logger.error(f"Validation task failed: {str(e)}", exc_info=True)
        raise
    finally:
        if spark:
            logger.info("Stopping Spark session")
            spark.stop()

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(minutes=15)  # Increased timeout
}

with DAG(
    'advanced_etl',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
) as dag:
    
    extract_task = PythonOperator(
        task_id='extract_task',
        python_callable=extract,
        execution_timeout=timedelta(minutes=5)
    )
    
    transform_task = PythonOperator(
        task_id='transform_task',
        python_callable=transform,
        execution_timeout=timedelta(minutes=10)
    )
    
    load_task = PythonOperator(
        task_id='load_task',
        python_callable=load,
        execution_timeout=timedelta(minutes=5)
    )
    
    validate_task = PythonOperator(
        task_id='validate_task',
        python_callable=validate,
        execution_timeout=timedelta(minutes=5)
    )
    
    extract_task >> transform_task >> load_task >> validate_task
