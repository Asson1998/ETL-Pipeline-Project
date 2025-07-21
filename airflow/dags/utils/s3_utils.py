from minio import Minio
from io import BytesIO
import boto3

def get_minio_client():
    return Minio(
        "minio:9000",
        access_key="minioadmin",
        secret_key="minioadmin",
        secure=False
    )

def upload_to_minio(bucket, object_name, data):
    client = get_minio_client()
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
        print(f"Created bucket: {bucket}")
    client.put_object(
        bucket,
        object_name,
        BytesIO(data),
        length=len(data)
    )
    print(f"Uploaded {object_name} to {bucket}")

def download_from_minio(bucket, object_name):
    client = get_minio_client()
    return client.get_object(bucket, object_name).data

def get_boto3_resource():
    return boto3.resource(
        's3',
        endpoint_url='http://minio:9000',
        aws_access_key_id='minioadmin',
        aws_secret_access_key='minioadmin',
        config=boto3.session.Config(signature_version='s3v4')
    )

def list_bucket_objects(bucket):
    client = get_minio_client()
    return [obj.object_name for obj in client.list_objects(bucket)]

def create_bucket_if_not_exists(bucket_name):
    client = get_minio_client()
    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)
        print(f"Created bucket: {bucket_name}")
    else:
        print(f"Bucket {bucket_name} already exists")
