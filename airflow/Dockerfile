FROM apache/airflow:2.7.0

USER root

# Install system dependencies
RUN apt-get update && \
    apt-get install -y \
    openjdk-11-jre-headless \
    curl \
    unzip \
    libpq-dev \
    gcc \
    g++ \
    python3-dev \
    libffi-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Add Hadoop AWS JARs
RUN mkdir -p /opt/spark/jars && \
    curl -o /opt/spark/jars/hadoop-aws-3.3.1.jar \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.1/hadoop-aws-3.3.1.jar && \
    curl -o /opt/spark/jars/aws-java-sdk-bundle-1.11.901.jar \
    https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.11.901/aws-java-sdk-bundle-1.11.901.jar && \
    chown -R airflow:root /opt/spark

# Copy requirements
COPY requirements.txt /requirements.txt

# Install Python dependencies
USER airflow

# Fix installation order
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir "setuptools<58.0.0" && \
    pip install --no-cache-dir -r /requirements.txt

# Set Spark environment using absolute paths
ENV SPARK_HOME=/home/airflow/.local/lib/python3.8/site-packages/pyspark
ENV PATH=$PATH:/home/airflow/.local/bin:$SPARK_HOME/bin
ENV PYSPARK_PYTHON=python3

# Fixed PYTHONPATH - removed undefined variable reference
ENV PYTHONPATH=$SPARK_HOME/python:$SPARK_HOME/python/lib/py4j-0.10.9.5-src.zip

# Critical fix: Ensure user binaries are in PATH
ENV PATH=/home/airflow/.local/bin:$PATH
