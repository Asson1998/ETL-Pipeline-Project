FROM apache/airflow:2.7.0

# Install dependencies
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Copy scripts and set permissions as airflow user
COPY scripts /opt/airflow/scripts
RUN chmod +x /opt/airflow/scripts/init-airflow.sh
