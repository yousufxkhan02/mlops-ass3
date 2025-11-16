FROM apache/airflow:2.8.1

USER root

# Install system dependencies
RUN apt-get update && \
    apt-get install -y git && \
    rm -rf /var/lib/apt/lists/*

USER airflow

# Install Python dependencies including DVC
RUN pip install --no-cache-dir \
    dvc==3.30.1 \
    pandas==2.0.3 \
    psycopg2-binary==2.9.9 \
    requests==2.31.0