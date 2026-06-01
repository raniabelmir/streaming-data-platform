FROM apache/airflow:3.0.6-python3.11
USER root
RUN apt-get update && apt-get install -y git && rm -rf /var/lib/apt/lists/*
USER airflow
COPY requirements.txt .
RUN pip install -r requirements.txt