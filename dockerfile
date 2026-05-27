FROM apache/airflow:3.0.2

USER root

# Cria diretório e instala redis-tools
RUN mkdir -p /mnt/leituras && \
    mkdir -p /opt/sql && \
    mkdir -p /tmp && \
    apt-get update && \
    apt-get install -y redis-tools && \
    apt-get clean && rm -rf /var/lib/apt/lists/*
    
COPY ./SQL/00_create_table.sql /opt/sql

USER airflow
    RUN pip install apache-airflow-providers-microsoft-mssql pymssql

