FROM apache/airflow:3.0.2

USER root

# Cria diretório e instala redis-tools
RUN mkdir -p /mnt/EXCEL && \
    mkdir -p /opt/sql && \
    mkdir -p /tmp && \
    mkdir -p /opt/airflow/dags/data/ && \
    apt-get update && \
    apt-get install -y redis-tools && \
    apt-get clean && rm -rf /var/lib/apt/lists/*
    
COPY ./SQL/00_create_table.sql /opt/sql
COPY ./SQL/01_excel_to_staging_dag.sql /opt/sql
COPY ./SQL/02_staging_to_final_dag.sql /opt/sql
COPY ./SQL/03_staging_to_final_log.sql /opt/sql
COPY ./SQL/04_staging_to_final_check.sql /opt/sql

USER airflow
RUN pip install apache-airflow-providers-microsoft-mssql pymssql
RUN pip install pandas openpyxl pyodbc
