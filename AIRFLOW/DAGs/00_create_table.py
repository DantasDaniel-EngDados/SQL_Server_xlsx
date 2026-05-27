from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from datetime import datetime, timedelta


def run_init_sql():
    sql_file_path = '/opt/sql/00_create_table.sql'

    with open(sql_file_path, 'r', encoding='utf-8') as file:
        sql_statements = file.read()

    hook = MsSqlHook(mssql_conn_id='mssql_default')
    hook.run(sql_statements)


default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 9, 1),
    'catchup': False,
}


with DAG(
    dag_id='01_create_mssql_tables',
    default_args=default_args,
    schedule=None,
    tags=['init', 'mssql', 'sqlserver'],
) as dag:

    init_tables = PythonOperator(
        task_id='run_init_sql',
        python_callable=run_init_sql,
        execution_timeout=timedelta(minutes=2)
    )

    init_tables