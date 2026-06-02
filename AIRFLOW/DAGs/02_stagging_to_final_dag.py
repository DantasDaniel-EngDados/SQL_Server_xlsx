from __future__ import annotations
from airflow import DAG
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta
from pathlib import Path

SQL_PATH = Path("/opt/sql/02_staging_to_final_dag.sql")
LOG_SQL_PATH = Path("/opt/sql/03_staging_to_final_log.sql")
CHECK_SQL_PATH = Path("/opt/sql/04_staging_to_final_check.sql")
MSSQL_CONN_ID = "mssql_default"


def ler_sql(caminho: Path) -> str:
    if not caminho.exists():
        raise FileNotFoundError(f"Arquivo SQL não encontrado: {caminho}")
    return caminho.read_text(encoding="utf-8")


def run_staging_to_final():
    hook = MsSqlHook(mssql_conn_id=MSSQL_CONN_ID)
    
    # Executa MERGE (cria tabela final + transfere dados válidos)
    merge_sql = ler_sql(SQL_PATH)
    hook.run(merge_sql)
    print("MERGE concluído: dados da staging transferidos para a tabela final.")
    
    # Registra log de carga
    log_sql = ler_sql(LOG_SQL_PATH)
    hook.run(log_sql)
    print("Log de carga registrado.")
    
    # Verifica carga final
    check_sql = ler_sql(CHECK_SQL_PATH)
    result = hook.get_records(check_sql)
    print(f"Linhas na tabela final: {result}")
    
    return {"status": "SUCCESS", "rows": result}


default_args = {
    "owner": "data-eng",
    "start_date": datetime(2026, 1, 1),
    "catchup": False,
    "execution_timeout": timedelta(minutes=5),
}

with DAG(
    dag_id="01_stagging_to_final_dag",
    default_args=default_args,
    schedule="@daily",
    tags=["mssql", "transformation", "final", "merge"],
) as dag:

    transform = PythonOperator(
        task_id="run_staging_to_final",
        python_callable=run_staging_to_final,
    )

    transform