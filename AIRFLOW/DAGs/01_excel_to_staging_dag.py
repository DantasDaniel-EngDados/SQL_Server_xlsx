from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from datetime import datetime, timedelta
from pathlib import Path
import pandas as pd
import numpy as np
import re


EXPECTED_COLUMNS = [
    "transaction_id","customer_id","transaction_datetime","amount","merchant",
    "transaction_type","channel","device_id","ip_address","city","state",
    "status","has_chargeback","is_international"
]


TRANSACTION_TYPES = {"purchase": "Purchase", "refund": "Refund", "withdrawal": "Withdrawal", "transfer": "Transfer"}
CHANNELS = {"web": "Web", "mobile": "Mobile", "card": "Card", "app": "App", "pos": "POS"}
STATUS_MAP = {
    "approved": "Approved", "succeeded": "Succeeded", "success": "Succeeded",
    "failed": "Failed", "declined": "Declined", "pending": "Pending"
}
STATES = {
    "AC","AL","AP","AM","BA","CE","DF","ES","GO","MA","MG","MS","MT",
    "PA","PB","PE","PI","PR","RJ","RN","RO","RR","RS","SC","SE","SP","TO"
}
DT_PATTERNS = ["%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M", "%Y-%m-%d %H:%M"]


DATA_DIR = Path("/mnt/EXCEL")
PROCESSED_FILE = Path("/tmp/processed_transactions.txt")
SQL_PATH = Path("/opt/sql/01_excel_to_staging_dag.sql")
MSSQL_CONN_ID = "mssql_default"
STAGING_TABLE = "dbo.stg_transactions"
QUARANTINE_TABLE = "dbo.stg_transactions_quarantine"


def nullify(v):
    if v is None:
        return None
    if isinstance(v, float) and np.isnan(v):
        return None
    v = str(v).strip()
    if v == "" or v.upper() == "NULL":
        return None
    return v


def looks_like_ip(v):
    v = nullify(v)
    if not v:
        return False
    return re.fullmatch(r"\d{1,3}(?:\.\d{1,3}){3}", v) is not None


def looks_like_state(v):
    v = nullify(v)
    return v.upper() in STATES if v else False


def parse_bool(v):
    v = nullify(v)
    if v is None:
        return None
    mapping = {"true": 1, "false": 0, "1": 1, "0": 0, "yes": 1, "no": 0}
    return mapping.get(v.lower())


def parse_datetime(v):
    v = nullify(v)
    if v is None:
        return None
    if hasattr(v, 'to_pydatetime'):
        return pd.Timestamp(v).strftime("%Y-%m-%d %H:%M:%S")
    v = str(v).replace("\t", " ").strip()
    for fmt in DT_PATTERNS:
        try:
            return datetime.strptime(v, fmt).strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue
    try:
        return pd.to_datetime(v, dayfirst=True, errors='coerce').strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return None


def parse_amount(v):
    v = nullify(v)
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return round(float(v), 2)
    s = str(v).replace("R$", "").replace(" ", "")
    if re.search(r"\d,\d{2}$", s) and s.count(",") == 1:
        s = s.replace(".", "").replace(",", ".")
    try:
        return round(float(s), 2)
    except ValueError:
        return None


def normalize_transaction_type(v):
    v = nullify(v)
    return TRANSACTION_TYPES.get(v.lower(), v.title()) if v else None


def normalize_channel(v):
    v = nullify(v)
    return CHANNELS.get(v.lower(), v.title()) if v else None


def normalize_status(v):
    v = nullify(v)
    return STATUS_MAP.get(v.lower(), v.title()) if v else None


def force_14_columns(values):
    values = list(values)
    if len(values) < len(EXPECTED_COLUMNS):
        values += [None] * (len(EXPECTED_COLUMNS) - len(values))
    elif len(values) > len(EXPECTED_COLUMNS):
        values = values[:len(EXPECTED_COLUMNS)]
    return values


def repair_shift(row):
    row = [nullify(x) for x in row]
    row = force_14_columns(row)
    if not looks_like_ip(row[8]) and row[9] is None and row[10] is not None and looks_like_state(row[10]):
        if row[8] and not looks_like_state(row[8]):
            row[9] = row[8]
            row[8] = None
    return row


def standardize_record(values, source_line):
    row = repair_shift(values)
    rec = dict(zip(EXPECTED_COLUMNS, row))
    rec["transaction_datetime"] = parse_datetime(rec["transaction_datetime"])
    rec["amount"] = parse_amount(rec["amount"])
    rec["transaction_type"] = normalize_transaction_type(rec["transaction_type"])
    rec["channel"] = normalize_channel(rec["channel"])
    rec["status"] = normalize_status(rec["status"])
    rec["has_chargeback"] = parse_bool(rec["has_chargeback"])
    rec["is_international"] = parse_bool(rec["is_international"])
    rec["state"] = rec["state"].upper() if rec["state"] else None
    rec["source_line"] = source_line
    return rec


def validate_record(rec):
    errors = []
    if not rec["transaction_id"]:
        errors.append("missing_transaction_id")
    if rec["transaction_datetime"] is None:
        errors.append("invalid_datetime")
    if rec["state"] and rec["state"] not in STATES:
        errors.append("invalid_state")
    if rec["ip_address"] and not looks_like_ip(rec["ip_address"]):
        errors.append("invalid_ip")
    return errors


def ler_sql(caminho: Path) -> str:
    if not caminho.exists():
        raise FileNotFoundError(f"Arquivo SQL não encontrado: {caminho}")
    return caminho.read_text(encoding="utf-8")


def criar_tabelas():
    """Cria as tabelas no SQL Server (roda sempre, independentemente de haver arquivos)"""
    hook = MsSqlHook(mssql_conn_id=MSSQL_CONN_ID)
    sql = ler_sql(SQL_PATH)
    hook.run(sql)
    print("Tabelas verificadas/criadas no SQL Server")


def listar_arquivos_nao_processados():
    if not DATA_DIR.exists():
        print(f"Diretório de dados não encontrado: {DATA_DIR}")
        return []

    PROCESSED_FILE.touch(exist_ok=True)

    processados = set(
        linha.strip()
        for linha in PROCESSED_FILE.read_text(encoding="utf-8").splitlines()
        if linha.strip()
    )

    arquivos_xlsx = sorted(DATA_DIR.glob("*.xlsx"))
    pendentes = [arquivo for arquivo in arquivos_xlsx if arquivo.name not in processados]

    print(f"Arquivos no diretório: {len(arquivos_xlsx)} | Pendentes: {len(pendentes)}")
    return pendentes


def marcar_arquivo_processado(nome_arquivo: str):
    with PROCESSED_FILE.open("a", encoding="utf-8") as f:
        f.write(f"{nome_arquivo}\n")


def processar_arquivos():
    hook = MsSqlHook(mssql_conn_id=MSSQL_CONN_ID)
    conn = hook.get_conn()
    cur = conn.cursor()

    arquivos = listar_arquivos_nao_processados()

    if not arquivos:
        print("Nenhum arquivo novo para processar.")
        cur.close()
        conn.close()
        return

    print(f"Tabelas verificadas/criadas. Arquivos pendentes: {len(arquivos)}")

    # IDs que já existem no banco (staging + final) ANTES desse batch
    cur.execute("SELECT DISTINCT transaction_id FROM dbo.stg_transactions WHERE transaction_id IS NOT NULL")
    transaction_ids_staging_banco = set(row[0] for row in cur.fetchall())

    transaction_ids_final = set()
    cur.execute("SELECT OBJECT_ID('dbo.transactions', 'U')")
    result = cur.fetchone()
    if result[0] is not None:
        cur.execute("SELECT DISTINCT transaction_id FROM dbo.transactions WHERE transaction_id IS NOT NULL")
        transaction_ids_final = set(row[0] for row in cur.fetchall())
        print(f"Tabela final existe. Transaction IDs na final: {len(transaction_ids_final)}")
    else:
        print("Tabela final 'dbo.transactions' ainda não existe. Pulando check de duplicidade na final.")

    # IDs vistos NESTE batch (acumulador entre arquivos)
    transaction_ids_batch = set(transaction_ids_staging_banco)

    all_clean_rows = []
    all_quarantine_rows = []

    for arquivo in arquivos:
        print(f"Iniciando processamento do arquivo: {arquivo.name}")

        df = pd.read_excel(arquivo, dtype=object)
        records = df.fillna(value=np.nan).to_dict(orient="records")

        clean_rows = []
        quarantine_rows = []

        # Duplicidade dentro do mesmo arquivo
        transaction_ids_vistos_no_arquivo = {}

        for idx, record in enumerate(records, start=2):
            values = [record.get(col) for col in EXPECTED_COLUMNS]
            fixed = standardize_record(values, idx)
            errors = validate_record(fixed)

            tid = fixed["transaction_id"]

            # DUPLICIDADE 1: dentro do mesmo arquivo
            if tid:
                if tid in transaction_ids_vistos_no_arquivo:
                    errors.append("duplicate_transaction_id_dentro_arquivo")
                else:
                    transaction_ids_vistos_no_arquivo[tid] = fixed.copy()

            # DUPLICIDADE 2: já existe no banco (staging) ANTES do batch
            if tid and tid in transaction_ids_staging_banco:
                errors.append("duplicate_transaction_id_na_staging")

            # DUPLICIDADE 2B: já foi visto neste batch (entre arquivos)
            if tid and tid in transaction_ids_batch and tid not in transaction_ids_staging_banco:
                errors.append("duplicate_transaction_id_na_staging")

            # DUPLICIDADE 3: já existe na tabela final
            if tid and tid in transaction_ids_final:
                errors.append("duplicate_transaction_id_na_final")

            fixed["error_count"] = len(errors)
            fixed["errors"] = "|".join(errors) if errors else None
            fixed["error_type"] = errors[0] if errors else None

            if errors:
                quarantine_rows.append(fixed.copy())
            else:
                clean_rows.append(fixed.copy())
                # Registrar tid como visto neste batch
                if tid:
                    transaction_ids_batch.add(tid)

        all_clean_rows.extend(clean_rows)
        all_quarantine_rows.extend(quarantine_rows)

        print(f"Arquivo {arquivo.name} analisado | Clean: {len(clean_rows)} | Quarantine: {len(quarantine_rows)}")

    # Truncate APENAS UMA VEZ no final
    if all_clean_rows or all_quarantine_rows:
        cur.execute(f"IF OBJECT_ID('{STAGING_TABLE}', 'U') IS NOT NULL DELETE FROM {STAGING_TABLE}")

    if all_clean_rows:
        clean_tuples = [
            (
                r["transaction_id"], r["customer_id"], r["transaction_datetime"],
                r["amount"], r["merchant"], r["transaction_type"], r["channel"],
                r["device_id"], r["ip_address"], r["city"], r["state"],
                r["status"], r["has_chargeback"], r["is_international"],
                r["source_line"], r["error_count"], r["errors"], r["error_type"]
            )
            for r in all_clean_rows
        ]

        cur.executemany(
            f"""INSERT INTO {STAGING_TABLE} (
                transaction_id, customer_id, transaction_datetime, amount, merchant,
                transaction_type, channel, device_id, ip_address, city, state,
                status, has_chargeback, is_international, source_line, error_count, errors, error_type
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            clean_tuples
        )

    if all_quarantine_rows:
        quarantine_tuples = [
            (
                r["transaction_id"], r["customer_id"], r["transaction_datetime"],
                r["amount"], r["merchant"], r["transaction_type"], r["channel"],
                r["device_id"], r["ip_address"], r["city"], r["state"],
                r["status"], r["has_chargeback"], r["is_international"],
                r["source_line"], r["error_count"], r["errors"], r["error_type"]
            )
            for r in all_quarantine_rows
        ]

        cur.executemany(
            f"""INSERT INTO {QUARANTINE_TABLE} (
                transaction_id, customer_id, transaction_datetime, amount, merchant,
                transaction_type, channel, device_id, ip_address, city, state,
                status, has_chargeback, is_international, source_line, error_count, errors, error_type
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            quarantine_tuples
        )

    conn.commit()

    for arquivo in arquivos:
        marcar_arquivo_processado(arquivo.name)
        print(f"Arquivo processado: {arquivo.name}")

    cur.close()
    conn.close()


default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 9, 1),
    "catchup": False,
    "execution_timeout": timedelta(minutes=5),
}


with DAG(
    dag_id="00_excel_to_staging_dag",
    default_args=default_args,
    schedule=None,
    tags=["excel", "mssql", "raw", "controlled"],
) as dag:

    criar_tabelas_task = PythonOperator(
        task_id="criar_tabelas",
        python_callable=criar_tabelas,
    )

    processar_arquivos_task = PythonOperator(
        task_id="processar_arquivos_excel",
        python_callable=processar_arquivos,
    )

    criar_tabelas_task >> processar_arquivos_task