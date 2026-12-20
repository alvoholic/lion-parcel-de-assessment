import os
from contextlib import closing
from datetime import datetime, timedelta, timezone

import psycopg2
from psycopg2.extras import execute_values
from airflow import DAG
from airflow.operators.python import PythonOperator

PIPELINE_NAME = "retail_transactions_etl"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

# Baca ulang data 5 menit sebelum watermark, supaya transaksi yang commit
# terlambat (updated_at lebih lama dari watermark) tidak terlewat.
# Aman karena load memakai UPSERT (idempotent) dan audit memakai ON CONFLICT.
LOOKBACK = timedelta(minutes=5)

# Jumlah baris per batch saat membaca dari source (server-side cursor).
BATCH_SIZE = 5000


def _source_conn():
    return psycopg2.connect(
        host=os.environ["SOURCE_DB_HOST"],
        port=int(os.environ.get("SOURCE_DB_PORT", "5432")),
        dbname=os.environ["SOURCE_DB_NAME"],
        user=os.environ["SOURCE_DB_USER"],
        password=os.environ["SOURCE_DB_PASSWORD"],
    )


def _dwh_conn():
    return psycopg2.connect(
        host=os.environ["DWH_DB_HOST"],
        port=int(os.environ.get("DWH_DB_PORT", "5432")),
        dbname=os.environ["DWH_DB_NAME"],
        user=os.environ["DWH_DB_USER"],
        password=os.environ["DWH_DB_PASSWORD"],
    )


UPSERT_SQL = """
    INSERT INTO dw.dim_fact_transactions (
        transaction_id, customer_id, outlet_code, amount, currency,
        status, is_deleted, source_created_at, source_updated_at,
        deleted_at, etl_run_id
    )
    VALUES %s
    ON CONFLICT (transaction_id) DO UPDATE SET
        customer_id = EXCLUDED.customer_id,
        outlet_code = EXCLUDED.outlet_code,
        amount = EXCLUDED.amount,
        currency = EXCLUDED.currency,
        status = EXCLUDED.status,
        is_deleted = EXCLUDED.is_deleted,
        source_updated_at = EXCLUDED.source_updated_at,
        deleted_at = EXCLUDED.deleted_at,
        etl_loaded_at = NOW(),
        etl_run_id = EXCLUDED.etl_run_id;
"""

# Target konflik sesuai unique index uq_soft_delete_log di sql/dwh_init.sql
# (PostgreSQL 15+ dengan NULLS NOT DISTINCT).
AUDIT_SQL = """
    INSERT INTO audit.soft_delete_log (
        transaction_id, deleted_at_src, etl_run_id, notes
    )
    VALUES %s
    ON CONFLICT (transaction_id, deleted_at_src) DO NOTHING;
"""

SOURCE_SQL = """
    SELECT transaction_id, customer_id, outlet_code, amount, currency,
           status, is_deleted, created_at, updated_at, deleted_at
    FROM transactions
    WHERE updated_at > %s
    ORDER BY updated_at ASC;
"""

WATERMARK_SELECT_SQL = """
    SELECT last_updated_at
    FROM dw.etl_watermark
    WHERE pipeline_name = %s;
"""

# GREATEST: watermark hanya boleh maju, tidak pernah mundur.
WATERMARK_UPDATE_SQL = """
    UPDATE dw.etl_watermark
    SET last_updated_at = GREATEST(last_updated_at, %s),
        updated_at = NOW()
    WHERE pipeline_name = %s;
"""


def run_incremental_etl(**context):
    run_id = context["run_id"]

    total_rows = 0
    total_soft_deletes = 0
    max_updated_at = None

    with closing(_source_conn()) as src_conn, closing(_dwh_conn()) as dwh_conn:
        with dwh_conn:
            with dwh_conn.cursor() as dwh_cur:
                dwh_cur.execute(WATERMARK_SELECT_SQL, (PIPELINE_NAME,))
                row = dwh_cur.fetchone()
                watermark = row[0] if row else EPOCH
                since = watermark - LOOKBACK

                # Named cursor = server-side cursor agar hemat RAM.
                with src_conn.cursor(name="tx_incremental_cursor") as src_cur:
                    src_cur.itersize = BATCH_SIZE
                    src_cur.execute(SOURCE_SQL, (since,))

                    while True:
                        records = src_cur.fetchmany(BATCH_SIZE)
                        if not records:
                            break

                        upsert_rows = [(*r, run_id) for r in records]
                        soft_deleted_rows = [
                            (
                                r[0],
                                r[9],
                                run_id,
                                (
                                    "Detected is_deleted=TRUE in incremental sync"
                                    if r[9] is not None
                                    else "Detected is_deleted=TRUE (deleted_at is NULL in source)"
                                ),
                            )
                            for r in records
                            if r[6] is True
                        ]

                        execute_values(dwh_cur, UPSERT_SQL, upsert_rows)
                        if soft_deleted_rows:
                            execute_values(dwh_cur, AUDIT_SQL, soft_deleted_rows)

                        batch_max = max(r[8] for r in records)
                        if max_updated_at is None or batch_max > max_updated_at:
                            max_updated_at = batch_max

                        total_rows += len(records)
                        total_soft_deletes += len(soft_deleted_rows)

                if max_updated_at is not None:
                    dwh_cur.execute(
                        WATERMARK_UPDATE_SQL, (max_updated_at, PIPELINE_NAME)
                    )

    if total_rows == 0:
        print(
            f"[{run_id}] Tidak ada data baru/berubah sejak {since} "
            f"(watermark={watermark}, lookback={LOOKBACK})."
        )
        return

    print(
        f"[{run_id}] Synced {total_rows} rows, "
        f"soft_deletes_seen={total_soft_deletes}, "
        f"new_watermark={max_updated_at}."
    )


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="retail_transactions_etl",
    default_args=default_args,
    description="Hourly incremental retail transactions ETL with soft delete audit",
    schedule="@hourly",
    start_date=datetime(2026, 12, 19, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["lion-parcel", "etl", "postgres"],
) as dag:
    PythonOperator(
        task_id="sync_retail_transactions",
        python_callable=run_incremental_etl,
    )