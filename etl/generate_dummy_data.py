import os
import random
from datetime import datetime, timezone
import psycopg2


def get_conn():
    return psycopg2.connect(
        host=os.getenv("SOURCE_DB_HOST", "localhost"),
        port=int(os.getenv("SOURCE_DB_PORT", "5433")),
        dbname=os.getenv("SOURCE_DB_NAME", "retail_source"),
        user=os.getenv("SOURCE_DB_USER", "de_user"),
        password=os.getenv("SOURCE_DB_PASSWORD", "de_password"),
    )


def seed_and_mutate(batch_size: int = 10, mutate_existing: bool = True):
    now = datetime.now(timezone.utc)
    conn = get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                for i in range(batch_size):
                    tx_id = f"TRX-{now.strftime('%Y%m%d%H%M%S')}-{random.randint(1000, 9999)}-{i}"
                    cur.execute(
                        """
                        INSERT INTO transactions (
                            transaction_id, customer_id, outlet_code, amount,
                            currency, status, is_deleted, created_at, updated_at
                        )
                        VALUES (%s, %s, %s, %s, 'IDR', 'COMPLETED', FALSE, %s, %s)
                        ON CONFLICT (transaction_id) DO NOTHING;
                        """,
                        (
                            tx_id,
                            f"CUST-{random.randint(1, 50):03d}",
                            random.choice(["JKT-01", "BKS-02", "TGR-03", "DPK-04"]),
                            round(random.uniform(25000, 750000), 2),
                            now,
                            now,
                        ),
                    )

                if mutate_existing:
                    cur.execute(
                        """
                        UPDATE transactions
                        SET amount = amount + 5000,
                            updated_at = %s
                        WHERE transaction_id = (
                            SELECT transaction_id FROM transactions
                            WHERE is_deleted = FALSE
                            ORDER BY updated_at ASC
                            LIMIT 1
                        );
                        """,
                        (now,),
                    )

                    cur.execute(
                        """
                        UPDATE transactions
                        SET is_deleted = TRUE,
                            status = 'VOID',
                            deleted_at = %s,
                            updated_at = %s
                        WHERE transaction_id = (
                            SELECT transaction_id FROM transactions
                            WHERE is_deleted = FALSE
                            ORDER BY created_at ASC
                            LIMIT 1
                        );
                        """,
                        (now, now),
                    )
        print(f"Batch selesai ({batch_size} transaksi baru, mutate={mutate_existing}).")
    finally:
        conn.close()


if __name__ == "__main__":
    seed_and_mutate(batch_size=10, mutate_existing=True)