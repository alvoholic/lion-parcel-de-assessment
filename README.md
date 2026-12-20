# Lion Parcel — Data Engineer Technical Assessment

Implementasi end-to-end pipeline ETL incremental (**Apache Airflow + PostgreSQL 16**) dengan pencatatan audit *soft delete*, serta layanan deteksi blur gambar berbasis **OpenCV** dan **OpenAI Vision API**.

## Arsitektur & Port Mapping

| Service | Container | Port Host | Deskripsi |
| :--- | :--- | :--- | :--- |
| PostgreSQL Source | `lp_postgres_source` | `5433` | Database transaksi sumber (`retail_source`) |
| PostgreSQL DWH | `lp_postgres_dwh` | `5434` | Data warehouse (`dw`) & audit log (`audit`) |
| PostgreSQL Airflow | `lp_postgres_airflow` | internal | Metadata database Airflow |
| Airflow Standalone | `lp_airflow_standalone` | `8080` | Scheduler & Webserver DAG `retail_transactions_etl` |
| Vision API (FastAPI) | `lp_vision_api` | `8000` | Endpoint `/detect-blur` & batch summary |

## Struktur Repository

- `airflow/dags/retail_transactions_etl.py` — DAG ETL incremental, *upsert* (`ON CONFLICT`), watermark, dan *soft delete audit*
- `sql/source_init.sql` & `sql/dwh_init.sql` — Inisialisasi skema dan tabel sumber, DWH, serta `audit.soft_delete_log`
- `etl/generate_dummy_data.py` — Generator data dummy transaksi ritel
- `vision_api/` — FastAPI service (`main.py`, `batch_summary.py`, `Dockerfile`, `requirements.txt`)
- `data/image_dataset_summary.csv` & `data/images/` — Ringkasan hasil evaluasi gambar (11 sampel)
- `docker-compose.yml` — Orkestrasi seluruh layanan

## Cara Menjalankan

1. **Siapkan environment variable**  
   Salin `.env.example` menjadi `.env`, lalu isi `AIRFLOW__CORE__FERNET_KEY`, `AIRFLOW__WEBSERVER__SECRET_KEY`, dan `OPENAI_API_KEY`.
   ```powershell
   Copy-Item .env.example .env