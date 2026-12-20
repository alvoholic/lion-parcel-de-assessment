# Lion Parcel — Data Engineer Technical Assessment

Implementasi end-to-end pipeline ETL incremental (Apache Airflow + PostgreSQL 16) dengan pencatatan audit *soft delete*, serta layanan deteksi blur gambar berbasis OpenCV dan OpenAI Vision API.

## Arsitektur & Port Mapping

| Service | Container | Port Host | Deskripsi |
| --- | --- | --- | --- |
| PostgreSQL Source | `lp_postgres_source` | `5433` | Database transaksi sumber (`retail_source`) |
| PostgreSQL DWH | `lp_postgres_dwh` | `5434` | Data warehouse (`dw`) & audit log (`audit`) |
| PostgreSQL Airflow | `lp_postgres_airflow` | internal | Metadata database Airflow |
| Airflow Standalone | `lp_airflow_standalone` | `8080` | Scheduler & Webserver DAG `retail_transactions_etl` |
| Vision API (FastAPI) | `lp_vision_api` | `8000` | Endpoint `/detect-blur` & batch summary |

## Cara Menjalankan

1. **Siapkan environment variable**
   Salin `.env.example` menjadi `.env`, lalu isi `AIRFLOW__CORE__FERNET_KEY`, `AIRFLOW__WEBSERVER__SECRET_KEY`, dan `OPENAI_API_KEY`.

2. **Jalankan seluruh stack Docker**
   ```bash
   docker compose up -d --build