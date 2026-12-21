# Lion Parcel — Data Engineer Technical Assessment

Implementasi end-to-end untuk dua bagian *technical assessment*:
1. **Number 1 — ETL / ELT Incremental Transaksi Ritel:** Apache Airflow + PostgreSQL 16 dengan *watermark*, *upsert* (`ON CONFLICT`), dan pencatatan audit *soft delete*.
2. **Number 2 — Layanan Deteksi Blur & Analisis Gambar:** FastAPI (`vision-api`) dengan deteksi blur lokal **OpenCV** (`laplacian_variance`) dan verifikasi **OpenAI Vision API**, dilengkapi skrip *batch* untuk menghasilkan ringkasan CSV.

Seluruh kode (Nomor 1 dan Nomor 2) sudah di-dockerize, menggunakan *volume mount* ke disk lokal (`D:\lion-parcel-de-assessment`) untuk persistensi data/output, dan dipublikasikan di `https://github.com/alvoholic/lion-parcel-de-assessment.git`.

---

## Arsitektur, Port & Volume Persistence

| Service | Container / Compose Service | Port Host | Volume Mount (Persistensi Lokal) | Deskripsi |
| :--- | :--- | :--- | :--- | :--- |
| PostgreSQL Source | `lp_postgres_source` (`postgres-source`) | `5433` | `pg_source_data` + `./sql/source_init.sql:ro` | Database transaksi sumber (`public.transactions`) |
| PostgreSQL DWH | `lp_postgres_dwh` (`postgres-dwh`) | `5434` | `pg_dwh_data` + `./sql/dwh_init.sql:ro` | Data warehouse (`dw`) & audit log (`audit`) |
| PostgreSQL Airflow | `lp_postgres_airflow` (`postgres-airflow`) | internal | `pg_airflow_data` | Metadata database Apache Airflow |
| Airflow Init | `lp_airflow_init` (`airflow-init`) | internal | `./airflow/dags`, `./airflow/logs` | Inisialisasi metadata DB & akun `admin` |
| Airflow Webserver | `lp_airflow_webserver` (`airflow-webserver`) | `8080` | `./airflow/dags`, `./airflow/logs` | UI Airflow untuk mengelola & memicu DAG |
| Airflow Scheduler | `lp_airflow_scheduler` (`airflow-scheduler`) | internal | `./airflow/dags`, `./airflow/logs` | Penjadwalan & eksekusi DAG `retail_transactions_etl` |
| Vision API (FastAPI) | `lp_vision_api` (`vision-api`) | `8000` | `./data:/app/data` | Endpoint `/health`, `/detect-blur`, dan `batch_summary.py` |

> Hasil evaluasi gambar (`data/image_dataset_summary.csv`) tidak dimuat ke tabel transaksi PostgreSQL DWH; kedua track berjalan terpisah di dalam satu stack.

---

## Struktur Repository

- `airflow/dags/retail_transactions_etl.py` — DAG ETL incremental, *upsert* (`ON CONFLICT`), watermark (`dw.etl_watermark`), dan *soft delete audit*
- `sql/source_init.sql` — Inisialisasi skema & tabel sumber (`public.transactions`)
- `sql/dwh_init.sql` — Inisialisasi skema & tabel DWH (`dw`) serta `audit.soft_delete_log`
- `etl/generate_dummy_data.py` — Generator data dummy transaksi ritel
- `vision_api/main.py` — Layanan FastAPI (`GET /health`, `POST /detect-blur`)
- `vision_api/batch_summary.py` — Skrip evaluasi massal seluruh gambar di `data/images/` ke CSV
- `vision_api/Dockerfile` & `vision_api/requirements.txt` — Dockerfile & dependensi untuk Nomor 2
- `data/image_dataset_summary.csv` & `data/images/` — Ringkasan evaluasi 11 sampel gambar (`Gambar1.jpg`–`Gambar11.jpg`)
- `docker-compose.yml` — Orkestrasi seluruh layanan (Nomor 1 + Nomor 2)

---

## Prasyarat & Konfigurasi Environment

```powershell
cd D:\lion-parcel-de-assessment
Copy-Item .env.example .env
```

# Isi variabel berikut di .env (jangan pernah di-commit ke Git):
# - AIRFLOW__CORE__FERNET_KEY
# - AIRFLOW__WEBSERVER__SECRET_KEY
# - OPENAI_API_KEY

---

## Cara Build & Menjalankan Docker Container

### Opsi A — Direkomendasikan: Orkestrasi Penuh (Nomor 1 + Nomor 2) via Docker Compose

```powershell
docker compose up -d --build
docker compose ps
docker compose config --services
```

Layanan yang aktif:
- Airflow UI: `http://localhost:8080` (user: `admin`)
- Vision API Health: `http://localhost:8000/health`
- Vision API Docs: `http://localhost:8000/docs`

### Opsi B — Build & Run Container Secara Manual (Dengan Volume Mount ke Disk Lokal)

#### 1. Container Nomor 2 (`vision-api` / FastAPI + OpenCV + Batch Summary)
Build image dari `vision_api/Dockerfile`:
```powershell
docker build -t lp-vision-api:latest .\vision_api
```

Jalankan container dengan volume mount ke `D:\lion-parcel-de-assessment\data` agar hasil CSV tersimpan persisten di disk lokal:
```powershell
docker run -d --name lp_vision_api_manual `
  -p 8000:8000 `
  --env-file .env `
  -v "D:\lion-parcel-de-assessment\data:/app/data" `
  lp-vision-api:latest
```

Jalankan skrip batch di dalam container:
```powershell
docker exec lp_vision_api_manual python batch_summary.py
```

#### 2. Container Nomor 1 (ETL / Airflow — Referensi Image & Volume)
Jika menjalankan secara terpisah di luar Compose, pastikan PostgreSQL (`source`, `dwh`, `airflow`) berada pada jaringan Docker yang sama, lalu mount folder kode ke disk lokal:
```powershell
docker run --rm `
  --env-file .env `
  -v "D:\lion-parcel-de-assessment\airflow\dags:/opt/airflow/dags" `
  -v "D:\lion-parcel-de-assessment\airflow\logs:/opt/airflow/logs" `
  apache/airflow:2.10.3-python3.11 `
  airflow --help
```
*(Untuk operasional penuh scheduler, webserver, dan database PostgreSQL, gunakan `docker compose up -d` agar dependensi jaringan dan `lp_airflow_init` terkelola otomatis.)*

---

## Panduan Eksekusi & Verifikasi Program

### Program 1 — ETL Transaksi (`retail_transactions_etl`)
- Aktifkan & picu DAG:
  ```powershell
  docker compose exec airflow-webserver airflow dags unpause retail_transactions_etl
  docker compose exec airflow-webserver airflow dags trigger retail_transactions_etl
  ```
- Query verifikasi Source (`localhost:5433`):
  ```sql
  SELECT COUNT(*) AS total_rows,
         COUNT(*) FILTER (WHERE deleted_at IS NOT NULL) AS soft_deleted_rows
  FROM public.transactions;
  ```
- Query verifikasi DWH (`localhost:5434`):
  ```sql
  SELECT * FROM dw.etl_watermark;
  SELECT COUNT(*) AS total_audit_deleted FROM audit.soft_delete_log;
  ```
- Verifikasi langsung via docker compose exec (tanpa perlu install psql di host):
  - Source (`retail_source`):
    ```powershell
    docker compose exec postgres-source psql -U de_user -d retail_source -c "SELECT COUNT(*) AS total_rows, COUNT(*) FILTER (WHERE deleted_at IS NOT NULL) AS soft_deleted_rows FROM public.transactions;"
    ```
  - DWH (`retail_dwh`):
    ```powershell
    docker compose exec postgres-dwh psql -U dwh_user -d retail_dwh -c "SELECT * FROM dw.etl_watermark; SELECT COUNT(*) AS total_audit_deleted FROM audit.soft_delete_log;"
    ```
- Tampilkan isi tabel langsung di terminal:
  ```powershell
  # Source (public.transactions)
  docker exec -it lp_postgres_source psql -U de_user -d retail_source -P pager=off -c "SELECT * FROM public.transactions LIMIT 20;"

  # DWH (dw.dim_fact_transactions)
  docker exec -it lp_postgres_dwh psql -U dwh_user -d retail_dwh -P pager=off -c "SELECT * FROM dw.dim_fact_transactions LIMIT 20;"

  # Audit soft delete (audit.soft_delete_log)
  docker exec -it lp_postgres_dwh psql -U dwh_user -d retail_dwh -P pager=off -c "SELECT * FROM audit.soft_delete_log ORDER BY 1 DESC LIMIT 20;"

  # Watermark ETL (dw.etl_watermark)
  docker exec -it lp_postgres_dwh psql -U dwh_user -d retail_dwh -P pager=off -c "SELECT * FROM dw.etl_watermark;"
  ```

### Program 2 — Vision API & Batch Summary (`vision-api`)
- Contoh request `POST /detect-blur`:
  ```bash
  curl -X POST "http://localhost:8000/detect-blur" \
    -F "file=@data/images/Gambar11.jpg"
  ```
- Regenerasi batch CSV (tutup Excel/editor yang mengunci file terlebih dahulu):
  ```powershell
  docker compose exec vision-api python batch_summary.py
  ```
- Kolom utama `data/image_dataset_summary.csv`: `filename`, `width`, `height`, `laplacian_variance`, `opencv_is_blurry`, `vision_is_blurry`, `vision_blur_reason`, `vision_error`, `needs_review`, `final_status`.
- Hasil evaluasi terakhir (11 gambar): `9 BLUR`, `2 SHARP`, `7` perlu review manual (sebelumnya fallback OpenCV saja: `9 SHARP`, `2 BLUR`).
- Graceful fallback: jika kredensial OpenAI invalid (`401`) atau kuota habis (`429`), endpoint tetap mengembalikan `HTTP 200 OK` berbasis OpenCV dan mencatat alasan di `vision_error`.
- Catatan spesifikasi soal: pada PDF Nomor 2 diminta deskripsi teks gambar untuk hasil tidak buram; implementasi saat ini memfokuskan OpenAI Vision untuk verifikasi blur + alasan (`vision_blur_reason`).

---

## Troubleshooting, Keamanan & Cleanup

- **Perubahan `.env`:** `docker compose up -d --force-recreate vision-api airflow-webserver airflow-scheduler`
- **`PermissionError` saat menulis CSV di Windows/WSL2:** tutup Excel/Notepad++ yang membuka `data/image_dataset_summary.csv` lalu jalankan ulang `batch_summary.py`.
- **Cek kebocoran key sebelum push:** `Select-String -Path .\data\image_dataset_summary.csv -Pattern "sk-"`
- **Stop layanan (pertahankan volume):** `docker compose down`