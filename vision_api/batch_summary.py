import csv
import os
import re
import sys
from collections import Counter
from pathlib import Path

from main import BlurAnalysisResponse, analyze_bytes

IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png"}

# Kolom CSV diambil otomatis dari model response, jadi selalu sinkron dengan main.py
# (tidak perlu update manual setiap ada field baru).
FIELDNAMES = list(BlurAnalysisResponse.model_fields.keys())


def natural_key(path: Path):
    """Urutan alami: Gambar1, Gambar2, ..., Gambar9, Gambar10, Gambar11."""
    return [int(t) if t.isdigit() else t.lower() for t in re.split(r"(\d+)", path.name)]


def error_row(path: Path, exc: Exception) -> dict:
    """Baris untuk gambar yang gagal diproses. Nilai analisis dikosongkan (None),
    bukan diisi angka palsu, supaya tidak dikira hasil pengukuran sungguhan."""
    row = dict.fromkeys(FIELDNAMES)
    detail = getattr(exc, "detail", None) or str(exc) or type(exc).__name__
    row.update(
        filename=path.name,
        vision_error=f"ERROR: {detail}",
        needs_review=True,
        final_status="ERROR",
    )
    return row


def main():
    input_dir = Path(os.getenv("IMAGE_DIR", "/app/data/images"))
    output_csv = Path(os.getenv("OUTPUT_CSV", "/app/data/image_dataset_summary.csv"))
    # 0 = proses semua gambar. Set MAX_IMAGES=10 untuk membatasi 10 gambar pertama.
    max_images = int(os.getenv("MAX_IMAGES", "0"))

    if not input_dir.is_dir():
        sys.exit(f"Folder gambar tidak ditemukan: {input_dir}")

    files = sorted(
        (p for p in input_dir.iterdir() if p.is_file() and p.suffix.lower() in IMAGE_EXTENSIONS),
        key=natural_key,
    )
    if max_images > 0:
        files = files[:max_images]

    if not files:
        sys.exit(f"Tidak ada gambar (.jpg/.jpeg/.png) di {input_dir}")

    rows = []
    for path in files:
        try:
            res = analyze_bytes(path.read_bytes(), path.name)
            rows.append(res.model_dump())
        except Exception as exc:
            rows.append(error_row(path, exc))

    output_csv.parent.mkdir(parents=True, exist_ok=True)
    with output_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
        writer.writeheader()
        writer.writerows(rows)

    status_count = Counter(r["final_status"] for r in rows)
    review_count = sum(1 for r in rows if r.get("needs_review"))
    print(f"CSV tersimpan di {output_csv} ({len(rows)} baris).")
    print(f"Ringkasan: {dict(status_count)} | perlu review manual: {review_count}")


if __name__ == "__main__":
    main()