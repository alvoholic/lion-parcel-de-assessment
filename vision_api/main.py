import base64
import json
import os
from typing import Optional

import cv2
import numpy as np
from fastapi import FastAPI, File, HTTPException, UploadFile
from openai import OpenAI
from pydantic import BaseModel

app = FastAPI(title="Lion Parcel Blur Detection API", version="1.1.0")

# Threshold Laplacian variance: di bawah nilai ini dianggap blur.
# Bisa diubah lewat env tanpa edit kode.
BLUR_THRESHOLD = float(os.getenv("BLUR_THRESHOLD", "100"))

# Gambar dinormalisasi ke sisi terpanjang ini sebelum dihitung, karena nilai
# Laplacian bergantung pada resolusi (gambar besar cenderung terlihat lebih tajam).
ANALYSIS_MAX_SIDE = int(os.getenv("ANALYSIS_MAX_SIDE", "1280"))

# Gambar yang dikirim ke OpenAI diperkecil agar hemat token dan cepat.
VISION_MAX_SIDE = int(os.getenv("VISION_MAX_SIDE", "1024"))

OPENAI_TIMEOUT_SECONDS = float(os.getenv("OPENAI_TIMEOUT_SECONDS", "30"))
MAX_UPLOAD_BYTES = int(os.getenv("MAX_UPLOAD_BYTES", str(10 * 1024 * 1024)))


class BlurAnalysisResponse(BaseModel):
    filename: str
    width: int
    height: int
    laplacian_variance: float
    opencv_is_blurry: bool
    vision_is_blurry: Optional[bool] = None
    vision_blur_reason: Optional[str] = None
    vision_error: Optional[str] = None
    needs_review: bool = False
    final_status: str


def _resize_max_side(img: np.ndarray, max_side: int) -> np.ndarray:
    """Perkecil gambar jika sisi terpanjangnya melebihi max_side (tidak pernah memperbesar)."""
    h, w = img.shape[:2]
    scale = max_side / max(h, w)
    if scale >= 1:
        return img
    return cv2.resize(img, None, fx=scale, fy=scale, interpolation=cv2.INTER_AREA)


def _ask_vision_model(img: np.ndarray, model_name: str, api_key: str):
    """Mengembalikan (is_blurry: bool, reason: str). Raise exception jika gagal."""
    small = _resize_max_side(img, VISION_MAX_SIDE)
    ok, buf = cv2.imencode(".jpg", small, [int(cv2.IMWRITE_JPEG_QUALITY), 90])
    if not ok:
        raise RuntimeError("Gagal meng-encode gambar untuk vision model")
    b64 = base64.b64encode(buf.tobytes()).decode("utf-8")

    client = OpenAI(api_key=api_key, timeout=OPENAI_TIMEOUT_SECONDS, max_retries=1)
    resp = client.chat.completions.create(
        model=model_name,
        response_format={"type": "json_object"},
        messages=[
            {
                "role": "system",
                "content": (
                    "You are an image quality inspector. "
                    'Reply strictly with JSON: {"is_blurry": boolean, "reason": string}.'
                ),
            },
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": (
                            "Evaluate whether this photo is blurry "
                            "(motion blur, out of focus, heavy haze)."
                        ),
                    },
                    {
                        "type": "image_url",
                        "image_url": {"url": f"data:image/jpeg;base64,{b64}"},
                    },
                ],
            },
        ],
        temperature=0,
    )
    parsed = json.loads(resp.choices[0].message.content or "{}")

    # Validasi ketat: bool("false") == True di Python, jadi harus bertipe bool asli.
    raw = parsed.get("is_blurry")
    if not isinstance(raw, bool):
        raise ValueError(f"Nilai is_blurry tidak valid dari model: {raw!r}")
    return raw, str(parsed.get("reason", ""))


def analyze_bytes(image_bytes: bytes, filename: str) -> BlurAnalysisResponse:
    arr = np.frombuffer(image_bytes, np.uint8)
    img = cv2.imdecode(arr, cv2.IMREAD_COLOR)
    if img is None:
        raise HTTPException(status_code=400, detail=f"File gambar tidak valid: {filename}")

    # width/height dilaporkan dari gambar ASLI.
    height, width = img.shape[:2]

    # Laplacian dihitung dari versi yang sudah dinormalisasi resolusinya.
    gray = cv2.cvtColor(_resize_max_side(img, ANALYSIS_MAX_SIDE), cv2.COLOR_BGR2GRAY)
    lap_var = float(cv2.Laplacian(gray, cv2.CV_64F).var())
    opencv_blurry = lap_var < BLUR_THRESHOLD

    vision_blurry: Optional[bool] = None
    vision_reason: Optional[str] = None
    vision_error: Optional[str] = None

    api_key = os.getenv("OPENAI_API_KEY", "").strip()
    model_name = os.getenv("OPENAI_VISION_MODEL", "gpt-4o-mini")
    if api_key:
        try:
            vision_blurry, vision_reason = _ask_vision_model(img, model_name, api_key)
        except Exception as exc:
            # Error disimpan terpisah dari alasan; hasil akhir fallback ke OpenCV.
            vision_error = f"{type(exc).__name__}: {exc}"

    # Prioritas: vision model jika berhasil, selain itu OpenCV.
    # needs_review=True jika kedua metode tidak sepakat, supaya bisa dicek manual.
    if vision_blurry is None:
        final_blurry = opencv_blurry
        needs_review = False
    else:
        final_blurry = vision_blurry
        needs_review = vision_blurry != opencv_blurry

    return BlurAnalysisResponse(
        filename=filename,
        width=width,
        height=height,
        laplacian_variance=round(lap_var, 2),
        opencv_is_blurry=opencv_blurry,
        vision_is_blurry=vision_blurry,
        vision_blur_reason=vision_reason,
        vision_error=vision_error,
        needs_review=needs_review,
        final_status="BLUR" if final_blurry else "SHARP",
    )


@app.get("/health")
def health():
    return {"status": "ok"}


# Memakai "def" (bukan "async def") agar FastAPI menjalankannya di threadpool,
# karena OpenCV dan request OpenAI bersifat blocking dan akan menahan event loop.
@app.post("/detect-blur", response_model=BlurAnalysisResponse)
def detect_blur(file: UploadFile = File(...)):
    content = file.file.read(MAX_UPLOAD_BYTES + 1)
    if len(content) > MAX_UPLOAD_BYTES:
        raise HTTPException(
            status_code=413,
            detail=f"Ukuran file melebihi batas {MAX_UPLOAD_BYTES // (1024 * 1024)} MB",
        )
    if not content:
        raise HTTPException(status_code=400, detail="File kosong")
    return analyze_bytes(content, file.filename or "uploaded.jpg")