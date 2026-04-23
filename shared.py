# shared.py
"""
🔗 Общий модуль: передача кадров через файл (stateless чтение)
"""

import os, json, base64, time, logging, tempfile
from pathlib import Path
from io import BytesIO
from PIL import Image

logger = logging.getLogger("shared")
if not logger.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter('%(asctime)s [%(levelname)s] %(message)s'))
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)

CAMERAS = ["cam_1", "cam_2", "cam_3"]
FRAME_FILES = {cam: Path(tempfile.gettempdir()) / f"dashboard_{cam}.json" for cam in CAMERAS}

def send_frame_to_dashboard(camera_id, frame_id, image_pil, detections, processing_time_ms):
    """Сохраняет кадр + детекции для конкретной камеры"""
    frame_file = FRAME_FILES.get(camera_id)
    if not frame_file: 
        return False
    
    try:
        # Ресайз для быстрой передачи
        if image_pil.width > 640:
            ratio = 640 / image_pil.width
            image_pil = image_pil.resize((640, int(image_pil.height * ratio)), Image.Resampling.LANCZOS)
        
        # Base64
        buf = BytesIO()
        image_pil.save(buf, format="JPEG", quality=75)
        img_b64 = base64.b64encode(buf.getvalue()).decode('utf-8')
        
        # Считаем детекции по классам
        class_counts = {}
        for det in detections:
            cls = det.get("class", "unknown")
            class_counts[cls] = class_counts.get(cls, 0) + 1
        
        data = {
            "camera_id": camera_id,
            "frame_id": frame_id,
            "timestamp": time.time(),
            "image": img_b64,
            "detections": detections,
            "class_counts": class_counts,
            "processing_time_ms": processing_time_ms,
            "size": image_pil.size
        }
        
        # Атомарная запись
        temp_file = frame_file.with_suffix('.tmp')
        with open(temp_file, 'w', encoding='utf-8') as f:
            json.dump(data, f)
        temp_file.replace(frame_file)
        
        return True
    except Exception as e:
        logger.error(f"❌ [SHARED] Ошибка: {e}")
        return False

def get_latest_frame(camera_id):
    """
    Читает последний кадр для камеры.
    🔹 ИСПРАВЛЕНО: теперь только читает, НЕ помечает как "прочитанное".
    Все компоненты дашборда могут брать данные независимо.
    """
    frame_file = FRAME_FILES.get(camera_id)
    if not frame_file or not frame_file.exists():
        return None
    try:
        with open(frame_file, 'r', encoding='utf-8') as f:
            return json.load(f)
    except (json.JSONDecodeError, PermissionError):
        return None

def cleanup():
    """Очистка временных файлов"""
    for f in FRAME_FILES.values():
        try:
            if f.exists(): f.unlink()
        except: 
            pass