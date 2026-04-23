#!/usr/bin/env python3
"""
Spark Streaming Consumer: Kafka → Preprocess → YOLO → HDFS
Полный пайплайн обработки видеопотоков.
С отправкой метрик в PostgreSQL каждые 5 секунд.
ИСПРАВЛЕННАЯ ВЕРСИЯ: общий счётчик + авто-завершение
"""

from shared import send_frame_to_dashboard

# ========== ИМПОРТЫ ==========
import cv2
import base64
import json
import time
import os
import sys
import requests
import urllib.parse
import numpy as np
import math
import re
import tempfile
from kafka import KafkaConsumer
from ultralytics import YOLO
from datetime import datetime
import psycopg2

# ========== НАСТРОЙКИ ==========
KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]
KAFKA_TOPICS = ["cam_1", "cam_2", "cam_3"]

WEBHDFS_URL = "http://localhost:9870/webhdfs/v1"
HDFS_USER = "root"
HDFS_OUTPUT_DETECTIONS = "/results/spark_detections"
HDFS_OUTPUT_VISUAL = "/results/spark_visualized"

FISHEYE_K1 = -0.20
FISHEYE_K2 = 0.10
ROTATION_ANGLE = 0
TEXT_MASK_PATH = "mask_text.png"
ROI_MASKS_CONFIG = {"cam_1": "mask_cam_1.png", "cam_2": "mask_cam_2.png", "cam_3": "mask_cam_3.png"}

YOLO_MODELS = {
    "cam_1": "model_cam_1.pt",
    "cam_2": "model_cam_2.pt",
    "cam_3": "model_cam_3.pt"
}

CLASS_NAMES = {0: "freeze-up", 1: "navigation channel"}
INTERESTING_CLASSES = {0: "freeze-up", 1: "navigation channel"}
CLASS_COLORS = {0: (184, 90, 34), 1: (245, 214, 80)}

MAX_MESSAGES = 300
METRICS_INTERVAL = 5  # 🔹 Отправка метрик каждые 5 секунд
# =============================================

# ========== УТИЛИТЫ HDFS ==========
def hdfs_upload(local_path, hdfs_path, overwrite=True):
    url = WEBHDFS_URL + urllib.parse.quote(hdfs_path)
    params = {
        "op": "CREATE",
        "user.name": HDFS_USER,
        "overwrite": str(overwrite).lower(),
        "createparent": "true"
    }
    try:
        response = requests.put(url, params=params, allow_redirects=False, timeout=10)
        if response.status_code == 307:
            redirect_url = response.headers['Location']
            with open(local_path, 'rb') as f:
                response = requests.put(
                    redirect_url,
                    data=f,
                    headers={'content-type': 'application/octet-stream'},
                    timeout=30
                )
            if response.status_code in [200, 201]:
                return True
            else:
                sys.stderr.write(f"WARN: Upload failed {hdfs_path}: {response.status_code}\n")
                return False
        return False
    except requests.exceptions.Timeout:
        sys.stderr.write(f"WARN: Upload timeout {hdfs_path}\n")
        return False
    except requests.exceptions.ConnectionError:
        sys.stderr.write(f"WARN: Connection error {hdfs_path}\n")
        return False
    except Exception as e:
        sys.stderr.write(f"WARN: Upload error {hdfs_path}: {e}\n")
        return False

def hdfs_upload_json(data, hdfs_path):
    with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
        temp_path = f.name
    result = hdfs_upload(temp_path, hdfs_path)
    os.unlink(temp_path)
    return result

# ========== ПРЕДОБРАБОТКА ==========
def load_mask_grayscale(mask_path, target_shape):
    try:
        if not os.path.exists(mask_path):
            return None
        mask = cv2.imread(mask_path, cv2.IMREAD_GRAYSCALE)
        if mask is None or not isinstance(mask, np.ndarray):
            return None
        if len(mask.shape) == 3:
            mask = mask[:, :, 0]
        if len(mask.shape) != 2:
            return None
        target_h, target_w = target_shape[0], target_shape[1]
        if mask.shape[0] != target_h or mask.shape[1] != target_w:
            mask = cv2.resize(mask, (target_w, target_h))
        return mask.astype(float) / 255.0
    except:
        return None

def preprocess_frame(image, camera_id):
    h, w = image.shape[:2]
    
    angle = ROTATION_ANGLE
    if angle != 0:
        theta = math.radians(angle)
        cos_a, sin_a = abs(math.cos(theta)), abs(math.sin(theta))
        new_w = int(h * sin_a + w * cos_a)
        new_h = int(h * cos_a + w * sin_a)
        M = cv2.getRotationMatrix2D((w/2, h/2), angle, 1.0)
        M[0,2] += (new_w - w)/2
        M[1,2] += (new_h - h)/2
        image = cv2.warpAffine(image, M, (new_w, new_h), borderMode=cv2.BORDER_REPLICATE, borderValue=(255,255,255))
        h, w = image.shape[:2]
    
    try:
        fx, fy = w, h * 1.3
        K = np.array([[fx, 0, w/2], [0, fy, h/2], [0, 0, 1]], dtype=np.float64)
        D = np.array([FISHEYE_K1, FISHEYE_K2, 0, 0], dtype=np.float64)
        new_K = cv2.fisheye.estimateNewCameraMatrixForUndistortRectify(K, D, (w, h), np.eye(3), balance=0.4)
        map1, map2 = cv2.fisheye.initUndistortRectifyMap(K, D, np.eye(3), new_K, (w, h), cv2.CV_16SC2)
        image = cv2.remap(image, map1, map2, interpolation=cv2.INTER_LINEAR, borderMode=cv2.BORDER_REPLICATE)
    except:
        pass
    
    text_mask = load_mask_grayscale(TEXT_MASK_PATH, image.shape)
    if text_mask is not None:
        if len(image.shape) == 4:
            image = cv2.cvtColor(image, cv2.COLOR_BGRA2BGR)
        image = cv2.inpaint(image, (text_mask * 255).astype(np.uint8), inpaintRadius=3, flags=cv2.INPAINT_TELEA)
    
    roi_mask_path = ROI_MASKS_CONFIG.get(camera_id, ROI_MASKS_CONFIG["cam_1"])
    roi_mask = load_mask_grayscale(roi_mask_path, image.shape)
    if roi_mask is not None:
        try:
            img_float = image.astype(float) / 255.0
            masked_rgb = (img_float * roi_mask[..., None] * 255).astype(np.uint8)
            alpha = (roi_mask * 255).astype(np.uint8)
            image = cv2.merge([masked_rgb[:,:,0], masked_rgb[:,:,1], masked_rgb[:,:,2], alpha])
            return image, 'png'
        except:
            pass
    return image, 'jpg'

# ========== ВИЗУАЛИЗАЦИЯ ==========
def visualize_detections(image, results, output_path):
    img = image.copy()
    h, w = img.shape[:2]
    mask_overlay = np.zeros((h, w, 3), dtype=np.uint8)
    
    if results.masks is None:
        for box in results.boxes:
            x1, y1, x2, y2 = [int(x) for x in box.xyxy[0].tolist()]
            conf = float(box.conf[0])
            cls = int(box.cls[0])
            label = CLASS_NAMES.get(cls, f"class_{cls}")
            color = (0, 255, 0) if cls == 0 else (255, 0, 0)
            cv2.rectangle(img, (x1, y1), (x2, y2), color, 2)
            cv2.putText(img, f"{label} {conf:.2f}", (x1, y1 - 10), cv2.FONT_HERSHEY_SIMPLEX, 0.5, color, 2)
        cv2.imwrite(output_path, img)
        return
    
    for i, mask in enumerate(results.masks):
        mask_data = mask.data[0].cpu().numpy() if hasattr(mask.data, 'cpu') else mask.data[0]
        binary_mask = (mask_data > 0.5).astype(np.uint8)
        binary_mask = cv2.resize(binary_mask, (w, h), interpolation=cv2.INTER_NEAREST)
        contours, _ = cv2.findContours(binary_mask, cv2.RETR_EXTERNAL, cv2.CHAIN_APPROX_SIMPLE)
        if not contours:
            continue
        largest_contour = max(contours, key=cv2.contourArea)
        cls = int(results.boxes.cls[i].item())
        conf = float(results.boxes.conf[i].item())
        label = CLASS_NAMES.get(cls, f"class_{cls}")
        color = CLASS_COLORS.get(cls, (255, 255, 255))
        cv2.fillPoly(mask_overlay, [largest_contour], color)
        cv2.drawContours(img, [largest_contour], -1, color, 2)
        M = cv2.moments(largest_contour)
        if M["m00"] > 0:
            cx, cy = int(M["m10"] / M["m00"]), int(M["m01"] / M["m00"])
            label_text = f"{label} {conf:.2f}"
            (text_w, text_h), _ = cv2.getTextSize(label_text, cv2.FONT_HERSHEY_SIMPLEX, 0.5, 2)
            cv2.rectangle(img, (cx - 5, cy - text_h - 15), (cx + text_w + 5, cy - 5), color, -1)
            cv2.putText(img, label_text, (cx, cy - 10), cv2.FONT_HERSHEY_SIMPLEX, 0.5, (255, 255, 255), 2)
    
    cv2.addWeighted(mask_overlay, 0.3, img, 1.0, 0, img)
    cv2.imwrite(output_path, img)

def get_visualized_image_for_dashboard(image, result):
    """
    Рисует маски на картинке и возвращает её как PIL Image (RGB).
    Использует ту же логику, что и visualize_detections, но без сохранения на диск.
    """
    import cv2
    from PIL import Image
    import numpy as np
    
    img = image.copy()
    h, w = img.shape[:2]
    
    # Если картинка с прозрачностью (4 канала), временно убираем её для рисования
    is_rgba = len(img.shape) == 3 and img.shape[2] == 4
    if is_rgba:
        img_draw = cv2.cvtColor(img, cv2.COLOR_BGRA2BGR)
    else:
        img_draw = img
        
    mask_overlay = np.zeros((h, w, 3), dtype=np.uint8)
    
    # Если масок нет, рисуем просто рамки
    if result.masks is None:
        for box in result.boxes:
            x1, y1, x2, y2 = [int(x) for x in box.xyxy[0].tolist()]
            conf = float(box.conf[0])
            cls = int(box.cls[0])
            label = CLASS_NAMES.get(cls, f"class_{cls}")
            color = CLASS_COLORS.get(cls, (255, 255, 255))
            cv2.rectangle(img_draw, (x1, y1), (x2, y2), color, 2)
            cv2.putText(img_draw, f"{label} {conf:.2f}", (x1, y1 - 10), cv2.FONT_HERSHEY_SIMPLEX, 0.5, color, 2)
    else:
        for i, mask in enumerate(result.masks):
            mask_data = mask.data[0].cpu().numpy() if hasattr(mask.data, 'cpu') else mask.data[0]
            binary_mask = (mask_data > 0.5).astype(np.uint8)
            binary_mask = cv2.resize(binary_mask, (w, h), interpolation=cv2.INTER_NEAREST)
            contours, _ = cv2.findContours(binary_mask, cv2.RETR_EXTERNAL, cv2.CHAIN_APPROX_SIMPLE)
            if not contours: continue
            largest_contour = max(contours, key=cv2.contourArea)
            
            cls = int(result.boxes.cls[i].item())
            conf = float(result.boxes.conf[i].item())
            label = CLASS_NAMES.get(cls, f"class_{cls}")
            color = CLASS_COLORS.get(cls, (255, 255, 255))
            
            cv2.fillPoly(mask_overlay, [largest_contour], color)
            cv2.drawContours(img_draw, [largest_contour], -1, color, 2)
            
            M = cv2.moments(largest_contour)
            if M["m00"] > 0:
                cx, cy = int(M["m10"] / M["m00"]), int(M["m01"] / M["m00"])
                label_text = f"{label} {conf:.2f}"
                (text_w, text_h), _ = cv2.getTextSize(label_text, cv2.FONT_HERSHEY_SIMPLEX, 0.5, 2)
                cv2.rectangle(img_draw, (cx - 5, cy - text_h - 15), (cx + text_w + 5, cy - 5), color, -1)
                cv2.putText(img_draw, label_text, (cx, cy - 10), cv2.FONT_HERSHEY_SIMPLEX, 0.5, (255, 255, 255), 2)
    
    # Накладываем маску
    cv2.addWeighted(mask_overlay, 0.3, img_draw, 1.0, 0, img_draw)
    
    # Конвертируем в RGB для PIL (и убираем альфа-канал если был)
    img_rgb = cv2.cvtColor(img_draw, cv2.COLOR_BGR2RGB)
    return Image.fromarray(img_rgb)

def visualize_frame_for_dashboard(image, detections, class_names, class_colors):
    """
    Рисует детекции на изображении с АВТОМАТИЧЕСКИМ МАСШТАБИРОВАНИЕМ.
    """
    import cv2
    import numpy as np
    from PIL import Image

    # 1. Подготовка изображения
    img = image.copy() if isinstance(image, np.ndarray) else np.array(image)
    if len(img.shape) == 3 and img.shape[2] == 4:
        img = cv2.cvtColor(img, cv2.COLOR_BGRA2BGR)

    h, w = img.shape[:2]
    overlay = img.copy()  # Слой для полупрозрачных масок
    text_items = []

    # 2. 🔍 АВТОПРОВЕРКА РАЗМЕРА (Ваш запрос)
    # Находим максимальную координату среди всех детекций
    max_coord = 0
    for det in detections:
        if 'bbox' in det and det['bbox']:
            max_coord = max(max_coord, det['bbox'][2], det['bbox'][3])
        if 'polygon' in det and det['polygon']:
            for pt in det['polygon']:
                max_coord = max(max_coord, pt[0], pt[1])

    # Если координаты "сжаты" (меньше половины ширины картинки), растягиваем их
    # Обычно модель работает на 640px, а картинка 1920px.
    if max_coord > 0 and max_coord < w / 2:
        scale_x = w / 640.0
        scale_y = h / 640.0
        print(f"📏 [VIZ] Авто-масштаб: координаты увеличены в {scale_x:.1f} раз")
        
        for det in detections:
            if 'bbox' in det and det['bbox']:
                x1, y1, x2, y2 = det['bbox']
                det['bbox'] = [x1*scale_x, y1*scale_y, x2*scale_x, y2*scale_y]
            if 'polygon' in det and det['polygon']:
                det['polygon'] = [[x*scale_x, y*scale_y] for x, y in det['polygon']]

    # 3. Отрисовка
    for det in detections:
        cls_id = det.get("class_id", 0)
        label = det.get("class", "unknown")
        conf = det.get("confidence", 0)
        bbox = det.get("bbox", [])
        polygon = det.get("polygon")
        color = class_colors.get(cls_id, (255, 255, 255))
        
        cx, cy = 0, 0
        if polygon and len(polygon) >= 3:
            pts = np.array(polygon, dtype=np.int32).reshape((-1, 1, 2))
            # Рисуем на оверлее (полупрозрачно)
            cv2.fillPoly(overlay, [pts], color) 
            # Рисуем контур на основном фото
            cv2.polylines(img, [pts], isClosed=True, color=color, thickness=2)
            
            M = cv2.moments(pts)
            cx = int(M["m10"] / M["m00"]) if M["m00"] != 0 else int(np.mean(pts[:,:,0]))
            cy = int(M["m01"] / M["m00"]) if M["m00"] != 0 else int(np.mean(pts[:,:,1]))
            
        elif len(bbox) == 4:
            x1, y1, x2, y2 = map(int, bbox)
            cv2.rectangle(img, (x1, y1), (x2, y2), color, 2)
            cv2.rectangle(overlay, (x1, y1), (x2, y2), color, -1)
            cx, cy = x1, y1
            
        text_items.append((f"{label} {conf:.2f}", cx, cy, color))
    
    # 4. Смешивание слоев (Alpha Blending)
    cv2.addWeighted(overlay, 0.35, img, 1.0, 0, img)
    
    # 5. Текст поверх всего (чтобы был четким)
    font = cv2.FONT_HERSHEY_SIMPLEX
    for text, x, y, color in text_items:
        (text_w, text_h), _ = cv2.getTextSize(text, font, 0.5, 1)
        cv2.rectangle(img, (x-2, y-text_h-6), (x+text_w+2, y), color, -1)
        cv2.putText(img, text, (x, y-4), font, 0.5, (255,255,255), 1, cv2.LINE_AA)
    
    img_rgb = cv2.cvtColor(img, cv2.COLOR_BGR2RGB)
    return Image.fromarray(img_rgb)

# ========== ОСНОВНАЯ ЛОГИКА ==========
def decode_frame(message_value):
    image_bytes = base64.b64decode(message_value["image"])
    nparr = np.frombuffer(image_bytes, np.uint8)
    return cv2.imdecode(nparr, cv2.IMREAD_COLOR)

def process_frame(image, camera_id, frame_id, model):
    processed, out_format = preprocess_frame(image, camera_id)
    results = model(processed if out_format == 'jpg' else cv2.cvtColor(processed, cv2.COLOR_BGRA2BGR), verbose=False, conf=0.25)
    result = results[0]
    
    detections = []
    for i, box in enumerate(result.boxes):
        cls = int(box.cls[0].item())
        conf = float(box.conf[0].item())
        label = CLASS_NAMES.get(cls, f"class_{cls}")
        if cls in INTERESTING_CLASSES:
            x1, y1, x2, y2 = [round(float(x), 2) for x in box.xyxy[0].tolist()]
            polygon = None
            if result.masks is not None and i < len(result.masks):
                mask_data = result.masks[i].data[0].cpu().numpy() if hasattr(result.masks[i].data, 'cpu') else result.masks[i].data[0]
                binary_mask = (mask_data > 0.5).astype(np.uint8)
                contours, _ = cv2.findContours(binary_mask, cv2.RETR_EXTERNAL, cv2.CHAIN_APPROX_SIMPLE)
                if contours:
                    largest = max(contours, key=cv2.contourArea)
                    approx = cv2.approxPolyDP(largest, 2.0, True)
                    polygon = [[int(pt[0][0]), int(pt[0][1])] for pt in approx]
            detections.append({"class": label, "class_id": cls, "confidence": round(conf, 4), "bbox": [x1, y1, x2, y2], "polygon": polygon})
    
    return detections, processed if out_format == 'png' else None, result

class MetricsCollector:
    def __init__(self):
        self.start = time.time()
        self.count = 0
        self.by_camera = {"cam_1": 0, "cam_2": 0, "cam_3": 0}
        self.by_class = {"freeze-up": 0, "navigation channel": 0}
        self.latencies = []
        self.window_start = time.time()
    
    def record(self, camera_id, latency, detections):
        self.count += 1
        self.by_camera[camera_id] = self.by_camera.get(camera_id, 0) + 1
        self.latencies.append(latency)
        for d in detections:
            self.by_class[d["class"]] = self.by_class.get(d["class"], 0) + 1
    
    def get_and_reset(self):
        """Возвращает метрики за окно и сбрасывает счётчики"""
        elapsed = time.time() - self.window_start
        
        metrics = {
            "count": self.count,
            "by_camera": self.by_camera.copy(),
            "by_class": self.by_class.copy(),
            "avg_latency": sum(self.latencies) / len(self.latencies) * 1000 if self.latencies else 0,
            "throughput": self.count / elapsed if elapsed > 0 else 0,
            "elapsed": elapsed
        }
        
        # СБРОС СЧЁТЧИКОВ
        self.count = 0
        self.by_camera = {"cam_1": 0, "cam_2": 0, "cam_3": 0}
        self.by_class = {"freeze-up": 0, "navigation channel": 0}
        self.latencies = []
        self.window_start = time.time()
        
        return metrics
    
    def print_stats(self):
        elapsed = time.time() - self.start
        avg_lat = sum(self.latencies) / len(self.latencies) * 1000 if self.latencies else 0
        print(f"\n{'='*70}\n📊 СТАТИСТИКА:\n⏱️  Время: {elapsed:.1f}с | 📨 Обработано: {self.count}\n🎥 По камерам: {self.by_camera}\n🎯 По классам: {self.by_class}\n⚡ Задержка: {avg_lat:.0f}мс | 📈 {self.count/elapsed:.1f} кадр/с\n{'='*70}")

def send_metrics_to_postgres(metrics):
    """Отправляет метрики за окно (5 сек) в PostgreSQL"""
    try:
        conn = psycopg2.connect(
            host="localhost", database="metrics",
            user="admin", password="admin"
        )
        cur = conn.cursor()
        
        cur.execute("""
            CREATE TABLE IF NOT EXISTS spark_metrics (
                time TIMESTAMP DEFAULT NOW(),
                window_seconds FLOAT,
                processed INT,
                cam_1 INT, cam_2 INT, cam_3 INT,
                freeze_up INT, navigation_channel INT,
                avg_latency_ms FLOAT,
                throughput_fps FLOAT
            )
        """)
        
        window_metrics = metrics.get_and_reset()
        
        cur.execute("""
            INSERT INTO spark_metrics 
            (window_seconds, processed, cam_1, cam_2, cam_3, freeze_up, navigation_channel, avg_latency_ms, throughput_fps)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            window_metrics["elapsed"],
            window_metrics["count"],
            window_metrics["by_camera"].get('cam_1', 0),
            window_metrics["by_camera"].get('cam_2', 0),
            window_metrics["by_camera"].get('cam_3', 0),
            window_metrics["by_class"].get('freeze-up', 0),
            window_metrics["by_class"].get('navigation channel', 0),
            window_metrics["avg_latency"],
            window_metrics["throughput"]
        ))
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        print(f"⚠️ Ошибка отправки в PostgreSQL: {e}")
        return False

def main():
    print("🚀 Spark Consumer: Kafka → Preprocess → YOLO → HDFS\n" + "="*70)
    
    # Создаём папки в HDFS
    for path in [HDFS_OUTPUT_DETECTIONS, HDFS_OUTPUT_VISUAL]:
        requests.put(WEBHDFS_URL + urllib.parse.quote(path), params={"op": "MKDIRS", "user.name": HDFS_USER})
    
    # 🔹 Загружаем модели для всех камер
    print("📦 Загрузка моделей YOLO...")
    models = {}
    for cam_id, model_path in YOLO_MODELS.items():
        print(f"   • {cam_id}: {model_path}")
        model = YOLO(model_path)
        model.to('cuda')  # Размещаем на GPU при наличии
        models[cam_id] = model
    print(f"✅ Загружено {len(models)} моделей")
    
    # Подключаемся к Kafka
    print(f"📡 Kafka: {KAFKA_TOPICS}")
    consumer = KafkaConsumer(
        *KAFKA_TOPICS,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        group_id=f"spark_consumer_group_{int(time.time())}",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=30000,
        max_poll_records=10
    )
    print("✅ Consumer подключён")
    
    metrics = MetricsCollector()
    
    # 🔹 ТАЙМЕР ДЛЯ МЕТРИК + ОБЩИЙ СЧЁТЧИК
    last_metrics_send = time.time()
    total_processed = 0  # 🔹 ОБЩИЙ СЧЁТЧИК (не сбрасывается!)
    
    print("🔄 Обработка потока...\n")
    
    try:
        for msg in consumer:
            start = time.time()
            data = msg.value
            cam_id, frame_id = data["camera_id"], data["frame_id"]
            
            print(f"🔍 [{total_processed+1:3d}] Получено: {cam_id}#{frame_id}")
            
            image = decode_frame(data)
            if image is None:
                continue
            
            # 🔹 Выбираем модель по camera_id
            model = models.get(cam_id)
            if model is None:
                print(f"⚠️ Модель не найдена для {cam_id}, пропускаем")
                continue
            
            # 1. Получаем result
            detections, processed_img, result = process_frame(image, cam_id, frame_id, model)
            
            # 2. Если есть картинка, делаем визуализацию и отправляем
            if processed_img is not None:
                try:
                    from PIL import Image
                    import cv2
                    # Визуализация с масками
                    viz_img = get_visualized_image_for_dashboard(processed_img, result)
                    processing_time_ms = (time.time() - start) * 1000
                    # 🔹 cam_id уже определён в цикле: cam_1, cam_2 или cam_3
                    send_frame_to_dashboard(cam_id, frame_id, viz_img, detections, processing_time_ms)
                except Exception as e:
                    print(f"⚠️ Ошибка визуализации: {e}")


            # Сохраняем JSON
            json_path = f"{HDFS_OUTPUT_DETECTIONS}/{cam_id}_frame_{frame_id:04d}.json"
            result_data = {
                "camera_id": cam_id, "frame_id": frame_id, "timestamp": data["timestamp"],
                "processing_time_ms": (time.time()-start)*1000,
                "detections": detections, "total_objects": len(detections)
            }
            
            if hdfs_upload_json(result_data, json_path):
                # Визуализация
                if processed_img is not None:
                    viz_local = os.path.join(tempfile.gettempdir(), f"viz_{cam_id}_{frame_id}.png")
                    cv2.imwrite(viz_local, processed_img)
                    viz_path = f"{HDFS_OUTPUT_VISUAL}/{cam_id}_frame_{frame_id:04d}.png"
                    if hdfs_upload(viz_local, viz_path):
                        os.unlink(viz_local)
                
                # 🔹 Записываем метрики
                metrics.record(cam_id, time.time()-start, detections)
                total_processed += 1  # 🔹 Увеличиваем ОБЩИЙ счётчик
                
                # Прогресс каждые 50 кадров
                if total_processed % 50 == 0:
                    print(f"🎯 Прогресс: {total_processed}/{MAX_MESSAGES} кадров")
                
                # 🔹 ПРОВЕРКА ЛИМИТА ПО ОБЩЕМУ СЧЁТЧИКУ
                if MAX_MESSAGES > 0 and total_processed >= MAX_MESSAGES:
                    print(f"✅ Достигнут лимит: {total_processed} кадров — завершаем")
                    break
            
            # Отправка метрик каждые 5 секунд
            if time.time() - last_metrics_send > METRICS_INTERVAL:
                if send_metrics_to_postgres(metrics):
                    print(f"📈 Метрики за окно отправлены в PostgreSQL")
                last_metrics_send = time.time()
                
    except KeyboardInterrupt:
        print("\n⚠️ Прервано пользователем")
    finally:
        consumer.close()
        
        # 🔹 ФИНАЛЬНАЯ СТАТИСТИКА (используем total_processed!)
        elapsed = time.time() - metrics.start
        avg_latency = sum(metrics.latencies) / len(metrics.latencies) * 1000 if metrics.latencies else 0
        throughput = total_processed / elapsed if elapsed > 0 else 0
        
        print(f"\n{'='*70}")
        print(f"📊 ИТОГОВАЯ СТАТИСТИКА:")
        print(f"⏱️  Время: {elapsed:.1f}с")
        print(f"📨 Обработано кадров: {total_processed}")
        print(f"🎥 По камерам: {metrics.by_camera}")
        print(f"🎯 По классам: {metrics.by_class}")
        print(f"⚡ Средняя задержка: {avg_latency:.0f}мс")
        print(f"📈 Пропускная способность: {throughput:.2f} кадр/с")
        print(f"{'='*70}")
        
        # Финальная отправка метрик
        print("\n📤 Отправка финальных метрик...")
        if send_metrics_to_postgres(metrics):
            print("✅ Метрики сохранены в PostgreSQL")

if __name__ == "__main__":
    main()