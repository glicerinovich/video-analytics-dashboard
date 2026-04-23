#!/usr/bin/env python3
"""
Kafka Producer: эмулирует 3 видеопотока с камер.
Отправляет кадры (в виде base64) в топики: cam_1, cam_2, cam_3
🔹 ИСПРАВЛЕНО: отдельные видеофайлы для каждой камеры
"""

import cv2
import base64
import json
import time
import os
from kafka import KafkaProducer

# ================= НАСТРОЙКИ =================
KAFKA_BOOTSTRAP_SERVERS = ["localhost:9092"]

# 🔹 Отдельные видеофайлы для каждой камеры
VIDEO_PATHS = {
    "cam_1": "video_cam_1.mp4",
    "cam_2": "video_cam_2.mp4", 
    "cam_3": "video_cam_3.mp4"
}

FRAMES_PER_CAMERA = 100  # Сколько кадров отправить с каждой "камеры"
DELAY_BETWEEN_FRAMES = 0.1  # Задержка между кадрами (эмуляция FPS)
# =============================================

def encode_frame(frame):
    """Кодирует кадр в base64 для передачи через Kafka"""
    _, buffer = cv2.imencode('.jpg', frame, [cv2.IMWRITE_JPEG_QUALITY, 80])
    return base64.b64encode(buffer.tobytes()).decode('utf-8')

def main():
    print("🎥 Kafka Video Stream Producer (3 камеры)")
    print("=" * 60)
    
    # 🔹 Проверяем, что все видеофайлы существуют
    for cam_id, video_path in VIDEO_PATHS.items():
        if not os.path.exists(video_path):
            print(f"❌ Видеофайл не найден: {video_path}")
            print(f"💡 Текущая папка: {os.getcwd()}")
            return
    
    # Создаём продюсера
    print("📡 Подключение к Kafka...")
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            request_timeout_ms=30000,
            acks=1
        )
        print("✅ Подключение к Kafka успешно")
    except Exception as e:
        print(f"❌ Ошибка подключения к Kafka: {e}")
        return
    
    # 🔹 Открываем все три видеофайла
    caps = {}
    for cam_id, video_path in VIDEO_PATHS.items():
        cap = cv2.VideoCapture(video_path)
        if not cap.isOpened():
            print(f"❌ Не удалось открыть видео: {video_path}")
            return
        caps[cam_id] = cap
        print(f"📹 {cam_id}: {video_path}")
    
    print(f"📤 Отправка {FRAMES_PER_CAMERA} кадров на каждую камеру...\n")
    
    frame_count = 0
    total_sent = 0
    
    try:
        while frame_count < FRAMES_PER_CAMERA:
            # 🔹 Читаем кадр с каждой камеры (циклически)
            for cam_id in ["cam_1", "cam_2", "cam_3"]:
                cap = caps[cam_id]
                ret, frame = cap.read()
                
                # Если видео закончилось — зацикливаем
                if not ret:
                    cap.set(cv2.CAP_PROP_POS_FRAMES, 0)
                    ret, frame = cap.read()
                    if not ret:
                        continue
                
                # Формируем и отправляем сообщение
                message = {
                    "camera_id": cam_id,
                    "frame_id": frame_count,
                    "timestamp": time.time(),
                    "image": encode_frame(frame),
                    "width": frame.shape[1],
                    "height": frame.shape[0]
                }
                
                producer.send(cam_id, value=message)  # 🔹 Отправляем в топик с именем камеры
                total_sent += 1
            
            frame_count += 1
            
            if frame_count % 10 == 0:
                print(f"📊 Отправлено: {total_sent} сообщений ({frame_count} кадров × 3 камеры)")
            
            time.sleep(DELAY_BETWEEN_FRAMES)
            
    except KeyboardInterrupt:
        print("\n⚠️ Прервано пользователем")
    finally:
        # 🔹 Освобождаем ресурсы
        producer.flush()
        producer.close()
        for cap in caps.values():
            cap.release()
    
    print("\n" + "=" * 60)
    print(f"✅ Готово! Отправлено {total_sent} сообщений в Kafka")
    print("📋 Топики: cam_1, cam_2, cam_3")

if __name__ == "__main__":
    main()