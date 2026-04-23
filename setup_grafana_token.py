#!/usr/bin/env python3
"""
🔑 Скрипт настройки Grafana Service Account для Gradio
Запуск: python setup_grafana_token.py
"""

import os
import sys
import json
import base64
import requests
from pathlib import Path
from dotenv import load_dotenv, set_key

# Загружаем .env.grafana если есть
load_dotenv(".env.grafana")

# Настройки по умолчанию
GRAFANA_URL = os.getenv("GRAFANA_URL", "http://localhost:3000")
ADMIN_USER = os.getenv("GRAFANA_ADMIN_USER", "admin")
ADMIN_PASS = os.getenv("GRAFANA_ADMIN_PASSWORD", "admin")
SERVICE_NAME = "gradio-dashboard"
ENV_FILE = ".env.grafana"

def get_auth_header():
    """Basic Auth для Grafana API"""
    credentials = f"{ADMIN_USER}:{ADMIN_PASS}"
    encoded = base64.b64encode(credentials.encode()).decode()
    return {"Authorization": f"Basic {encoded}", "Content-Type": "application/json"}

def create_service_account():
    """Создаёт Service Account с ролью Viewer"""
    url = f"{GRAFANA_URL}/api/serviceaccounts"
    payload = {
        "name": SERVICE_NAME,
        "role": "Viewer",
        "isDisabled": False
    }
    
    try:
        resp = requests.post(url, json=payload, headers=get_auth_header(), timeout=10)
        if resp.status_code == 201:
            data = resp.json()
            print(f"✅ Service Account создан: {data['name']} (ID: {data['id']})")
            return data["id"]
        elif resp.status_code == 409:
            # Уже существует — найдём его
            resp2 = requests.get(url, headers=get_auth_header(), timeout=10)
            for acc in resp2.json():
                if acc["name"] == SERVICE_NAME:
                    print(f"✅ Service Account уже существует: {acc['name']} (ID: {acc['id']})")
                    return acc["id"]
        print(f"❌ Ошибка создания SA: {resp.status_code} — {resp.text}")
        return None
    except Exception as e:
        print(f"❌ Network error: {e}")
        return None

def create_token(sa_id):
    """Генерирует токен для Service Account"""
    url = f"{GRAFANA_URL}/api/serviceaccounts/{sa_id}/tokens"
    payload = {"name": f"{SERVICE_NAME}-token", "secondsToLive": 0}  # 0 = бессрочный
    
    try:
        resp = requests.post(url, json=payload, headers=get_auth_header(), timeout=10)
        if resp.status_code == 200:
            token = resp.json()["key"]
            print(f"✅ Токен сгенерирован: {token[:10]}...")
            return token
        print(f"❌ Ошибка создания токена: {resp.status_code} — {resp.text}")
        return None
    except Exception as e:
        print(f"❌ Network error: {e}")
        return None

def get_dashboard_uid():
    """Помогает найти UID дашборда"""
    url = f"{GRAFANA_URL}/api/search?type=dash-db"
    try:
        resp = requests.get(url, headers=get_auth_header(), timeout=10)
        if resp.status_code == 200:
            dashboards = resp.json()
            print("\n📋 Доступные дашборды:")
            for i, db in enumerate(dashboards, 1):
                print(f"  {i}. {db['title']} — UID: {db['uid']}")
            
            if dashboards:
                choice = input("\n👉 Введите номер дашборда (или UID напрямую): ").strip()
                if choice.isdigit() and 1 <= int(choice) <= len(dashboards):
                    return dashboards[int(choice)-1]["uid"]
                return choice  # Предполагаем, что ввели UID
    except Exception as e:
        print(f"⚠️ Не удалось получить список: {e}")
    return input("👉 Введите UID дашборда вручную: ").strip()

def get_panel_ids():
    """Помогает сопоставить имена панелей с их ID"""
    print("\n📊 Панели Grafana обычно имеют ID: 1, 2, 3...")
    print("💡 Чтобы узнать ID панели:")
    print("   1. Откройте дашборд в Grafana")
    print("   2. Наведите на панель → нажмите '•••' → 'Inspect' → 'JSON'")
    print("   3. Найдите поле '\"id\": X' в начале объекта панели")
    
    default_ids = {"processed":"1","detections":"2","latency":"3","throughput":"4","cameras":"5"}
    result = {}
    
    for name, default in default_ids.items():
        val = input(f"👉 Panel ID для '{name}' (по умолчанию {default}): ").strip()
        result[name] = val if val else default
    
    return json.dumps(result)

def save_to_env(token, dashboard_uid, panel_ids):
    """Сохраняет настройки в .env.grafana"""
    set_key(ENV_FILE, "GRAFANA_SERVICE_TOKEN", token)
    set_key(ENV_FILE, "GRAFANA_DASHBOARD_UID", dashboard_uid)
    set_key(ENV_FILE, "GRAFANA_PANEL_IDS", panel_ids)
    print(f"✅ Настройки сохранены в {ENV_FILE}")

def main():
    print("🔑 Grafana Service Account Setup for Gradio")
    print("=" * 50)
    
    # 1. Создаём Service Account
    sa_id = create_service_account()
    if not sa_id:
        sys.exit(1)
    
    # 2. Генерируем токен
    token = create_token(sa_id)
    if not token:
        sys.exit(1)
    
    # 3. Получаем UID дашборда
    dashboard_uid = get_dashboard_uid()
    if not dashboard_uid:
        print("❌ UID дашборда не указан")
        sys.exit(1)
    
    # 4. Настраиваем Panel IDs
    panel_ids = get_panel_ids()
    
    # 5. Сохраняем
    save_to_env(token, dashboard_uid, panel_ids)
    
    print("\n" + "=" * 50)
    print("🎉 Готово! Теперь запустите dashboard.py")
    print(f"📁 Токен сохранён в {ENV_FILE} — не публикуйте этот файл!")
    print("\n🔍 Проверка работы:")
    print(f"   curl -H 'Authorization: Bearer {token[:10]}...' {GRAFANA_URL}/api/dashboards/uid/{dashboard_uid}")

if __name__ == "__main__":
    main()