"""
🎛️ Gradio Dashboard v4: Финальные исправления
✅ Время наверху | ✅ Реальное среднее | ✅ Выровненные кнопки | ✅ Таблица во всю высоту
"""

import os, sys, json, time, base64, threading, logging, atexit
from datetime import datetime
from io import BytesIO

import gradio as gr
import psycopg2
from psycopg2 import pool
import requests
from PIL import Image, ImageDraw, ImageFont
from dotenv import load_dotenv

from shared import get_latest_frame, cleanup, CAMERAS

# ================= НАСТРОЙКА =================
try:
    load_dotenv(".env.grafana", override=True)
except: 
    pass

logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
logger = logging.getLogger("dashboard")

# БД
DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "database": os.getenv("DB_NAME", "metrics"),
    "user": os.getenv("DB_USER", "admin"),
    "password": os.getenv("DB_PASSWORD", "admin"),
    "port": int(os.getenv("DB_PORT", 5432))
}

# Grafana
GRAFANA_URL = os.getenv("GRAFANA_URL", "http://localhost:3000")
GRAFANA_TOKEN = os.getenv("GRAFANA_SERVICE_TOKEN", "")
GRAFANA_DASH_UID = os.getenv("GRAFANA_DASHBOARD_UID", "")
panel_ids_raw = os.getenv("GRAFANA_PANEL_IDS", "{}")
try:
    GRAFANA_PANEL_IDS = json.loads(panel_ids_raw)
except:
    GRAFANA_PANEL_IDS = {"processed":"1","detections":"2","latency":"3"}

# Глобальные
db_pool = None
log_buffer = []
log_lock = threading.Lock()
dashboard_stats = {
    "total": 0, "cam_1": 0, "cam_2": 0, "cam_3": 0,
    "freeze-up": 0, "navigation channel": 0,
    "avg_latency": 0.0, "fps": 0.0, "last_update": "--:--:--", "connected": False
}
stats_lock = threading.Lock()

# ================= БД =================
def init_db_pool():
    global db_pool
    try:
        db_pool = pool.SimpleConnectionPool(minconn=1, maxconn=5, **DB_CONFIG)
        return True
    except: 
        return False

def get_db_conn():
    return db_pool.getconn() if db_pool else psycopg2.connect(**DB_CONFIG)

def release_db_conn(conn):
    if db_pool and conn:
        try: 
            db_pool.putconn(conn)
        except: 
            pass
    elif conn:
        try: 
            conn.close()
        except: 
            pass

def fetch_latest_metrics():
    conn = get_db_conn()
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT COALESCE(SUM(processed),0), COALESCE(SUM(cam_1),0), COALESCE(SUM(cam_2),0), COALESCE(SUM(cam_3),0),
                   COALESCE(SUM(freeze_up),0), COALESCE(SUM(navigation_channel),0),
                   COALESCE(AVG(avg_latency_ms),0), COALESCE(AVG(throughput_fps),0)
            FROM spark_metrics WHERE time >= NOW() - INTERVAL '5 minutes'
        """)
        row = cur.fetchone()
        cur.close()
        if row:
            return {
                "total": row[0], "cam_1": row[1], "cam_2": row[2], "cam_3": row[3],
                "freeze-up": row[4], "navigation channel": row[5],
                "avg_latency": round(row[6], 1), "fps": round(row[7], 1),
                "connected": True
            }
    except: 
        pass
    finally: 
        release_db_conn(conn)
    return None

def fetch_recent_detections(limit=23):
    WEBHDFS_URL = "http://localhost:9870/webhdfs/v1"
    HDFS_USER = "root"
    HDFS_PATH = "/results/spark_detections"
    try:
        resp = requests.get(f"{WEBHDFS_URL}{HDFS_PATH}?op=LISTSTATUS&user.name={HDFS_USER}", timeout=5)
        if resp.status_code != 200: 
            return [["—"]*5]
        files = resp.json().get("FileStatuses", {}).get("FileStatus", [])
        json_files = sorted([f for f in files if f["pathSuffix"].endswith(".json")], 
                           key=lambda x: x["modificationTime"], reverse=True)[:limit]
        result = []
        for f in json_files:
            r = requests.get(f"{WEBHDFS_URL}{HDFS_PATH}/{f['pathSuffix']}?op=OPEN&user.name={HDFS_USER}", 
                            timeout=5, allow_redirects=True)
            if r.status_code == 200:
                data = r.json()
                dt = datetime.fromtimestamp(data.get("timestamp", time.time()))
                result.append([data.get("camera_id","?"), str(data.get("frame_id","?")), 
                              dt.strftime("%H:%M:%S"), data.get("total_objects",0), 
                              f"{data.get('processing_time_ms',0):.1f} мс"])
        return result if result else [["—"]*5]
    except: 
        return [["—"]*5]

# ================= GRAFANA =================
def get_grafana_time_params(tr):
    return {"5m":"now-5m","10m":"now-10m","15m":"now-15m","30m":"now-30m","1h":"now-1h","3h":"now-3h","6h":"now-6h"}.get(tr,"now-5m")

def get_grafana_html(panel_key, height=250, time_range="5m"):
    pid = GRAFANA_PANEL_IDS.get(panel_key)
    if not (GRAFANA_DASH_UID and pid and GRAFANA_TOKEN):
        return f'<div style="height:{height}px;background:#181b1f;border:1px solid #1e2126;border-radius:8px;display:flex;align-items:center;justify-content:center;color:#fff;">⚙️ Grafana</div>'
    url = f"{GRAFANA_URL}/d-solo/{GRAFANA_DASH_UID}/panel?orgId=1&refresh=5s&panelId={pid}&theme=dark&from={get_grafana_time_params(time_range)}&to=now&authToken={GRAFANA_TOKEN}"
    return f'<iframe src="{url}" width="100%" height="{height}" frameborder="0" style="border-radius:8px;background:#181b1f;"></iframe>'

# ================= LIVE FRAMES =================
def create_placeholder(cam_id):
    img = Image.new("RGB", (640, 360), color=(24,27,31))
    draw = ImageDraw.Draw(img)
    try: 
        font = ImageFont.truetype("arial.ttf", 20)
    except: 
        font = ImageFont.load_default()
    text = f"📡 {cam_id}: ожидание"
    bbox = draw.textbbox((0,0), text, font=font)
    draw.text(((640-(bbox[2]-bbox[0]))//2, (360-(bbox[3]-bbox[1]))//2), text, fill=(255,255,255), font=font)
    return img

def update_live_frame(cam_id):
    data = get_latest_frame(cam_id)
    if data and "image" in data:
        try: 
            return Image.open(BytesIO(base64.b64decode(data["image"])))
        except: 
            pass
    return create_placeholder(cam_id)

def format_objects(count, label):
    # склонения
    if count % 10 == 1 and count % 100 != 11:
        word = "объект"
    elif 2 <= count % 10 <= 4 and not (12 <= count % 100 <= 14):
        word = "объекта"
    else:
        word = "объектов"
    
    # делаем слово "объект" менее заметным
    return f'- {count} <span style="color:#8b949e;">{word}</span> {label}'

def format_cam_result(cam_id):
    frame = get_latest_frame(cam_id)
    if frame and frame.get("class_counts"):
        counts = frame["class_counts"]
        
        lines = []
        if counts.get("freeze-up", 0) > 0:
            lines.append(format_objects(counts["freeze-up"], "Ледостава"))
        if counts.get("navigation channel", 0) > 0:
            lines.append(format_objects(counts["navigation channel"], "Судового канала"))
        
        text = "<br>".join(lines) if lines else "Объекты не обнаружены"
    else:
        text = "Ожидание данных..."

    cam_num = cam_id.split("_")[-1]

    return f'''
    <div style="
        background:#181b1f;
        border:1px solid #1e2126;
        border-radius:8px;
        padding:10px;
        text-align:left;
        min-height:90px;  /* фикс высоты */
        display:flex;
        flex-direction:column;
        justify-content:flex-start;
    ">
        <div style="color:#fff;font-weight:600;margin-bottom:6px;">
            Обнаружено:
        </div>
        <div style="font-size:14px;line-height:1.4;">
            {text if text else '<span style="color:#8b949e;">—</span><br><span style="color:#8b949e;">—</span>'}
        </div>
    </div>
    '''

def get_average_from_last_frames():
    totals = {"freeze-up": 0, "navigation channel": 0, "count": 0}
    for cam in CAMERAS:
        frame = get_latest_frame(cam)
        if frame and frame.get("class_counts"):
            totals["freeze-up"] += frame["class_counts"].get("freeze-up", 0)
            totals["navigation channel"] += frame["class_counts"].get("navigation channel", 0)
            totals["count"] += 1
    if totals["count"] == 0:
        return 0, 0, 0
    avg_ice = round(totals["freeze-up"] / totals["count"])
    avg_chan = round(totals["navigation channel"] / totals["count"])
    return avg_ice, avg_chan, avg_ice + avg_chan

# ================= LOGS =================
def add_log(msg, level="info"):
    if "🔄" in msg and level=="debug": 
        return
    with log_lock:
        icon = {"info":"ℹ️","success":"✅","warning":"⚠️","error":"❌"}.get(level,"•")
        log_buffer.append(f"[{datetime.now().strftime('%H:%M:%S')}] {icon} {msg}")
        if len(log_buffer)>25: 
            log_buffer.pop(0)
    return "  \n".join(log_buffer[-10:])

# ================= REFRESH =================
def refresh_dashboard(time_range="5m"):
    m = fetch_latest_metrics()
    if m:
        with stats_lock:
            dashboard_stats.update(m)
            dashboard_stats["last_update"] = datetime.now().strftime("%H:%M:%S")
    
    with stats_lock:
        if dashboard_stats["connected"] and dashboard_stats["total"]>0:
            status = f"✅ Активен | Обработано {dashboard_stats['total']} кадров | Задержка {dashboard_stats['avg_latency']:.0f}мс"
        elif dashboard_stats["connected"]:
            status = "🟡 Подключён к БД | Ожидание..."
        else:
            status = "🔴 Нет подключения к БД"
        
        md_total = f'<div class="metric-card"><div class="metric-label">Всего кадров обработано</div><div class="metric-value">{dashboard_stats["total"]:,}</div></div>'
        md_c1 = f'<div class="metric-card"><div class="metric-label">Обработано кадров с Cam-1</div><div class="metric-value">{dashboard_stats["cam_1"]:,}</div></div>'
        md_c2 = f'<div class="metric-card"><div class="metric-label">Обработано кадров с Cam-2</div><div class="metric-value">{dashboard_stats["cam_2"]:,}</div></div>'
        md_c3 = f'<div class="metric-card"><div class="metric-label">Обработано кадров с Cam-3</div><div class="metric-value">{dashboard_stats["cam_3"]:,}</div></div>'
        md_ice = f'<div class="metric-card"><div class="metric-label">Ледостав</div><div class="metric-value">{dashboard_stats["freeze-up"]:,}</div></div>'
        md_chan = f'<div class="metric-card"><div class="metric-label">Судовый канал</div><div class="metric-value">{dashboard_stats["navigation channel"]:,}</div></div>'
        md_lat = f'<div class="metric-card"><div class="metric-label">Задержка</div><div class="metric-value">{dashboard_stats["avg_latency"]:.1f} мс</div></div>'
        md_fps = f'<div class="metric-card"><div class="metric-label">FPS</div><div class="metric-value">{dashboard_stats["fps"]:.2f}</div></div>'
        
        avg_ice, avg_chan, avg_total = get_average_from_last_frames()
        # определяем какие классы есть хотя бы на одной камере
        observed = set()

        for cam in CAMERAS:
            frame = get_latest_frame(cam)
            if frame and frame.get("class_counts"):
                if frame["class_counts"].get("freeze-up", 0) > 0:
                    observed.add("Ледостав")
                if frame["class_counts"].get("navigation channel", 0) > 0:
                    observed.add("Судовый канал")

        obs_list = "<br>".join([f"- {o}" for o in sorted(observed)]) if observed else "- Ничего не обнаружено"

        current_time = datetime.now().strftime("%H:%M:%S")

        md_combined = f"""
        <div style="background:#181b1f;border:1px solid #1e2126;border-radius:12px;padding:14px;">
            <div style="color:#fff;font-weight:600;margin-bottom:8px;">
                Текущее состояние:
            </div>
            <div style="color:#cbd5e1;font-size:14px;margin-bottom:6px;">
                Время: {current_time}
            </div>
            <div style="color:#cbd5e1;font-size:14px;line-height:1.5;">
                Наблюдения:<br>
                {obs_list}
            </div>
        </div>
        """

        current_time = datetime.now().strftime("%H:%M:%S")
        md_time = f'<div class="update-badge">Текущее время: {current_time}</div>'

        md_upd = f'<div class="update-badge">Последнее время обновления: {dashboard_stats["last_update"]}</div>'

    return (
        md_time,
        md_upd,
        md_total, md_c1, md_c2, md_c3, md_ice, md_chan, md_lat, md_fps,
        update_live_frame("cam_1"), format_cam_result("cam_1"),
        update_live_frame("cam_2"), format_cam_result("cam_2"),
        update_live_frame("cam_3"), format_cam_result("cam_3"),
        md_combined,
        fetch_recent_detections(23),
        get_grafana_html("processed", height=250, time_range=time_range),
        get_grafana_html("detections", height=250, time_range=time_range),
        get_grafana_html("latency", height=250, time_range=time_range),
        status, add_log("Обновлено", "info")
    )

# ================= UI =================
def build_dashboard():
    init_db_pool()
    
    custom_css = """
        /* === ЦВЕТОВАЯ ПАЛИТРА === */
        :root {
            --bg-page: #212428;
            --bg-block: #181b1f;
            --border: #1e2126;
            --text: #ffffff;
            --text-secondary: #ffffff;
            --text-accent: #a0c59c;
            --text-muted: #cbd5e1;
        }
        
        html, body, .gradio-container, .main, .app {
            background: var(--bg-page) !important;
        }
        
        .metric-card { 
            background: var(--bg-block); 
            border: 1px solid var(--border); 
            border-radius: 12px; 
            padding: 14px 8px; 
            text-align: center; 
            min-height: 70px; 
            display: flex; 
            flex-direction: column; 
            justify-content: center; 
        }
        .metric-label { font-size: 12px; color: var(--text-secondary); text-transform: uppercase; font-weight: 600; margin-bottom: 4px; }
        .metric-value { font-size: 24px; font-weight: 800; color: var(--text-accent); }
        .cam-box { border: 1px solid var(--border); border-radius: 10px; overflow: hidden; background: var(--bg-block); }
        
        /* 🔹 Время: ширина как 2 метрики, выравнивание вправо */
        .update-badge { 
            background: var(--bg-block); 
            border: 1px solid var(--border); 
            color: var(--text); 
            padding: 12px 20px; 
            border-radius: 12px; 
            font-size: 16px; 
            font-weight: 600;
            white-space: nowrap;
            text-align: left;
            width: 100%;
            box-sizing: border-box;
        }
        
        /* 🔹 Кнопка и дропдаун */
        .control-row { display: flex !important; gap: 10px !important; align-items: stretch !important; }
        .control-row .gradio-dropdown, 
        .control-row .gradio-button,
        .control-row button { 
            height: 60px !important; 
            min-height: 60px !important; 
            background: var(--border) !important;
            border-color: var(--border) !important;
            color: var(--text) !important;
        }
        .control-row .gradio-dropdown > div, 
        .control-row .gradio-dropdown input { 
            height: 60px !important; 
            font-size: 15px !important;
            background: var(--bg-block) !important;
            color: var(--text) !important;
        }
        .control-row button { 
            font-size: 16px !important; 
            font-weight: 600 !important;
        }
        .control-row label { color: var(--text) !important; }
        .control-row .gradio-label { color: var(--text) !important; background: var(--bg-block) !important; }
        
        /* 🔹 Таблица: вывод через flex без внутреннего скролла */
        .data-column { 
            display: flex; 
            flex-direction: column; 
            background: var(--bg-block);
            border: 1px solid var(--border);
            border-radius: 12px;
            padding: 14px;
            box-sizing: border-box;
            height: 1020px !important; 
            min-height: 1020px !important;
        }
        .data-column .gradio-dataframe { 
            flex: 1 !important; 
            height: 100% !important;
            border: none !important;
            background: transparent !important;
        }
        .data-column .table-wrap { 
            overflow: visible !important; 
            max-height: none !important; 
            height: 100% !important; 
            background: transparent !important;
        }
        .data-column table { 
            width: 100% !important;
            height: auto !important; 
            max-height: none !important;
            table-layout: fixed !important;
            background: transparent !important;
        }
        .data-column thead { background: var(--bg-block) !important; }
        .data-column th, .data-column td { 
            background: var(--bg-block) !important;
            color: var(--text) !important;
            border-color: var(--border) !important;
            white-space: nowrap !important;
            overflow: hidden !important;
            text-overflow: ellipsis !important;
            padding: 8px 10px !important;
            font-size: 13px !important;
        }
        .data-column tbody tr:nth-child(even) { background: rgba(30,33,38,0.5) !important; }
        
        /* 🔹 Grafana: высота под 3 графика по 250px + контролы */
        .grafana-column { 
            display: flex; 
            flex-direction: column; 
            background: var(--bg-block);
            border: 1px solid var(--border);
            border-radius: 12px;
            padding: 14px;
            box-sizing: border-box;
            height: 1020px !important; 
            min-height: 1020px !important;
        }
        .grafana-column .gradio-html { 
            flex: 1 !important; 
            height: 100% !important;
            display: flex;
            flex-direction: column;
            gap: 12px;
            background: transparent !important;
        }
        .grafana-column iframe { 
            flex: 1 !important;
            min-height: 250px !important;
            border-radius: 8px;
        }
        
        /* 🔹 Статус и Лог: обернутые в блоки как метрики */
        .status-card, .log-card {
            background: var(--bg-block);
            border: 1px solid var(--border);
            border-radius: 12px;
            padding: 14px;
            height: 350px !important; 
            min-height: 350px !important;
        }
        .status-card label, .log-card label {
            color: var(--text) !important;
            background: var(--bg-block) !important;
        }
        .status-card input, .log-card textarea {
            background: var(--bg-block) !important;
            color: var(--text) !important;
            border: none !important;
        }
        
        .log-box textarea { font-family: monospace; font-size: 11px !important; color: var(--text) !important; }
        .text-center { text-align: center; }
        
        /* Убираем фиолетовые лейблы у элементов */
        .gradio-label, label { color: var(--text) !important; }
        .gradio-dropdown label, .gradio-textbox label { color: var(--text) !important; background: var(--bg-block) !important; }
    """
    
    with gr.Blocks(title="🎥 Video Analytics Dashboard", css=custom_css, theme=gr.themes.Default()) as demo:
        
        # Заголовок
        gr.Markdown("#", elem_classes="text-center")
        gr.Markdown(
            "# Система мониторинга ледовых явлений на участке реки Северная Двина",
            elem_classes="text-center"
        )
        gr.Markdown("#", elem_classes="text-center")
        
        # 🔹 Время: отдельная строка, ширина ~2 метрики, выравнивание вправо
        with gr.Row():
            m_time = gr.Markdown('<div class="update-badge">Текущее время: --:--:--</div>')
            m_upd = gr.Markdown('<div class="update-badge">Последнее время обновления: --:--:--</div>')
        
        # Метрики (2 ряда по 4 карточки)
        gr.Markdown("##", elem_classes="text-left")
        gr.Markdown("## Статистика обработки", elem_classes="text-left")

        with gr.Row():
            m_total = gr.Markdown()
            m_c1 = gr.Markdown()
            m_c2 = gr.Markdown()
            m_c3 = gr.Markdown()
        with gr.Row():
            m_ice = gr.Markdown()
            m_chan = gr.Markdown()
            m_lat = gr.Markdown()
            m_fps = gr.Markdown()
        
        # Камеры + результаты
        gr.Markdown("##", elem_classes="text-left")
        gr.Markdown("## Мониторинг с камер", elem_classes="text-left")
        
        # 🔹 Легенда классов (цвета масок)
        with gr.Row():
            gr.Markdown('''
            <div style="background:var(--bg-block,#181b1f); border:1px solid var(--border,#1e2126); border-radius:12px; padding:12px 20px; display:flex; gap:24px; justify-content:flex-start; align-items:center;">
                <div style="display:flex; align-items:center; gap:8px;">
                    <div style="width:20px; height:20px; background:#1d57b6; border-radius:4px; border:1px solid #334155;"></div>
                    <span style="color:#fff; font-size:14px;">Ледостав</span>
                </div>
                <div style="display:flex; align-items:center; gap:8px;">
                    <div style="width:20px; height:20px; background:#76eaea; border-radius:4px; border:1px solid #334155;"></div>
                    <span style="color:#fff; font-size:14px;">Судовой канал</span>
                </div>
            </div>
            ''')

        with gr.Row():
            with gr.Column(scale=1):
                cam1_img = gr.Image(show_label=False, type="pil", interactive=False, elem_classes="cam-box")
                gr.Markdown("### 📹 Камера 1", elem_classes="text-center")
                cam1_res = gr.Markdown()
            with gr.Column(scale=1):                
                cam2_img = gr.Image(show_label=False, type="pil", interactive=False, elem_classes="cam-box")
                gr.Markdown("### 📹 Камера 2", elem_classes="text-center")
                cam2_res = gr.Markdown()
            with gr.Column(scale=1):                
                cam3_img = gr.Image(show_label=False, type="pil", interactive=False, elem_classes="cam-box")
                gr.Markdown("### 📹 Камера 3", elem_classes="text-center")
                cam3_res = gr.Markdown()
        
        # Среднее по последним кадрам
        with gr.Row():
            combined = gr.Markdown()
        
        # 🔹 Таблица + Графики с одинаковой высотой и стилем
        gr.Markdown("##", elem_classes="text-left")
        gr.Markdown("## Аналитика и состояние системы", elem_classes="text-left")

        with gr.Row():
            with gr.Column(scale=1, elem_classes="data-column"):
                gr.Markdown("### Последние детекции")
                det_table = gr.Dataframe(headers=["Камера","Кадр","Время","Объектов","Обработка YOLO"], 
                                        datatype=["str","str","str","number","str"], 
                                        interactive=False, wrap=True, max_height=910)
            with gr.Column(scale=2, elem_classes="grafana-column"):
                gr.Markdown("### Дашборд Grafana")
                with gr.Row(elem_classes="control-row"):
                    time_select = gr.Dropdown(show_label=False, choices=["5m","10m","15m","30m","1h","3h","6h"], 
                                             value="5m", interactive=True, scale=3)
                    btn_refresh = gr.Button("Обновить", variant="secondary", size="sm", scale=1)
                g1 = gr.HTML()
                g2 = gr.HTML()
                g3 = gr.HTML()
        
        # 🔹 Статус + Лог: обернуты в блоки как метрики
        with gr.Row():
            with gr.Column(scale=1, elem_classes="status-card"):
                gr.Markdown("### Статус системы")
                status_box = gr.Markdown(value="🔴 Инициализация...",)
            with gr.Column(scale=2, elem_classes="log-card"):
                gr.Markdown("### Логи")
                log_box = gr.Markdown(elem_classes="log-box")
        
        # Outputs
        all_out = [
            m_time,
            m_upd,
            m_total, m_c1, m_c2, m_c3, m_ice, m_chan, m_lat, m_fps,
            cam1_img, cam1_res, cam2_img, cam2_res, cam3_img, cam3_res,
            combined,
            det_table, g1, g2, g3,
            status_box, log_box
        ]
        
        time_select.change(refresh_dashboard, inputs=[time_select], outputs=all_out)
        btn_refresh.click(refresh_dashboard, inputs=[time_select], outputs=all_out)
        
        try:
            demo.load(refresh_dashboard, inputs=[time_select], outputs=all_out, every=3)
        except TypeError:
            timer = gr.Timer(value=3)
            timer.tick(refresh_dashboard, inputs=[time_select], outputs=all_out)
    
    return demo

# ================= MAIN =================
if __name__ == "__main__":
    atexit.register(cleanup)
    demo = build_dashboard()
    import gradio
    ver = tuple(map(int, gradio.__version__.split(".")[:2]))
    kwargs = {"server_name":"0.0.0.0","server_port":7860,"share":False}
    if ver >= (3,20): 
        kwargs["theme"] = gr.themes.Soft()
    print("✅ Dashboard: http://localhost:7860")
    demo.launch(**kwargs)