#!/usr/bin/env python3
import os
import sys
from pathlib import Path
from urllib.parse import urlsplit

import psutil
import requests
from dotenv import load_dotenv
PROJECT_DIR = str(Path(__file__).resolve().parent.parent)
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

from process_control import acquire_instance_lock, get_owned_main_pid, is_instance_locked, release_instance_lock, signal_owned_main
from file_cleanup import cleanup_temp_files
from yandex_uploader import PathSanitizer
from db_backup import create_database_backup, latest_local_backup, local_backup_count
load_dotenv(os.path.join(PROJECT_DIR, ".env"))
from database import (
    DB_FILE,
    STATE_NEW, STATE_SELECTED, STATE_UPLOADED, STATE_SKIPPED, STATE_ERROR, STATE_UNLOADED,
    STATUS_PENDING_CHECK, STATUS_PENDING_DOWNLOAD, STATUS_PENDING_COMPRESS,
    STATUS_PENDING_UPLOAD, STATUS_COMPLETED, STATUS_FAILED,
    fmt_size,
    DatabaseManager,
)
__version__ = "0.19.0"
"""
Веб-интерфейс Telegram Backup — ПОЛНЫЙ ФУНКЦИОНАЛ
Автообновление, прогресс-бары, сессионные счётчики
"""

import os, sys, json, time, sqlite3, subprocess, signal, re, shutil, mimetypes
from pathlib import Path
from datetime import datetime
from flask import Flask, abort, render_template, request, redirect, url_for, Blueprint, jsonify

app = Flask(__name__, static_folder=os.path.join(os.path.dirname(os.path.abspath(__file__)), 'templates/static'), static_url_path='/backup/static')
backup_bp = Blueprint('backup', __name__, url_prefix='/backup')
logger = app.logger


@app.before_request
def enforce_same_origin_for_mutations():
    """Защищает изменяющие запросы от межсайтовой отправки через Basic Auth."""
    if request.method in {"GET", "HEAD", "OPTIONS"}:
        return None

    source = request.headers.get("Origin") or request.headers.get("Referer")
    if not source:
        abort(403)

    try:
        parsed = urlsplit(source)
    except ValueError:
        abort(403)

    if parsed.scheme not in {"http", "https"} or parsed.netloc.lower() != request.host.lower():
        abort(403)

    return None


# Пути вычисляются от расположения проекта; их можно переопределить окружением.
DB_PATH = DB_FILE
PID_FILE = os.getenv("TG2YA_PID_FILE", os.path.join(PROJECT_DIR, "backup.pid"))
LOCK_FILE = os.getenv("TG2YA_LOCK_FILE", os.path.join(PROJECT_DIR, "backup.lock"))
LOG_FILE = os.path.expanduser(
    os.getenv("TG2YA_LOG_FILE", os.path.join(PROJECT_DIR, "logs", "backup.log"))
)
if not os.path.isabs(LOG_FILE):
    LOG_FILE = os.path.join(PROJECT_DIR, LOG_FILE)
WEB_LOG_FILE = os.path.expanduser(
    os.getenv("TG2YA_WEB_LOG_FILE", os.path.join(PROJECT_DIR, "logs", "web.log"))
)
if not os.path.isabs(WEB_LOG_FILE):
    WEB_LOG_FILE = os.path.join(PROJECT_DIR, WEB_LOG_FILE)
PYTHON = os.getenv("TG2YA_PYTHON", os.path.join(PROJECT_DIR, "venv", "bin", "python"))
YA_TOKEN = os.getenv("YA_DISK_TOKEN", "")
YA_BASE_PATH = os.getenv("YA_DISK_PATH", "/tg_backup")
DB_BACKUP_DIR = os.getenv("TG2YA_DB_BACKUP_DIR", os.path.join(PROJECT_DIR, "db_backups"))

def find_disk_path(chat_name, topic_name=None, filename=None):
    """Находит реальный путь на Яндекс.Диске."""
    if not YA_TOKEN:
        return None
    
    headers = {'Authorization': f'OAuth {YA_TOKEN}'}
    
    # Ищем чат
    chat_path = None
    try:
        r = requests.get('https://cloud-api.yandex.net/v1/disk/resources', params={'path': YA_BASE_PATH, 'limit': 100}, headers=headers, timeout=10)
        if r.status_code == 200:
            for item in r.json().get('_embedded', {}).get('items', []):
                if item['type'] == 'dir':
                    # Нормализуем имена для сравнения
                    item_name = item['name']
                    db_name = chat_name.replace(' ', '_')
                    if item_name == db_name or item_name == chat_name:
                        chat_path = item['path']
                        break
    except (requests.RequestException, ValueError, TypeError, KeyError) as error:
        app.logger.warning("Не удалось найти чат на Яндекс.Диске: %s", error)
    
    if not chat_path or not topic_name:
        return chat_path
    
    # Ищем тему внутри чата
    topic_path = None
    try:
        r = requests.get(
            'https://cloud-api.yandex.net/v1/disk/resources',
            params={'path': chat_path, 'limit': 200},
            headers=headers,
            timeout=10
        )
        if r.status_code == 200:
            for item in r.json().get('_embedded', {}).get('items', []):
                if item['type'] == 'dir':
                    item_name = item['name']
                    db_name = topic_name.replace(' ', '_')
                    if item_name == db_name or item_name == topic_name:
                        topic_path = item['path']
                        break
    except (requests.RequestException, ValueError, TypeError, KeyError) as error:
        app.logger.warning("Не удалось найти тему на Яндекс.Диске: %s", error)
    
    if not topic_path or not filename:
        return topic_path
    
    return f"{topic_path}/{filename}"
MAIN_PY = os.getenv("TG2YA_MAIN_PY", os.path.join(PROJECT_DIR, "main.py"))
CHAT_RESOLVER = os.path.join(PROJECT_DIR, "resolve_chat.py")
DOWNLOAD_DIR = os.getenv("TG2YA_DOWNLOAD_DIR", os.path.join(PROJECT_DIR, "downloads"))


def _download_dir_path():
    """Returns the same download directory configured for the main worker."""
    configured_dir = None
    if os.path.isfile(DB_PATH):
        connection = None
        try:
            database_uri = Path(DB_PATH).resolve().as_uri() + "?mode=ro"
            connection = sqlite3.connect(database_uri, uri=True, timeout=1)
            row = connection.execute(
                "SELECT value FROM settings WHERE key='paths'"
            ).fetchone()
            if row and row[0]:
                path_settings = json.loads(row[0])
                if isinstance(path_settings, dict):
                    candidate = path_settings.get("download_dir")
                    if isinstance(candidate, str) and candidate.strip():
                        configured_dir = candidate.strip()
        except (sqlite3.Error, OSError, ValueError, TypeError):
            # Keep the environment/default path if settings are unavailable.
            pass
        finally:
            if connection is not None:
                connection.close()

    path = Path(configured_dir or DOWNLOAD_DIR or "downloads").expanduser()
    if not path.is_absolute():
        path = Path(PROJECT_DIR) / path
    return str(path)


FILE_EMOJI = {'photo': '📸', 'video': '🎬', 'audio': '🎵', 'document': '📄', 'archive': '🗜️', 'other': '📎'}
TYPE_NAMES = {'all': 'Все', 'photo': 'Фото', 'video': 'Видео', 'audio': 'Аудио', 'document': 'Документы', 'archive': 'Архивы'}
STATUS_NAMES = {'all': 'Все', 'uploaded': 'Загружено', 'unuploaded': 'Не скачано', 'new': 'Новые', 'selected': 'Выбрано', 'error': 'Ошибки', 'skipped': 'Пропущено'}

def get_db():
    # The Flask panel and async worker use separate SQLite connections.
    # Enable FK cascades on every web connection and wait for active worker
    # transactions instead of failing after a one-second lock timeout.
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA foreign_keys=ON")
    # The panel may be the first process opened after an upgrade. Apply this
    # additive column migration here too, rather than relying on main.py.
    columns = {
        row["name"] for row in conn.execute("PRAGMA table_info(files)").fetchall()
    }
    if columns and "force_overwrite" not in columns:
        try:
            conn.execute(
                "ALTER TABLE files ADD COLUMN force_overwrite INTEGER NOT NULL DEFAULT 0"
            )
            conn.commit()
            columns.add("force_overwrite")
        except sqlite3.OperationalError as error:
            if "duplicate column name" not in str(error).lower():
                conn.close()
                raise
    if columns and "remote_dir" not in columns:
        try:
            conn.execute("ALTER TABLE files ADD COLUMN remote_dir TEXT")
            conn.commit()
        except sqlite3.OperationalError as error:
            if "duplicate column name" not in str(error).lower():
                conn.close()
                raise
    return conn

def fmt_bar(p, width=13):
    """Прогресс-бар: ▰▰▰▱▱▱ 45%"""
    if p is None: p = 0
    try: p = float(p)
    except (TypeError, ValueError, OverflowError): p = 0
    p = max(0, min(100, p))
    filled = int(width * p / 100)
    return '▰' * filled + '▱' * (width - filled), p

def get_backup_pid():
    """Возвращает PID только проверенного процесса main.py."""
    return get_owned_main_pid(PID_FILE, MAIN_PY)


def is_running():
    return is_instance_locked(LOCK_FILE) or get_backup_pid() is not None

def get_heartbeat_age():
    """Возраст последнего heartbeat из active_progress/queue_processing."""
    conn = None
    try:
        conn = get_db()
        row = conn.execute("SELECT MAX(updated_at) FROM (SELECT updated_at FROM queue_processing WHERE started_at > ? UNION ALL SELECT updated_at FROM active_progress WHERE updated_at > ?)", (time.time()-3600, time.time()-3600)).fetchone()
        if row and row[0]:
            return max(0, time.time() - row[0])
    except sqlite3.Error:
        pass
    finally:
        if conn is not None:
            conn.close()
    return 0

def read_log(path, lines=500):
    if not os.path.exists(path): return []
    with open(path, 'r', errors='ignore') as f:
        return f.readlines()[-lines:]

def get_session_stats():
    """Сессионные счётчики из app_state."""
    conn = get_db()
    row = conn.execute("SELECT value FROM app_state WHERE key='session_stats'").fetchone()
    conn.close()
    if row:
        try: return json.loads(row['value'])
        except (TypeError, ValueError): pass
    return {'uploaded': 0, 'downloaded': 0, 'compressed': 0, 'checked': 0, 'skipped': 0}

def _normalize_chat_ids(raw_chat_ids):
    if not isinstance(raw_chat_ids, list):
        return []

    seen = set()
    chat_ids = []
    for value in raw_chat_ids:
        try:
            chat_id = int(value)
        except (TypeError, ValueError, OverflowError):
            continue
        if chat_id not in seen:
            seen.add(chat_id)
            chat_ids.append(chat_id)
    return chat_ids


def get_chat_ids_from_settings():
    conn = get_db()
    try:
        row = conn.execute("SELECT value FROM settings WHERE key='chat_ids'").fetchone()
    finally:
        conn.close()

    if not row:
        return []

    try:
        raw_chat_ids = json.loads(row['value'])
    except (TypeError, ValueError):
        return []
    return _normalize_chat_ids(raw_chat_ids)

# ==================== API для автообновления ====================

@backup_bp.route('/api/status')
def api_status():
    conn = get_db()
    c = conn.cursor()
    
    running = is_running()
    age = get_heartbeat_age() if running else 0
    
    # Только основные цифры
    total = c.execute("SELECT COUNT(*) FROM files").fetchone()[0]
    uploaded = c.execute("SELECT COUNT(*) FROM files WHERE state=?", (STATE_UPLOADED,)).fetchone()[0]
    new_files = c.execute("SELECT COUNT(*) FROM files WHERE state=?", (STATE_NEW,)).fetchone()[0]
    errors = c.execute("SELECT COUNT(*) FROM files WHERE state=?", (STATE_ERROR,)).fetchone()[0]
    selected = c.execute("SELECT COUNT(*) FROM files WHERE state=?", (STATE_SELECTED,)).fetchone()[0]
    skipped = c.execute("SELECT COUNT(*) FROM files WHERE state=?", (STATE_SKIPPED,)).fetchone()[0]
    unloaded = c.execute("SELECT COUNT(*) FROM files WHERE state=?", (STATE_UNLOADED,)).fetchone()[0]
    
    queue_counts = {}
    for row in c.execute("SELECT status, COUNT(*) as cnt FROM queue_items GROUP BY status"):
        queue_counts[row['status']] = row['cnt']
    pending = sum(queue_counts.get(s, 0) for s in (STATUS_PENDING_CHECK, STATUS_PENDING_DOWNLOAD, STATUS_PENDING_COMPRESS, STATUS_PENDING_UPLOAD))
    
    active = []
    for row in c.execute("SELECT qi.filename, qi.file_size, qp.worker_type, ap.progress, ap.speed, ap.eta FROM queue_items qi JOIN queue_processing qp ON qi.key = qp.key LEFT JOIN active_progress ap ON qi.key = ap.key"):
        active.append(dict(row))
    
    downloading = [a for a in active if a['worker_type'] == 'download']
    compressing = [a for a in active if a['worker_type'] in ('compress_photo', 'compress_video')]
    uploading = [a for a in active if a['worker_type'] == 'upload']
    
    cs = c.execute("SELECT * FROM stage_stats WHERE stage='compress'").fetchone()
    saved_bytes = cs['saved_bytes'] if cs else 0
    compressed_count = cs['processed'] if cs else 0
    
    session = get_session_stats()
    
    scan_progress = {}
    for row in c.execute("SELECT * FROM scan_progress WHERE completed=0"):
        scan_progress[str(row['chat_id'])] = dict(row)
    
    file_err_count = c.execute("SELECT COUNT(*) FROM file_errors").fetchone()[0]
    sys_err_count = c.execute("SELECT COUNT(*) FROM system_errors").fetchone()[0]
    
    chat_stats = []
    for row in c.execute("SELECT cs.*, cn.name FROM chat_stats cs LEFT JOIN chat_names cn ON cs.chat_id = cn.chat_id ORDER BY cs.uploaded DESC LIMIT 10"):
        chat_stats.append(dict(row))
    
    chat_overview = [dict(row) for row in c.execute(
        "SELECT cs.chat_id, cn.name, cs.total, cs.uploaded, cs.errors, cs.compressed, cs.uploaded_bytes, cs.total_bytes "
        "FROM chat_stats cs LEFT JOIN chat_names cn ON cs.chat_id=cn.chat_id"
    )]

    conn.close()
    # Cache system metrics before reading procfs or disk metadata.
    global _sys_cache
    now = time.time()
    if '_sys_cache' not in globals():
        _sys_cache = {'data': None, 'time': 0}
    if _sys_cache['data'] and now - _sys_cache['time'] < 5:
        sys_data = _sys_cache['data']
    else:
        disk = shutil.disk_usage(PROJECT_DIR)
        mem_total = mem_avail = 0
        try:
            with open('/proc/meminfo') as stream:
                for line in stream:
                    if line.startswith('MemTotal:'):
                        mem_total = int(line.split()[1]) * 1024
                    elif line.startswith('MemAvailable:'):
                        mem_avail = int(line.split()[1]) * 1024
        except OSError:
            pass
        cpu_percent = None
        try:
            with open('/proc/stat') as stream:
                cpu_fields = stream.readline().split()[1:]
            if len(cpu_fields) >= 8:
                cpu_values = [int(value) for value in cpu_fields[:8]]
                cpu_total = sum(cpu_values)
                cpu_idle = cpu_values[3] + cpu_values[4]
                cpu_steal = cpu_values[7]
                previous_data = _sys_cache['data'] or {}
                previous_total = previous_data.get('cpu_total')
                previous_idle = previous_data.get('cpu_idle')
                previous_steal = previous_data.get('cpu_steal', 0)
                if previous_total is not None and cpu_total > previous_total:
                    total_delta = cpu_total - previous_total
                    idle_delta = cpu_idle - previous_idle
                    steal_delta = cpu_steal - previous_steal
                    busy_delta = max(0, total_delta - idle_delta - steal_delta)
                    cpu_percent = round(busy_delta * 100 / total_delta, 1)
        except (OSError, ValueError):
            pass
        net_rx = net_tx = 0
        try:
            with open('/proc/net/dev') as stream:
                for line in stream:
                    if ':' not in line:
                        continue
                    interface, values = line.split(':', 1)
                    if interface.strip() == 'lo':
                        continue
                    parts = values.split()
                    if len(parts) >= 9:
                        net_rx += int(parts[0])
                        net_tx += int(parts[8])
        except (OSError, ValueError):
            pass
        previous_data = _sys_cache['data'] or {}
        elapsed = now - _sys_cache['time']
        net_rx_speed = max(0, net_rx - previous_data.get('net_rx', net_rx)) / elapsed if elapsed > 0 else 0
        net_tx_speed = max(0, net_tx - previous_data.get('net_tx', net_tx)) / elapsed if elapsed > 0 else 0
        sys_data = {'disk_free': disk.free, 'mem_avail': mem_avail, 'mem_total': mem_total,
                    'cpu_percent': cpu_percent, 'cpu_total': cpu_total if 'cpu_total' in locals() else None,
                    'cpu_idle': cpu_idle if 'cpu_idle' in locals() else None,
                    'cpu_steal': cpu_steal if 'cpu_steal' in locals() else None,
                    'net_rx': net_rx, 'net_tx': net_tx,
                    'net_rx_speed': net_rx_speed, 'net_tx_speed': net_tx_speed}
        _sys_cache = {'data': sys_data, 'time': now}
    return jsonify({
        'running': running,
        'heartbeat_age': round(age, 1),
        'stats': {'total': total, 'uploaded': uploaded, 'new_files': new_files, 'errors': errors, 'selected': selected, 'skipped': skipped, 'unloaded': unloaded, 'pending': pending},
        'session': session,
        'queue_counts': queue_counts,
        'active': active,
        'downloading': downloading,
        'compressing': compressing,
        'uploading': uploading,
        'compressed_count': compressed_count,
        'saved_bytes': saved_bytes,
        'file_err_count': file_err_count,
        'sys_err_count': sys_err_count,
        'scan_progress': scan_progress,
        'chat_stats': chat_stats,
        'chat_overview': chat_overview,
        'system': sys_data
    })

@backup_bp.route('/')
def index():
    return redirect(url_for('backup.dashboard'))

@backup_bp.route('/dashboard')
def dashboard():
    conn = get_db()
    c = conn.cursor()
    
    running = is_running()
    age = get_heartbeat_age() if running else 0
    
    total = c.execute("SELECT COUNT(*) FROM files").fetchone()[0]
    uploaded = c.execute("SELECT COUNT(*) FROM files WHERE state=?", (STATE_UPLOADED,)).fetchone()[0]
    new_files = c.execute("SELECT COUNT(*) FROM files WHERE state=?", (STATE_NEW,)).fetchone()[0]
    errors = c.execute("SELECT COUNT(*) FROM files WHERE state=?", (STATE_ERROR,)).fetchone()[0]
    selected = c.execute("SELECT COUNT(*) FROM files WHERE state=?", (STATE_SELECTED,)).fetchone()[0]
    skipped = c.execute("SELECT COUNT(*) FROM files WHERE state=?", (STATE_SKIPPED,)).fetchone()[0]
    unloaded = c.execute("SELECT COUNT(*) FROM files WHERE state=?", (STATE_UNLOADED,)).fetchone()[0]
    
    queue_counts = {}
    for row in c.execute("SELECT status, COUNT(*) as cnt FROM queue_items GROUP BY status"):
        queue_counts[row['status']] = row['cnt']
    pending = sum(queue_counts.get(s, 0) for s in (STATUS_PENDING_CHECK, STATUS_PENDING_DOWNLOAD, STATUS_PENDING_COMPRESS, STATUS_PENDING_UPLOAD))
    
    active = []
    for row in c.execute("SELECT qi.filename, qi.file_size, qp.worker_type, ap.progress, ap.speed, ap.eta FROM queue_items qi JOIN queue_processing qp ON qi.key = qp.key LEFT JOIN active_progress ap ON qi.key = ap.key"):
        active.append(dict(row))
    
    cs = c.execute("SELECT * FROM stage_stats WHERE stage='compress'").fetchone()
    saved_bytes = cs['saved_bytes'] if cs else 0
    compressed_count = cs['processed'] if cs else 0
    
    session = get_session_stats()
    
    scan_progress = {}
    for row in c.execute("SELECT * FROM scan_progress WHERE completed=0"):
        scan_progress[str(row['chat_id'])] = dict(row)
    
    file_err_count = c.execute("SELECT COUNT(*) FROM file_errors").fetchone()[0]
    sys_err_count = c.execute("SELECT COUNT(*) FROM system_errors").fetchone()[0]
    
    chat_stats = []
    for row in c.execute("SELECT cs.*, cn.name FROM chat_stats cs LEFT JOIN chat_names cn ON cs.chat_id = cn.chat_id ORDER BY cs.uploaded DESC"):
        chat_stats.append(dict(row))
    
    conn.close()
    
    return render_template('dashboard.html',
        running=running, heartbeat_age=age,
        stats={'total': total, 'uploaded': uploaded, 'new_files': new_files, 'errors': errors, 'selected': selected, 'skipped': skipped, 'unloaded': unloaded, 'pending': pending},
        session=session, active=active, scan_progress=scan_progress,
        chat_stats=chat_stats, compressed_count=compressed_count,
        saved_bytes=saved_bytes, file_err_count=file_err_count,
        sys_err_count=sys_err_count, fmt_size=fmt_size, fmt_bar=fmt_bar, FILE_EMOJI=FILE_EMOJI)

@backup_bp.route('/queue')
def queue():
    conn = get_db()
    c = conn.cursor()
    
    page = request.args.get('page', 1, type=int)
    per_page = 50
    offset = (page - 1) * per_page
    
    total = c.execute("SELECT COUNT(*) FROM queue_items").fetchone()[0]
    
    items = []
    for row in c.execute("""
        SELECT qi.*, qp.worker_type, ap.progress, ap.speed, ap.stage,
               cn.name as chat_name, t.topic_name
        FROM queue_items qi
        LEFT JOIN queue_processing qp ON qi.key = qp.key
        LEFT JOIN active_progress ap ON qi.key = ap.key
        LEFT JOIN chat_names cn ON qi.chat_id = cn.chat_id
        LEFT JOIN topics t ON qi.chat_id = t.chat_id AND qi.topic_id = t.topic_id
        ORDER BY qi.created_at DESC
        LIMIT ? OFFSET ?
    """, (per_page, offset)):
        items.append(dict(row))
    
    status_counts = {}
    for row in c.execute("SELECT status, COUNT(*) as cnt FROM queue_items GROUP BY status"):
        status_counts[row['status']] = row['cnt']
    
    conn.close()
    total_pages = max(1, (total + per_page - 1) // per_page)
    
    return render_template('queue.html',
        items=items, status_counts=status_counts,
        page=page, total_pages=total_pages, total=total,
        fmt_size=fmt_size)

@backup_bp.route('/history')
def history():
    conn = get_db()
    c = conn.cursor()
    
    page = request.args.get('page', 1, type=int)
    per_page = 50
    offset = (page - 1) * per_page
    
    total = c.execute("SELECT COUNT(*) FROM history").fetchone()[0]
    
    # Группируем по message_id
    rows = c.execute("SELECT * FROM history ORDER BY timestamp DESC LIMIT ? OFFSET ?", (per_page * 3, offset)).fetchall()
    
    grouped = {}
    for row in rows:
        item = dict(row)
        key = f"{item['chat_id']}_{item['message_id']}"
        ts = item.get('timestamp')
        if ts and ts > 1000000000:
            from datetime import datetime
            item['date_str'] = datetime.fromtimestamp(ts).strftime('%d.%m.%Y %H:%M:%S')
        else:
            item['date_str'] = str(ts)
        
        if key not in grouped:
            item['statuses'] = [item['status']]
            grouped[key] = item
        else:
            if item['status'] not in grouped[key]['statuses']:
                grouped[key]['statuses'].append(item['status'])
                # Сортируем в порядке: queued -> downloaded -> compressed -> uploaded
                order = {'queued': 0, 'downloaded': 1, 'compressed': 2, 'uploaded': 3, 'skipped': 4, 'error': 5}
                grouped[key]['statuses'].sort(key=lambda x: order.get(x, 99))
            # Берём compressed_size из compressed, остальное — свежее
            if item['status'] == 'compressed' and item.get('compressed_size', 0) > 0:
                grouped[key]['compressed_size'] = item['compressed_size']
            if item['timestamp'] > grouped[key]['timestamp']:
                for field in ['date_str', 'stage', 'error']:
                    grouped[key][field] = item[field]
            # size всегда из downloaded/queued (оригинал), compressed_size из compressed
            if item['status'] in ('downloaded', 'queued') and item.get('size', 0) > 0:
                grouped[key]['size'] = item['size']
    
    # Сортируем по времени
    items = sorted(grouped.values(), key=lambda x: x['timestamp'], reverse=True)[:per_page]
    
    conn.close()
    total_pages = max(1, (total + per_page - 1) // per_page)
    
    return render_template('history.html',
        items=items, page=page, total_pages=total_pages,
        fmt_size=fmt_size)

@backup_bp.route('/logs')
def logs():
    log_type = request.args.get('type', 'backup')
    page = request.args.get('page', 1, type=int)
    per_page = 100
    
    if log_type == 'web':
        all_lines = read_log(WEB_LOG_FILE, 2000)
    else:
        all_lines = read_log(LOG_FILE, 5000)
    
    total_lines = len(all_lines)
    total_pages = max(1, (total_lines + per_page - 1) // per_page)
    # page 1 = самые свежие (конец), page N = старее
    start = total_lines - (page * per_page)
    if start < 0:
        start = 0
    end = start + per_page
    if end > total_lines:
        end = total_lines
    content = all_lines[start:end]
    
    return render_template('logs.html',
        content=content, log_type=log_type,
        page=page, total_pages=total_pages)

@backup_bp.route('/errors')
def errors_view():
    page = request.args.get('page', 1, type=int)
    per_page = 50
    conn = get_db()
    c = conn.cursor()
    file_rows = c.execute("SELECT * FROM file_errors ORDER BY timestamp DESC LIMIT 300").fetchall()
    sys_errs = [dict(r) for r in c.execute("SELECT * FROM system_errors ORDER BY timestamp DESC LIMIT 100")]
    
    # Группируем ошибки файлов, убираем дубликаты
    from datetime import datetime
    grouped_files = {}
    for row in file_rows:
        item = dict(row)
        key = f"{item['chat_id']}_{item['message_id']}"
        ts = item.get('timestamp')
        item['date_str'] = datetime.fromtimestamp(ts).strftime('%d.%m.%Y %H:%M:%S') if ts and ts > 1000000000 else str(ts)
        err_tuple = (item['stage'], item['error'][:100])  # ключ уникальности
        if key not in grouped_files:
            item['errors'] = [{'stage': item['stage'], 'error': item['error']}]
            item['_seen'] = {err_tuple}
            grouped_files[key] = item
        else:
            if err_tuple not in grouped_files[key]['_seen']:
                grouped_files[key]['_seen'].add(err_tuple)
                grouped_files[key]['errors'].append({'stage': item['stage'], 'error': item['error']})
    
    file_errs = sorted(grouped_files.values(), key=lambda x: x['timestamp'], reverse=True)
    total = len(file_errs)
    total_pages = max(1, (total + per_page - 1) // per_page)
    offset = (page - 1) * per_page
    file_errs = file_errs[offset:offset + per_page]
    for f in file_errs: f.pop('_seen', None)
    conn.close()
    return render_template('errors.html', file_errs=file_errs, sys_errs=sys_errs, page=page, total_pages=total_pages)

@backup_bp.route('/chats')
def chats():
    conn = get_db()
    c = conn.cursor()
    chat_ids = get_chat_ids_from_settings()
    
    chat_data = []
    for cid in chat_ids:
        name_row = c.execute("SELECT name FROM chat_names WHERE chat_id=?", (cid,)).fetchone()
        name = name_row['name'] if name_row else f"Chat {cid}"
        stats = dict(c.execute("SELECT * FROM chat_stats WHERE chat_id=?", (cid,)).fetchone() or {})
        
        scan = dict(c.execute("SELECT * FROM scan_progress WHERE chat_id=?", (cid,)).fetchone() or {})
        
        chat_data.append({
            'id': cid, 'name': name, 'stats': stats, 'topics_count': c.execute('SELECT COUNT(*) FROM topics WHERE chat_id=?', (cid,)).fetchone()[0], 'scan': scan
        })
    
    conn.close()
    return render_template('chats.html', chats=chat_data, fmt_size=fmt_size, running=is_running())

@backup_bp.route('/chat/<path:chat_id>')
def chat_detail(chat_id):
    chat_id = int(chat_id)
    conn = get_db()
    c = conn.cursor()
    
    name_row = c.execute("SELECT name FROM chat_names WHERE chat_id=?", (chat_id,)).fetchone()
    name = name_row['name'] if name_row else f"Chat {chat_id}"
    stats = dict(c.execute("SELECT * FROM chat_stats WHERE chat_id=?", (chat_id,)).fetchone() or {})
    
    topic_rows = list(c.execute("SELECT * FROM topics WHERE chat_id=? ORDER BY topic_name", (chat_id,)))
    topics = []
    for t in topic_rows:
        t = dict(t)
        tid = t['topic_id']
        t['files_count'] = c.execute("SELECT COUNT(*) FROM files WHERE chat_id=? AND topic_id=?", (chat_id, tid)).fetchone()[0]
        t['uploaded_count'] = c.execute("SELECT COUNT(*) FROM files WHERE chat_id=? AND topic_id=? AND state=?", (chat_id, tid, STATE_UPLOADED)).fetchone()[0]
        t['selected_count'] = c.execute("SELECT COUNT(*) FROM files WHERE chat_id=? AND topic_id=? AND state=?", (chat_id, tid, STATE_SELECTED)).fetchone()[0]
        t['error_count'] = c.execute("SELECT COUNT(*) FROM files WHERE chat_id=? AND topic_id=? AND state=?", (chat_id, tid, STATE_ERROR)).fetchone()[0]
        topics.append(t)
    
    scan = dict(c.execute("SELECT * FROM scan_progress WHERE chat_id=?", (chat_id,)).fetchone() or {})
    
    conn.close()
    return render_template('chat_detail.html',
        chat_id=chat_id, name=name, stats=stats, topics=topics,
        scan=scan, fmt_size=fmt_size)

@backup_bp.route('/api/chat/<path:chat_id>/status')
def chat_status(chat_id):
    """Live status for one chat detail page; read-only polling endpoint."""
    chat_id = int(chat_id)
    conn = get_db()
    c = conn.cursor()

    name_row = c.execute("SELECT name FROM chat_names WHERE chat_id=?", (chat_id,)).fetchone()
    name = name_row['name'] if name_row else f"Chat {chat_id}"
    stats = dict(c.execute("SELECT * FROM chat_stats WHERE chat_id=?", (chat_id,)).fetchone() or {})
    scan = dict(c.execute("SELECT * FROM scan_progress WHERE chat_id=?", (chat_id,)).fetchone() or {})

    topics = []
    topic_rows = list(c.execute(
        "SELECT * FROM topics WHERE chat_id=? ORDER BY topic_name", (chat_id,)
    ))
    for row in topic_rows:
        topic = dict(row)
        topic_id = topic['topic_id']
        topic['files_count'] = c.execute(
            "SELECT COUNT(*) FROM files WHERE chat_id=? AND topic_id=?", (chat_id, topic_id)
        ).fetchone()[0]
        topic['uploaded_count'] = c.execute(
            "SELECT COUNT(*) FROM files WHERE chat_id=? AND topic_id=? AND state=?",
            (chat_id, topic_id, STATE_UPLOADED)
        ).fetchone()[0]
        topic['selected_count'] = c.execute(
            "SELECT COUNT(*) FROM files WHERE chat_id=? AND topic_id=? AND state=?",
            (chat_id, topic_id, STATE_SELECTED)
        ).fetchone()[0]
        topic['error_count'] = c.execute(
            "SELECT COUNT(*) FROM files WHERE chat_id=? AND topic_id=? AND state=?",
            (chat_id, topic_id, STATE_ERROR)
        ).fetchone()[0]
        topics.append(topic)

    conn.close()
    return jsonify({
        'chat_id': chat_id,
        'name': name,
        'stats': stats,
        'scan': scan,
        'scan_active': bool(scan) and not bool(scan.get('completed')),
        'topics': topics
    })


@backup_bp.route('/chat/<path:chat_id>/topic/<int:topic_id>')
def topic_files(chat_id, topic_id):
    chat_id = int(chat_id)
    conn = get_db()
    c = conn.cursor()
    
    name_row = c.execute("SELECT name FROM chat_names WHERE chat_id=?", (chat_id,)).fetchone()
    chat_name = name_row['name'] if name_row else f"Chat {chat_id}"
    topic = dict(c.execute("SELECT * FROM topics WHERE chat_id=? AND topic_id=?", (chat_id, topic_id)).fetchone() or {'topic_name': f'Topic {topic_id}', 'is_selected': False})
    
    type_filter = request.form.get('type', request.args.get('type', 'all'))
    status_filter = request.form.get('status', request.args.get('status', 'all'))
    sort_by = request.form.get('sort', request.args.get('sort', 'date'))
    sort_order = request.form.get('order', request.args.get('order', 'desc'))
    page = request.args.get('page', 1, type=int)
    per_page = 30
    
    query = "SELECT * FROM files WHERE chat_id=? AND topic_id=?"
    params = [chat_id, topic_id]
    
    if type_filter != 'all':
        query += " AND file_type=?"
        params.append(type_filter)
    
    state_map = {'uploaded': STATE_UPLOADED, 'new': STATE_NEW, 'selected': STATE_SELECTED, 'error': STATE_ERROR, 'skipped': STATE_SKIPPED, 'unloaded': STATE_UNLOADED}
    if status_filter in state_map:
        query += " AND state=?"
        params.append(state_map[status_filter])
    elif status_filter == 'unuploaded':
        query += " AND state IN (?,?,?)"
        params.extend([STATE_UNLOADED, STATE_NEW, STATE_ERROR])
    
    sort_map = {'date': 'timestamp', 'name': 'filename', 'size': 'size'}
    order = 'DESC' if sort_order == 'desc' else 'ASC'
    query += f" ORDER BY {sort_map.get(sort_by, 'timestamp')} {order}"
    
    total = c.execute(f"SELECT COUNT(*) FROM ({query})", params).fetchone()[0]
    total_pages = max(1, (total + per_page - 1) // per_page)
    offset = (page - 1) * per_page
    
    files = [dict(row) for row in c.execute(query + " LIMIT ? OFFSET ?", params + [per_page, offset])]
    
    stats = {
        'total': c.execute("SELECT COUNT(*) FROM files WHERE chat_id=? AND topic_id=?", (chat_id, topic_id)).fetchone()[0],
        'uploaded': c.execute("SELECT COUNT(*) FROM files WHERE chat_id=? AND topic_id=? AND state=?", (chat_id, topic_id, STATE_UPLOADED)).fetchone()[0],
        'selected': c.execute("SELECT COUNT(*) FROM files WHERE chat_id=? AND topic_id=? AND state=?", (chat_id, topic_id, STATE_SELECTED)).fetchone()[0],
        'error': c.execute("SELECT COUNT(*) FROM files WHERE chat_id=? AND topic_id=? AND state=?", (chat_id, topic_id, STATE_ERROR)).fetchone()[0],
        'new': c.execute("SELECT COUNT(*) FROM files WHERE chat_id=? AND topic_id=? AND state=?", (chat_id, topic_id, STATE_NEW)).fetchone()[0],
        'unloaded': c.execute("SELECT COUNT(*) FROM files WHERE chat_id=? AND topic_id=? AND state=?", (chat_id, topic_id, STATE_UNLOADED)).fetchone()[0],
    }
    
    conn.close()
    
    # Ищем реальный путь на диске
    # Match the exact path normalization used by YandexUploader; otherwise
    # names containing reserved characters or long names produce broken links.
    disk_path = _build_topic_disk_path(
        chat_name, topic.get('topic_name')
    )
    disk_paths = [
        f"{disk_path}/{file.get('remote_filename') or file['filename']}"
        for file in files
        if file['state'] in (STATE_UPLOADED, STATE_SKIPPED)
    ]

    return render_template('topic_files.html',
        chat_id=chat_id, topic_id=topic_id,
        chat_name=chat_name, topic=topic, files=files,
        stats=stats, type_filter=type_filter, status_filter=status_filter,
        sort_by=sort_by, sort_order=sort_order,
        page=page, total_pages=total_pages,
        fmt_size=fmt_size, FILE_EMOJI=FILE_EMOJI,
        disk_path=disk_path, disk_paths=disk_paths)

@backup_bp.route('/settings')
def settings():
    conn = get_db()
    c = conn.cursor()
    windows = []
    auto = False
    settings_dict = {}
    try:
        for row in c.execute("SELECT key, value FROM settings"):
            try:
                settings_dict[row['key']] = json.loads(row['value'])
            except (TypeError, ValueError):
                settings_dict[row['key']] = row['value']
        raw_windows = settings_dict.get('windows', [])
        windows = [
            window for window in raw_windows
            if isinstance(window, dict)
            and isinstance(window.get('start'), str)
            and isinstance(window.get('end'), str)
        ] if isinstance(raw_windows, list) else []
        raw_auto = settings_dict.get('auto_backup_enabled', False)
        auto = raw_auto if isinstance(raw_auto, bool) else str(raw_auto).lower() in ('1', 'true', 'yes', 'on')
    except sqlite3.Error:
        app.logger.exception("Не удалось загрузить настройки веб-панели")
    finally:
        conn.close()
    editable_fields = [
        ('paths', 'download_dir', 'Папка загрузок', 'text', None, None),
        ('paths', 'logs_dir', 'Папка логов', 'text', None, None),
        ('paths', 'sessions_dir', 'Папка сессий', 'text', None, None),
        ('upload', 'base_path', 'Путь на Яндекс.Диске', 'text', None, None),
        ('download', 'max_concurrent', 'Макс. загрузок', 'number', 1, 8),
        ('download', 'min_concurrent', 'Мин. загрузок', 'number', 1, 8),
        ('download', 'max_concurrent_max', 'Предел загрузок', 'number', 1, 12),
        ('download', 'rate_limit_calls', 'Запросов Telegram за интервал', 'number', 1, 1000),
        ('download', 'rate_limit_period', 'Интервал Telegram (сек)', 'number', 1, 3600),
        ('upload', 'max_concurrent_uploads', 'Макс. выгрузок', 'number', 1, 16),
        ('upload', 'min_free_space_mb', 'Свободное место (MB)', 'number', 0, 1048576),
        ('upload', 'rate_limit_calls', 'Запросов Яндекс.Диска', 'number', 1, 1000),
        ('upload', 'rate_limit_period', 'Интервал Яндекс.Диска (сек)', 'number', 1, 3600),
        ('upload', 'upload_timeout', 'Таймаут выгрузки (сек)', 'number', 5, 600),
        ('queue', 'check_workers', 'Проверяющих', 'number', 1, 64),
        ('queue', 'download_workers', 'Скачивающих', 'number', 1, 32),
        ('queue', 'photo_workers', 'Фото-воркеров', 'number', 1, 16),
        ('queue', 'video_workers', 'Видео-воркеров', 'number', 1, 8),
        ('queue', 'upload_workers', 'Выгружающих', 'number', 1, 32),
        ('compression', 'photo_compression_enabled', 'Сжимать фото', 'checkbox', None, None),
        ('compression', 'video_compression_enabled', 'Сжимать видео', 'checkbox', None, None),
        ('compression', 'min_photo_size_kb', 'Мин. размер фото (KB)', 'number', 0, 1048576),
        ('compression', 'image_quality', 'Качество JPEG', 'number', 1, 100),
        ('compression', 'convert_heic', 'Конвертировать HEIC', 'checkbox', None, None),
        ('compression', 'min_video_size_mb', 'Мин. размер видео (MB)', 'number', 0, 1048576),
        ('compression', 'min_video_duration', 'Мин. длительность видео (сек)', 'number', 0, 86400),
        ('compression', 'video_crf', 'CRF видео', 'number', 0, 51),
        ('compression', 'video_threads', 'Потоки видео', 'number', 1, 32),
        ('compression', 'photo_processes', 'Процессы фото', 'number', 1, 32),
        ('compression', 'video_cpu_limit', 'Лимит CPU видео (%)', 'number', 1, 100),
        ('compression', 'use_cpulimit', 'Ограничивать CPU', 'checkbox', None, None),
        ('compression', 'skip_efficient_codecs', 'Пропускать эффективные кодеки', 'checkbox', None, None),
        ('compression', 'low_priority', 'Низкий приоритет обработки', 'checkbox', None, None),
        ('telegram_client', 'topics_cache_ttl', 'Кэш тем (сек)', 'number', 0, 604800),
        ('telegram_client', 'dialogs_cache_ttl', 'Кэш диалогов (сек)', 'number', 0, 86400),
        ('telegram_client', 'rate_limit_calls', 'Запросов Telegram-клиента', 'number', 1, 1000),
        ('telegram_client', 'rate_limit_period', 'Интервал Telegram-клиента (сек)', 'number', 1, 3600),
        ('telegram_client', 'min_concurrent_downloads', 'Мин. загрузок Telegram', 'number', 1, 16),
        ('telegram_client', 'max_concurrent_downloads', 'Параллельные загрузки Telegram', 'number', 1, 16),
        ('telegram_client', 'max_concurrent_downloads_max', 'Предел загрузок Telegram', 'number', 1, 24),
    ]
    field_rows = []
    for group, key, label, kind, minimum, maximum in editable_fields:
        current_group = settings_dict.get(group, {})
        defaults = getattr(DatabaseManager, f'DEFAULT_{group.upper()}', {})
        value = current_group.get(key, defaults.get(key, '')) if isinstance(current_group, dict) else defaults.get(key, '')
        field_rows.append({
            'group': group, 'key': key, 'label': label, 'kind': kind,
            'min': minimum, 'max': maximum, 'value': value,
        })
    db_backup_settings = settings_dict.get('db_backup', {})
    db_backup_keep = 10
    if isinstance(db_backup_settings, dict):
        try:
            db_backup_keep = max(1, min(50, int(db_backup_settings.get('keep_count', 10))))
        except (TypeError, ValueError, OverflowError):
            db_backup_keep = 10
    backup_dir = Path(DB_BACKUP_DIR)
    last_backup_path = latest_local_backup(backup_dir)
    last_db_backup = (
        datetime.fromtimestamp(last_backup_path.stat().st_mtime).strftime('%d.%m.%Y %H:%M')
        if last_backup_path else None
    )
    db_backup_count = local_backup_count(backup_dir)
    return render_template('settings.html',
        windows=windows, auto=auto, settings=settings_dict,
        editable_fields=field_rows, running=is_running(),
        db_backup_keep=db_backup_keep, last_db_backup=last_db_backup,
        db_backup_count=db_backup_count)


@backup_bp.route('/settings/db-backup', methods=['POST'])
def create_db_backup():
    """Создаёт ручную проверенную копию SQLite без вмешательства в активный backup/scan."""
    lock_fd = acquire_instance_lock(LOCK_FILE)
    if lock_fd is None:
        return redirect(url_for('backup.settings', msg='Копирование недоступно: выполняется backup или сканирование'))

    conn = None
    try:
        try:
            keep_count = int(request.form.get('keep_count', '10'))
        except (TypeError, ValueError, OverflowError):
            raise ValueError('Количество копий должно быть числом от 1 до 50')
        if not 1 <= keep_count <= 50:
            raise ValueError('Количество копий должно быть от 1 до 50')

        conn = get_db()
        now = time.time()
        active_queue = conn.execute(
            "SELECT COUNT(*) FROM queue_processing WHERE updated_at > ?",
            (now - 120,)
        ).fetchone()[0]
        active_scan = conn.execute(
            "SELECT COUNT(*) FROM scan_progress WHERE completed=0 AND updated_at > ?",
            (now - 300,)
        ).fetchone()[0]
        if active_queue or active_scan:
            return redirect(url_for(
                'backup.settings',
                msg='Копирование недоступно: ещё выполняется обработка очереди или сканирование'
            ))

        try:
            upload_settings_row = conn.execute(
                "SELECT value FROM settings WHERE key='upload'"
            ).fetchone()
            upload_settings = json.loads(upload_settings_row['value']) if upload_settings_row else {}
        except (TypeError, ValueError):
            upload_settings = {}
        if not isinstance(upload_settings, dict):
            upload_settings = {}

        backup_settings_row = conn.execute(
            "SELECT value FROM settings WHERE key='db_backup'"
        ).fetchone()
        try:
            saved_backup_settings = (
                json.loads(backup_settings_row['value']) if backup_settings_row else {}
            )
        except (TypeError, ValueError):
            saved_backup_settings = {}
        if not isinstance(saved_backup_settings, dict) or saved_backup_settings.get('keep_count') != keep_count:
            conn.execute(
                "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
                ('db_backup', json.dumps({'keep_count': keep_count}), now)
            )
            conn.commit()
        conn.close()
        conn = None

        remote_base = str(upload_settings.get('base_path') or YA_BASE_PATH).rstrip('/')
        remote_dir = remote_base + '/database_backups'
        result = create_database_backup(
            DB_PATH, DB_BACKUP_DIR, YA_TOKEN, remote_dir, keep_count
        )
        if result['created']:
            message = f"Копия БД создана и проверена: {fmt_size(result['size'])}"
        else:
            message = "Содержимое БД не изменилось: новая копия не потребовалась"
        if result['warnings']:
            message += "; " + '; '.join(result['warnings'])
        return redirect(url_for('backup.settings', msg=message))
    except ValueError as error:
        return redirect(url_for('backup.settings', msg=str(error)))
    except Exception:
        logger.exception("Не удалось создать резервную копию БД")
        return redirect(url_for(
            'backup.settings',
            msg='Не удалось создать или загрузить копию БД. Локальный снимок, если он создан, сохранён.'
        ))
    finally:
        if conn is not None:
            conn.close()
        release_instance_lock(lock_fd)


@backup_bp.route('/settings/save', methods=['POST'])
def save_settings():
    lock_fd = acquire_instance_lock(LOCK_FILE)
    if lock_fd is None:
        return redirect(url_for('backup.settings', msg='Настройки нельзя менять во время бэкапа или сканирования'))

    numeric_ranges = {
        ('download', 'max_concurrent'): (1, 8),
        ('download', 'min_concurrent'): (1, 8),
        ('download', 'max_concurrent_max'): (1, 12),
        ('download', 'rate_limit_calls'): (1, 1000),
        ('download', 'rate_limit_period'): (1, 3600),
        ('upload', 'max_concurrent_uploads'): (1, 16),
        ('upload', 'min_free_space_mb'): (0, 1048576),
        ('upload', 'rate_limit_calls'): (1, 1000),
        ('upload', 'rate_limit_period'): (1, 3600),
        ('upload', 'upload_timeout'): (5, 600),
        ('queue', 'check_workers'): (1, 64),
        ('queue', 'download_workers'): (1, 32),
        ('queue', 'photo_workers'): (1, 16),
        ('queue', 'video_workers'): (1, 8),
        ('queue', 'upload_workers'): (1, 32),
        ('compression', 'min_photo_size_kb'): (0, 1048576),
        ('compression', 'image_quality'): (1, 100),
        ('compression', 'min_video_size_mb'): (0, 1048576),
        ('compression', 'min_video_duration'): (0, 86400),
        ('compression', 'video_crf'): (0, 51),
        ('compression', 'video_threads'): (1, 32),
        ('compression', 'photo_processes'): (1, 32),
        ('compression', 'video_cpu_limit'): (1, 100),
        ('telegram_client', 'topics_cache_ttl'): (0, 604800),
        ('telegram_client', 'dialogs_cache_ttl'): (0, 86400),
        ('telegram_client', 'rate_limit_calls'): (1, 1000),
        ('telegram_client', 'rate_limit_period'): (1, 3600),
        ('telegram_client', 'min_concurrent_downloads'): (1, 16),
        ('telegram_client', 'max_concurrent_downloads'): (1, 16),
        ('telegram_client', 'max_concurrent_downloads_max'): (1, 24),
    }
    text_fields = {
        ('paths', 'download_dir'), ('paths', 'logs_dir'), ('paths', 'sessions_dir'),
        ('upload', 'base_path'),
    }
    bool_fields = {
        ('compression', 'photo_compression_enabled'), ('compression', 'video_compression_enabled'),
        ('compression', 'convert_heic'), ('compression', 'use_cpulimit'),
        ('compression', 'skip_efficient_codecs'), ('compression', 'low_priority'),
    }
    conn = None
    try:
        conn = get_db()
        conn.execute("BEGIN IMMEDIATE")
        groups = {}
        for group, key in text_fields | set(numeric_ranges) | bool_fields:
            row = conn.execute("SELECT value FROM settings WHERE key=?", (group,)).fetchone()
            try:
                current = json.loads(row['value']) if row else {}
            except (TypeError, ValueError):
                current = {}
            groups[group] = current if isinstance(current, dict) else {}

        for group, key in text_fields:
            value = request.form.get(f'setting__{group}__{key}', '').strip()
            if not value or len(value) > 512 or any(ord(char) < 32 for char in value):
                raise ValueError('Некорректное значение пути')
            if group == 'upload' and ('..' in value.split('/') or not value.startswith('/')):
                raise ValueError('Путь на Яндекс.Диске должен быть абсолютным и без ..')
            groups[group][key] = value

        for (group, key), (minimum, maximum) in numeric_ranges.items():
            raw = request.form.get(f'setting__{group}__{key}', '').strip()
            value = int(raw)
            if not minimum <= value <= maximum:
                raise ValueError(f'Недопустимое значение параметра {key}')
            groups[group][key] = value

        for group, key in bool_fields:
            groups[group][key] = request.form.get(f'setting__{group}__{key}') == '1'

        if groups['download']['min_concurrent'] > groups['download']['max_concurrent_max']:
            raise ValueError('Мин. загрузок не может превышать верхний предел')
        if groups['download']['max_concurrent'] > groups['download']['max_concurrent_max']:
            raise ValueError('Макс. загрузок не может превышать верхний предел')
        if groups['telegram_client']['min_concurrent_downloads'] > groups['telegram_client']['max_concurrent_downloads_max']:
            raise ValueError('Мин. загрузок Telegram не может превышать верхний предел')
        if groups['telegram_client']['max_concurrent_downloads'] > groups['telegram_client']['max_concurrent_downloads_max']:
            raise ValueError('Макс. загрузок Telegram не может превышать верхний предел')

        now = time.time()
        for group, values in groups.items():
            conn.execute(
                "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
                (group, json.dumps(values), now)
            )
        conn.commit()
    except (ValueError, TypeError):
        if conn is not None:
            conn.rollback()
        return redirect(url_for('backup.settings', msg='Настройки не сохранены: проверьте значения и допустимые диапазоны'))
    except Exception:
        if conn is not None:
            conn.rollback()
        logger.exception("Не удалось сохранить настройки")
        return redirect(url_for('backup.settings', msg='Не удалось сохранить настройки'))
    finally:
        if conn is not None:
            conn.close()
        release_instance_lock(lock_fd)
    return redirect(url_for('backup.settings', msg='Настройки сохранены'))

# ==================== ДЕЙСТВИЯ ====================

@backup_bp.route('/start', methods=['POST'])
def start_backup():
    if not is_running():
        subprocess.Popen(
            [PYTHON, MAIN_PY],
            cwd=PROJECT_DIR,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
    return redirect(url_for('backup.dashboard'))

@backup_bp.route('/stop', methods=['POST'])
def stop_backup():
    signal_owned_main(PID_FILE, MAIN_PY, signal.SIGTERM)
    return redirect(url_for('backup.dashboard'))

@backup_bp.route('/force_kill', methods=['POST'])
def force_kill():
    signal_owned_main(PID_FILE, MAIN_PY, signal.SIGKILL)
    return redirect(url_for('backup.dashboard'))

@backup_bp.route('/clear_queue', methods=['POST'])
def clear_queue():
    if is_running():
        return redirect(url_for(
            'backup.dashboard',
            msg='Остановите резервное копирование перед очисткой очереди'
        ))
    lock_fd = acquire_instance_lock(LOCK_FILE)
    if lock_fd is None:
        return redirect(url_for('backup.dashboard', msg='Процесс запускается; очистка отменена'))
    try:
        conn = get_db()
        try:
            conn.execute("DELETE FROM queue_items")
            conn.execute("DELETE FROM queue_processing")
            conn.execute("DELETE FROM queue_retry")
            conn.execute("DELETE FROM active_progress")
            conn.commit()
        finally:
            conn.close()
    finally:
        release_instance_lock(lock_fd)
    return redirect(url_for('backup.dashboard'))

def _normalize_project_path(path):
    if not path:
        return None
    if not os.path.isabs(path):
        path = os.path.join(PROJECT_DIR, path)
    return os.path.abspath(path)


def _is_protected_cleanup_path(candidate, protected_paths):
    candidate = _normalize_project_path(candidate)
    if not candidate:
        return False
    for protected in protected_paths:
        protected = _normalize_project_path(protected)
        if not protected:
            continue
        if (
            candidate == protected
            or candidate.startswith(protected + os.sep)
            or candidate.startswith(protected + '.')
        ):
            return True
    return False


@backup_bp.route('/cleanup_temp', methods=['POST'])
def cleanup_temp():
    """Удаляет только временные файлы, не используемые очередью."""
    lock_fd = acquire_instance_lock(LOCK_FILE)
    if lock_fd is None:
        return redirect(url_for('backup.dashboard', msg='Очистка доступна только при остановленном backup/scan'))
    download_dir = _download_dir_path()
    conn = None
    try:
        conn = get_db()
        rows = conn.execute(
            "SELECT local_path, compressed_path FROM queue_items"
        ).fetchall()
        protected_paths = {
            path for row in rows
            for path in (row["local_path"], row["compressed_path"])
            if path
        }
        deleted = cleanup_temp_files(download_dir, protected_paths, base_dir=PROJECT_DIR)
    except Exception:
        logger.exception("Не удалось определить файлы очереди; очистка отменена")
        return redirect(url_for('backup.dashboard', msg='Очистка отменена: не удалось проверить очередь'))
    finally:
        if conn is not None:
            conn.close()
        release_instance_lock(lock_fd)

    return redirect(url_for('backup.dashboard', msg=f'Удалено {deleted} временных файлов'))


@backup_bp.route('/clear_errors', methods=['POST'])
def clear_errors():
    conn = get_db()
    conn.execute("DELETE FROM file_errors")
    conn.execute("DELETE FROM system_errors")
    conn.commit()
    conn.close()
    return redirect(url_for('backup.errors_view'))

@backup_bp.route('/reset_all_stats', methods=['POST'])
def reset_all_stats():
    if is_running():
        return redirect(url_for(
            'backup.dashboard',
            msg='Остановите резервное копирование перед полным сбросом'
        ))
    lock_fd = acquire_instance_lock(LOCK_FILE)
    if lock_fd is None:
        return redirect(url_for('backup.dashboard', msg='Процесс запускается; сброс отменён'))
    try:
        conn = get_db()
        try:
            tables = ['chat_names', 'topics', 'files', 'chat_stats', 'scan_progress', 'history', 'file_errors', 'system_errors', 'stage_stats', 'queue_items', 'queue_processing', 'queue_retry', 'active_progress']
            for table in tables:
                conn.execute("DELETE FROM " + table)
            conn.execute("UPDATE settings SET value='[]', updated_at=? WHERE key='chat_ids'", (time.time(),))
            conn.execute("INSERT OR REPLACE INTO app_state (key, value, updated_at) VALUES ('selected_snapshot', '0', ?)", (time.time(),))
            conn.execute(
                "INSERT OR REPLACE INTO app_state (key, value, updated_at) VALUES ('session_stats', ?, ?)",
                (json.dumps({'uploaded': 0, 'downloaded': 0, 'compressed': 0, 'checked': 0, 'skipped': 0}), time.time())
            )
            conn.commit()
        finally:
            conn.close()
    finally:
        release_instance_lock(lock_fd)
    return redirect(url_for('backup.dashboard'))

@backup_bp.route('/chat/<path:chat_id>/delete', methods=['POST'])
def delete_chat(chat_id):
    if is_running():
        return redirect(url_for(
            'backup.chats',
            msg='Остановите резервное копирование перед удалением чата'
        ))
    try:
        chat_id = int(chat_id)
    except (TypeError, ValueError):
        abort(404)
    lock_fd = acquire_instance_lock(LOCK_FILE)
    if lock_fd is None:
        return redirect(url_for('backup.chats', msg='Процесс запускается; удаление отменено'))
    conn = None
    try:
        conn = get_db()
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT uploaded, compressed, saved_bytes, total_bytes "
            "FROM chat_stats WHERE chat_id=?",
            (chat_id,)
        ).fetchone()
        uploaded, compressed, saved_bytes, total_bytes = (
            (row['uploaded'], row['compressed'], row['saved_bytes'], row['total_bytes'])
            if row else (0, 0, 0, 0)
        )

        downloaded = conn.execute(
            "SELECT COUNT(*) FROM history WHERE chat_id=? AND status='downloaded'", (chat_id,)
        ).fetchone()[0]
        from_cache = conn.execute(
            "SELECT COUNT(*) FROM history WHERE chat_id=? AND status='downloaded' AND details LIKE '%\"from_cache\": true%'",
            (chat_id,)
        ).fetchone()[0]
        skipped = conn.execute(
            "SELECT COUNT(*) FROM history WHERE chat_id=? AND status='skipped'", (chat_id,)
        ).fetchone()[0]
        compress_skipped = conn.execute(
            "SELECT COUNT(*) FROM history WHERE chat_id=? AND status='compressed' "
            "AND (size <= 0 OR ((size - compressed_size) * 100.0 / size) < 5)",
            (chat_id,)
        ).fetchone()[0]

        # Explicit child cleanup remains safe even when old databases have FK
        # constraints disabled or were created by a legacy build.
        for table in ('queue_processing', 'queue_retry', 'active_progress'):
            conn.execute(
                f"DELETE FROM {table} WHERE key LIKE ?",
                (f"{chat_id}:%",)
            )
        for table in (
            'queue_items', 'files', 'topics', 'chat_names', 'chat_stats',
            'scan_progress', 'history', 'file_errors'
        ):
            conn.execute(f"DELETE FROM {table} WHERE chat_id=?", (chat_id,))

        now = time.time()
        if uploaded > 0:
            conn.execute(
                "UPDATE stage_stats SET processed=MAX(0,processed-?), "
                "success=MAX(0,success-?), updated_at=? WHERE stage='upload'",
                (uploaded, uploaded, now)
            )
        if compress_skipped > 0 or compressed > 0 or saved_bytes > 0:
            conn.execute(
                "UPDATE stage_stats SET processed=MAX(0,processed-?), "
                "saved_bytes=MAX(0,saved_bytes-?), skipped=MAX(0,skipped-?), updated_at=? "
                "WHERE stage='compress'",
                (compressed, saved_bytes, compress_skipped, now)
            )
        if downloaded > 0 or from_cache > 0:
            conn.execute(
                "UPDATE stage_stats SET processed=MAX(0,processed-?), "
                "from_cache=MAX(0,from_cache-?), updated_at=? WHERE stage='download'",
                (downloaded, from_cache, now)
            )
        if skipped > 0:
            conn.execute(
                "UPDATE stage_stats SET processed=MAX(0,processed-?), "
                "skipped=MAX(0,skipped-?), updated_at=? WHERE stage='check'",
                (skipped, skipped, now)
            )

        row = conn.execute(
            "SELECT value FROM settings WHERE key='chat_ids'"
        ).fetchone()
        if row:
            try:
                chat_ids = json.loads(row['value'])
            except (TypeError, ValueError):
                chat_ids = []
            filtered_chat_ids = []
            for value in chat_ids if isinstance(chat_ids, list) else []:
                try:
                    if int(value) != chat_id:
                        filtered_chat_ids.append(int(value))
                except (TypeError, ValueError):
                    continue
            chat_ids = filtered_chat_ids
            conn.execute(
                "UPDATE settings SET value=?, updated_at=? WHERE key='chat_ids'",
                (json.dumps(chat_ids), now)
            )

        remaining = conn.execute("SELECT COUNT(*) FROM chat_names").fetchone()[0]
        if remaining == 0:
            conn.execute(
                "INSERT OR REPLACE INTO app_state (key,value,updated_at) VALUES (?,?,?)",
                ('selected_snapshot', json.dumps(0), now)
            )
        conn.commit()
    except Exception:
        if conn is not None:
            conn.rollback()
        raise
    finally:
        if conn is not None:
            conn.close()
        release_instance_lock(lock_fd)
    return redirect(url_for('backup.chats'))

@backup_bp.route('/chat/<path:chat_id>/reset_errors', methods=['POST'])
def reset_chat_errors(chat_id):
    chat_id = int(chat_id)
    conn = get_db()
    conn.execute("UPDATE files SET state=?, attempts=0, last_error=NULL WHERE chat_id=? AND state=?", (STATE_UNLOADED, chat_id, STATE_ERROR))
    conn.execute(
        """DELETE FROM queue_retry
           WHERE key IN (SELECT key FROM queue_items WHERE chat_id=? AND status=?)""",
        (chat_id, STATUS_FAILED)
    )
    conn.execute(
        """DELETE FROM active_progress
           WHERE key IN (SELECT key FROM queue_items WHERE chat_id=? AND status=?)""",
        (chat_id, STATUS_FAILED)
    )
    conn.execute(
        "DELETE FROM queue_items WHERE chat_id=? AND status=?",
        (chat_id, STATUS_FAILED)
    )
    conn.execute("UPDATE chat_stats SET errors=0 WHERE chat_id=?", (chat_id,))
    conn.commit()
    conn.close()
    return redirect(url_for('backup.chat_detail', chat_id=chat_id))

@backup_bp.route('/chat/<path:chat_id>/refresh_cache', methods=['POST'])
def refresh_cache(chat_id):
    if is_running():
        return redirect(url_for('backup.chat_detail', chat_id=chat_id, msg='Дождитесь завершения backup или другого сканирования'))
    chat_id = int(chat_id)
    subprocess.Popen([PYTHON, MAIN_PY, '--scan-only', '--full-scan', f'--chat-id={chat_id}'],
                    cwd=PROJECT_DIR, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    return redirect(url_for('backup.chat_detail', chat_id=chat_id))

@backup_bp.route('/refresh_all_cache', methods=['POST'])
def refresh_all_cache():
    if is_running():
        return redirect(url_for('backup.chats', msg='Дождитесь завершения backup или другого сканирования'))
    subprocess.Popen([PYTHON, MAIN_PY, '--scan-only', '--full-scan'],
                    cwd=PROJECT_DIR, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    return redirect(url_for('backup.chats'))

@backup_bp.route('/topic/<path:chat_id>/<int:topic_id>/select', methods=['POST'])
def select_topic(chat_id, topic_id):
    chat_id = int(chat_id)
    conn = get_db()
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "UPDATE topics SET is_selected=1 WHERE chat_id=? AND topic_id=?",
            (chat_id, topic_id)
        )
        terminal_cursor = conn.execute(
            "SELECT message_id FROM files WHERE chat_id=? AND topic_id=? AND state IN (?, ?)",
            (chat_id, topic_id, STATE_UPLOADED, STATE_SKIPPED)
        )
        terminal_ids = [row["message_id"] for row in terminal_cursor.fetchall()]
        conn.execute(
            "UPDATE files SET state=? WHERE chat_id=? AND topic_id=? AND state != ?",
            (STATE_SELECTED, chat_id, topic_id, STATE_ERROR)
        )
        conn.execute(
            """DELETE FROM queue_retry
               WHERE key IN (
                   SELECT key FROM queue_items WHERE chat_id=? AND topic_id=?
               )""",
            (chat_id, topic_id)
        )
        conn.execute(
            """UPDATE queue_items
               SET status=?, attempts=0, last_error=NULL,
                   last_attempt_time=NULL, updated_at=?
               WHERE chat_id=? AND topic_id=?
               AND (status=? OR (
                   status=? AND EXISTS (
                       SELECT 1 FROM files
                       WHERE files.chat_id=queue_items.chat_id
                         AND queue_items.key=CAST(files.chat_id AS TEXT) || ':' || CAST(files.message_id AS TEXT)
                         AND files.state != ?
                   )
               ))""",
            (STATUS_PENDING_CHECK, time.time(), chat_id, topic_id,
             STATUS_COMPLETED, STATUS_FAILED, STATE_ERROR)
        )
        for message_id in terminal_ids:
            key = f"{chat_id}:{message_id}"
            conn.execute(
                "UPDATE files SET md5=NULL, force_overwrite=1 WHERE chat_id=? AND message_id=?",
                (chat_id, message_id)
            )
            conn.execute(
                "UPDATE queue_items SET local_path='', compressed_path='' WHERE key=?",
                (key,)
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return redirect(url_for('backup.chat_detail', chat_id=chat_id))

@backup_bp.route('/topic/<path:chat_id>/<int:topic_id>/deselect', methods=['POST'])
def deselect_topic(chat_id, topic_id):
    chat_id = int(chat_id)
    conn = get_db()
    conn.execute("UPDATE topics SET is_selected=0 WHERE chat_id=? AND topic_id=?", (chat_id, topic_id))
    conn.execute("UPDATE files SET state=?, force_overwrite=0 WHERE chat_id=? AND topic_id=? AND state=?", (STATE_UNLOADED, chat_id, topic_id, STATE_SELECTED))
    conn.commit()
    conn.close()
    return redirect(url_for('backup.chat_detail', chat_id=chat_id))

@backup_bp.route('/file/<path:chat_id>/<int:message_id>/toggle', methods=['POST'])
def toggle_file(chat_id, message_id):
    chat_id = int(chat_id)
    topic_id = request.args.get('topic_id', 0, type=int)
    conn = get_db()
    try:
        # The state read and all dependent queue/file updates must be one
        # transaction. Otherwise the worker can change the file between the
        # SELECT and UPDATE, and this request can overwrite its newer state.
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT state FROM files WHERE chat_id=? AND message_id=?",
            (chat_id, message_id)
        ).fetchone()
        if row:
            if row['state'] in (STATE_UNLOADED, STATE_NEW, STATE_ERROR, STATE_UPLOADED, STATE_SKIPPED):
                queue_key = f"{chat_id}:{message_id}"
                if row['state'] in (STATE_UPLOADED, STATE_SKIPPED):
                    conn.execute(
                        "UPDATE files SET state=?, md5=NULL, force_overwrite=1 WHERE chat_id=? AND message_id=?",
                        (STATE_SELECTED, chat_id, message_id)
                    )
                    conn.execute(
                        "UPDATE queue_items SET local_path='', compressed_path='' WHERE key=?",
                        (queue_key,)
                    )
                else:
                    conn.execute(
                        "UPDATE files SET state=? WHERE chat_id=? AND message_id=?",
                        (STATE_SELECTED, chat_id, message_id)
                    )
                if row['state'] in (STATE_ERROR, STATE_UPLOADED, STATE_SKIPPED):
                    conn.execute("DELETE FROM queue_retry WHERE key=?", (queue_key,))
                    conn.execute(
                        """UPDATE queue_items
                           SET status=?, attempts=0, last_error=NULL, last_attempt_time=NULL,
                               local_path=CASE WHEN ? THEN '' ELSE local_path END,
                               compressed_path=CASE WHEN ? THEN '' ELSE compressed_path END,
                               updated_at=?
                           WHERE key=? AND status IN (?, ?)""",
                        (STATUS_PENDING_CHECK, row['state'] in (STATE_UPLOADED, STATE_SKIPPED),
                         row['state'] in (STATE_UPLOADED, STATE_SKIPPED), time.time(),
                         queue_key, STATUS_FAILED, STATUS_COMPLETED)
                    )
            elif row['state'] == STATE_SELECTED:
                conn.execute(
                    "UPDATE files SET state=?, force_overwrite=0 WHERE chat_id=? AND message_id=?",
                    (STATE_UNLOADED, chat_id, message_id)
                )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return redirect(request.referrer or url_for('backup.topic_files', chat_id=chat_id, topic_id=topic_id))

@backup_bp.route('/topic/<path:chat_id>/<int:topic_id>/deselect_all', methods=['POST'])
def deselect_all_files(chat_id, topic_id):
    chat_id = int(chat_id)
    conn = get_db()
    conn.execute("UPDATE files SET state=?, force_overwrite=0 WHERE chat_id=? AND topic_id=? AND state=?", (STATE_UNLOADED, chat_id, topic_id, STATE_SELECTED))
    conn.commit()
    conn.close()
    type_filter = request.form.get('type', request.args.get('type', 'all'))
    status_filter = request.form.get('status', request.args.get('status', 'all'))
    sort_by = request.form.get('sort', request.args.get('sort', 'date'))
    sort_order = request.form.get('order', request.args.get('order', 'desc'))
    page = request.form.get('page', request.args.get('page', 1))
    return redirect(url_for('backup.topic_files', chat_id=chat_id, topic_id=topic_id, type=type_filter, status=status_filter, sort=sort_by, order=sort_order, page=page))

@backup_bp.route('/topic/<path:chat_id>/<int:topic_id>/select_new', methods=['POST'])
def select_new_files(chat_id, topic_id):
    chat_id = int(chat_id)
    conn = get_db()
    conn.execute("UPDATE files SET state=? WHERE chat_id=? AND topic_id=? AND state=?", (STATE_SELECTED, chat_id, topic_id, STATE_NEW))
    conn.commit()
    conn.close()
    type_filter = request.form.get('type', request.args.get('type', 'all'))
    status_filter = request.form.get('status', request.args.get('status', 'all'))
    sort_by = request.form.get('sort', request.args.get('sort', 'date'))
    sort_order = request.form.get('order', request.args.get('order', 'desc'))
    page = request.form.get('page', request.args.get('page', 1))
    return redirect(url_for('backup.topic_files', chat_id=chat_id, topic_id=topic_id, type=type_filter, status=status_filter, sort=sort_by, order=sort_order, page=page))

def _select_topic_files(chat_id, topic_id, include_uploaded):
    """Atomically select eligible files and reset terminal queue records."""
    conn = get_db()
    states = [STATE_UNLOADED, STATE_NEW, STATE_ERROR]
    if include_uploaded:
        states.extend((STATE_UPLOADED, STATE_SKIPPED))
    placeholders = ", ".join("?" for _ in states)
    try:
        conn.execute("BEGIN IMMEDIATE")
        rows = conn.execute(
            f"SELECT message_id, state FROM files "
            f"WHERE chat_id=? AND topic_id=? AND state IN ({placeholders})",
            (chat_id, topic_id, *states)
        ).fetchall()
        error_ids = [row["message_id"] for row in rows if row["state"] == STATE_ERROR]
        conn.execute(
            f"UPDATE files SET state=? WHERE chat_id=? AND topic_id=? "
            f"AND state IN ({placeholders})",
            (STATE_SELECTED, chat_id, topic_id, *states)
        )
        now = time.time()
        for row in rows:
            message_id = row["message_id"]
            key = f"{chat_id}:{message_id}"
            conn.execute("DELETE FROM queue_retry WHERE key=?", (key,))
            if row["state"] in (STATE_UPLOADED, STATE_SKIPPED):
                conn.execute(
                    "UPDATE files SET md5=NULL, force_overwrite=1 WHERE chat_id=? AND message_id=?",
                    (chat_id, message_id)
                )
                conn.execute(
                    "UPDATE queue_items SET local_path='', compressed_path='' WHERE key=?",
                    (key,)
                )
            conn.execute(
                """UPDATE queue_items
                   SET status=?, attempts=0, last_error=NULL, last_attempt_time=NULL, updated_at=?
                   WHERE key=? AND status IN (?, ?)""",
                (STATUS_PENDING_CHECK, now, key, STATUS_FAILED, STATUS_COMPLETED)
            )
        if error_ids:
            conn.execute(
                "UPDATE chat_stats SET errors=MAX(0, errors-?) WHERE chat_id=?",
                (len(error_ids), chat_id)
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _redirect_topic_files(chat_id, topic_id):
    type_filter = request.form.get('type', request.args.get('type', 'all'))
    status_filter = request.form.get('status', request.args.get('status', 'all'))
    sort_by = request.form.get('sort', request.args.get('sort', 'date'))
    sort_order = request.form.get('order', request.args.get('order', 'desc'))
    page = request.form.get('page', request.args.get('page', 1))
    return redirect(url_for('backup.topic_files', chat_id=chat_id, topic_id=topic_id,
                             type=type_filter, status=status_filter, sort=sort_by,
                             order=sort_order, page=page))


@backup_bp.route('/topic/<path:chat_id>/<int:topic_id>/select_all', methods=['POST'])
def select_all_topic_files(chat_id, topic_id):
    chat_id = int(chat_id)
    _select_topic_files(chat_id, topic_id, include_uploaded=True)
    return _redirect_topic_files(chat_id, topic_id)


@backup_bp.route('/topic/<path:chat_id>/<int:topic_id>/select_unuploaded', methods=['POST'])
def select_unuploaded_files(chat_id, topic_id):
    chat_id = int(chat_id)
    _select_topic_files(chat_id, topic_id, include_uploaded=False)
    return _redirect_topic_files(chat_id, topic_id)

@backup_bp.route('/topic/<path:chat_id>/<int:topic_id>/reset_errors', methods=['POST'])
def reset_topic_errors(chat_id, topic_id):
    chat_id = int(chat_id)
    conn = get_db()
    conn.execute("UPDATE files SET state=?, attempts=0, last_error=NULL WHERE chat_id=? AND topic_id=? AND state=?", (STATE_UNLOADED, chat_id, topic_id, STATE_ERROR))
    conn.execute(
        """DELETE FROM queue_retry
           WHERE key IN (
               SELECT key FROM queue_items
               WHERE chat_id=? AND topic_id=? AND status=?
           )""",
        (chat_id, topic_id, STATUS_FAILED)
    )
    conn.execute(
        """DELETE FROM active_progress
           WHERE key IN (
               SELECT key FROM queue_items
               WHERE chat_id=? AND topic_id=? AND status=?
           )""",
        (chat_id, topic_id, STATUS_FAILED)
    )
    conn.execute(
        "DELETE FROM queue_items WHERE chat_id=? AND topic_id=? AND status=?",
        (chat_id, topic_id, STATUS_FAILED)
    )
    conn.commit()
    conn.close()
    type_filter = request.form.get('type', request.args.get('type', 'all'))
    status_filter = request.form.get('status', request.args.get('status', 'all'))
    sort_by = request.form.get('sort', request.args.get('sort', 'date'))
    sort_order = request.form.get('order', request.args.get('order', 'desc'))
    page = request.form.get('page', request.args.get('page', 1))
    return redirect(url_for('backup.topic_files', chat_id=chat_id, topic_id=topic_id, type=type_filter, status=status_filter, sort=sort_by, order=sort_order, page=page))

@backup_bp.route('/settings/add_window', methods=['POST'])
def add_window():
    start = request.form.get('start', '').strip()
    end = request.form.get('end', '').strip()

    def parse_minutes(value):
        parts = value.split(':')
        if (
            len(parts) != 2 or len(parts[0]) not in (1, 2) or len(parts[1]) != 2
            or not parts[0].isdigit() or not parts[1].isdigit()
            or not 0 <= int(parts[0]) <= 23 or not 0 <= int(parts[1]) <= 59
        ):
            return None
        return int(parts[0]) * 60 + int(parts[1])

    start_minutes = parse_minutes(start)
    end_minutes = parse_minutes(end)
    if start_minutes is None or end_minutes is None or start_minutes == end_minutes:
        return redirect(url_for('backup.settings'))

    conn = get_db()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT value FROM settings WHERE key='windows'").fetchone()
        try:
            windows = json.loads(row['value']) if row else []
        except (TypeError, ValueError):
            windows = []
        if not isinstance(windows, list):
            windows = []

        duplicate = False
        for window in windows:
            if not isinstance(window, dict):
                continue
            existing_start = parse_minutes(str(window.get('start', '')))
            existing_end = parse_minutes(str(window.get('end', '')))
            if existing_start == start_minutes and existing_end == end_minutes:
                duplicate = True
                break

        if not duplicate:
            windows.append({'start': start, 'end': end})
            conn.execute(
                "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES ('windows', ?, ?)",
                (json.dumps(windows), time.time())
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return redirect(url_for('backup.settings'))

@backup_bp.route('/settings/remove_window/<int:idx>', methods=['POST'])
def remove_window(idx):
    conn = get_db()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT value FROM settings WHERE key='windows'").fetchone()
        try:
            windows = json.loads(row['value']) if row else []
        except (TypeError, ValueError):
            windows = []
        if not isinstance(windows, list):
            windows = []
        if 0 <= idx < len(windows):
            windows.pop(idx)
            conn.execute(
                "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES ('windows', ?, ?)",
                (json.dumps(windows), time.time())
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return redirect(url_for('backup.settings'))

@backup_bp.route('/settings/clear_windows', methods=['POST'])
def clear_windows():
    conn = get_db()
    conn.execute("UPDATE settings SET value='[]', updated_at=? WHERE key='windows'", (time.time(),))
    conn.commit()
    conn.close()
    return redirect(url_for('backup.settings'))

@backup_bp.route('/settings/toggle_auto', methods=['POST'])
def toggle_auto():
    conn = get_db()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT value FROM settings WHERE key='auto_backup_enabled'").fetchone()
        try:
            current = json.loads(row['value']) if row else False
        except (TypeError, ValueError):
            current = False
        if not isinstance(current, bool):
            current = str(current).lower() in ('1', 'true', 'yes', 'on')
        conn.execute(
            "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES ('auto_backup_enabled', ?, ?)",
            (json.dumps(not current), time.time())
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return redirect(url_for('backup.settings'))

@backup_bp.route('/settings/add_chat', methods=['POST'])
def add_chat():
    raw_chat = request.form.get('chat_id', '').strip()
    if not raw_chat:
        return redirect(url_for('backup.chats', msg='Укажите ID чата или публичную ссылку t.me'))

    # Accept a numeric ID or one public t.me username URL. Invite links are
    # intentionally rejected: this workflow must never join a chat.
    identifier = raw_chat
    if not re.fullmatch(r'-?\d+', raw_chat):
        parsed = urlsplit(raw_chat)
        if (
            parsed.scheme != 'https'
            or parsed.netloc.lower() not in {'t.me', 'www.t.me'}
            or parsed.query or parsed.fragment
        ):
            return redirect(url_for('backup.chats', msg='Допустим ID чата или публичная ссылка https://t.me/username'))
        parts = [part for part in parsed.path.split('/') if part]
        if len(parts) != 1 or not re.fullmatch(r'[A-Za-z][A-Za-z0-9_]{4,31}', parts[0]):
            return redirect(url_for('backup.chats', msg='Пригласительные и некорректные ссылки не поддерживаются'))
        identifier = parts[0]

    # The resolver takes the same lifetime lock as backup/scan before opening
    # the user session. The database write takes it again to close the race
    # where a backup starts after Telegram verification finishes.
    try:
        result = subprocess.run(
            [PYTHON, CHAT_RESOLVER, identifier],
            cwd=PROJECT_DIR,
            capture_output=True,
            text=True,
            timeout=40,
            check=False,
        )
        payload = json.loads(result.stdout.strip().splitlines()[-1]) if result.stdout.strip() else {}
    except (OSError, subprocess.TimeoutExpired, ValueError, IndexError):
        return redirect(url_for('backup.chats', msg='Не удалось проверить чат в Telegram'))

    if result.returncode != 0 or not payload.get('ok'):
        message = 'Бэкап или сканирование уже выполняется' if payload.get('error') == 'busy' else 'Аккаунт Telegram не состоит в этом чате или чат недоступен'
        return redirect(url_for('backup.chats', msg=message))

    chat_id = payload.get('chat_id')
    if not isinstance(chat_id, int):
        return redirect(url_for('backup.chats', msg='Telegram вернул некорректный ID чата'))

    lock_fd = acquire_instance_lock(LOCK_FILE)
    if lock_fd is None:
        return redirect(url_for('backup.chats', msg='Бэкап или сканирование уже выполняется; чат не добавлен'))
    conn = None
    try:
        conn = get_db()
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT value FROM settings WHERE key='chat_ids'").fetchone()
        try:
            raw_chat_ids = json.loads(row['value']) if row else []
        except (TypeError, ValueError):
            raw_chat_ids = []
        chat_ids = _normalize_chat_ids(raw_chat_ids)
        if chat_id not in chat_ids:
            chat_ids.append(chat_id)
            conn.execute(
                "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES ('chat_ids', ?, ?)",
                (json.dumps(chat_ids), time.time())
            )
        conn.commit()
    except Exception:
        if conn is not None:
            conn.rollback()
        raise
    finally:
        if conn is not None:
            conn.close()
        release_instance_lock(lock_fd)
    return redirect(url_for('backup.chats', msg='Чат добавлен'))


@backup_bp.route("/yadisk")
def yadisk_browse():
    root = _backup_root_path()
    path = request.args.get("path", root)
    if not _is_within_backup_disk_path(path):
        abort(400)
    if not YA_TOKEN:
        return render_template("yadisk.html", error="Токен Яндекс.Диска не настроен", files=[], path=path, backup_root=root)
    headers = {"Authorization": f"OAuth {YA_TOKEN}"}
    try:
        r = requests.get(
            "https://cloud-api.yandex.net/v1/disk/resources",
            params={"path": path, "limit": 100}, headers=headers, timeout=10
        )
        if r.status_code == 200:
            data = r.json()
            items = data.get("_embedded", {}).get("items", [])
            items.sort(key=lambda x: (x["type"] != "dir", x["name"].lower()))
            return render_template("yadisk.html", files=items, path=path, error=None, backup_root=root)
        error = f"Ошибка API: {r.status_code}"
        if r.status_code == 401:
            error = "Ошибка авторизации. Проверьте токен Яндекс.Диска"
        elif r.status_code == 404:
            error = f"Путь не найден: {path}"
        return render_template("yadisk.html", error=error, files=[], path=path, backup_root=root)
    except Exception:
        app.logger.exception("Не удалось загрузить содержимое Яндекс.Диска")
        return render_template(
            "yadisk.html",
            error="Не удалось подключиться к Яндекс.Диску",
            files=[],
            path=path,
            backup_root=root
        )

# Кэш прямых ссылок (путь -> (url, expires))
_disk_link_cache = {}

def _backup_root_path():
    # The uploader reads upload.base_path from SQLite. The web preview must
    # validate and build paths against that same configured root.
    configured_root = None
    if os.path.isfile(DB_PATH):
        connection = None
        try:
            database_uri = Path(DB_PATH).resolve().as_uri() + "?mode=ro"
            connection = sqlite3.connect(database_uri, uri=True, timeout=1)
            row = connection.execute(
                "SELECT value FROM settings WHERE key='upload'"
            ).fetchone()
            if row and row[0]:
                upload_settings = json.loads(row[0])
                if isinstance(upload_settings, dict):
                    candidate = upload_settings.get("base_path")
                    if isinstance(candidate, str) and candidate.strip():
                        configured_root = candidate.strip()
        except (sqlite3.Error, OSError, ValueError, TypeError):
            # Keep the environment/default root if settings are unavailable.
            pass
        finally:
            if connection is not None:
                connection.close()

    root = str(configured_root or YA_BASE_PATH or '/tg_backup').strip()
    if not root.startswith('/'):
        root = '/' + root
    root = root.rstrip('/') or '/'
    parts = root.split('/')
    if any(part in ('.', '..') for part in parts) or any(
        ord(char) < 32 for char in root
    ):
        fallback = str(YA_BASE_PATH or '/tg_backup').strip()
        root = fallback if fallback.startswith('/') else '/' + fallback
        root = root.rstrip('/') or '/'
    return root

def _build_topic_disk_path(chat_name, topic_name=None):
    """Build the same chat/topic path used by YandexUploader."""
    components = [chat_name]
    if topic_name and topic_name != "general":
        components.append(topic_name)
    return PathSanitizer.build_path(_backup_root_path(), *components)


def _is_within_backup_disk_path(path):
    if not isinstance(path, str) or len(path) > 1024:
        return False
    root = _backup_root_path()
    normalized = '/' + path.lstrip('/')
    parts = normalized.split('/')
    if any(part in ('.', '..') for part in parts) or any(ord(char) < 32 for char in normalized):
        return False
    if root == '/':
        return True
    return normalized == root or normalized.startswith(root + '/')

def _is_safe_backup_disk_path(path):
    if not isinstance(path, str) or len(path) > 1024:
        return False
    root = _backup_root_path()
    if root == '/':
        if not path.startswith('/') or path == '/':
            return False
    elif not path.startswith(root + '/'):
        return False
    parts = path.split('/')
    root_parts = [part for part in root.split('/') if part]
    return (
        # Both root-level (general chat) files and topic files are valid.
        len(parts) >= len(root_parts) + 3
        and not any(part in ('', '.', '..') for part in parts[1:])
        and not any(ord(char) < 32 for char in path)
    )


@backup_bp.route('/yadisk/file')
def yadisk_file():
    """Потоковое проксирование файла с Яндекс.Диска."""
    path = request.args.get('path', '')
    if not _is_safe_backup_disk_path(path) or not YA_TOKEN:
        return "Invalid path or missing token", 400

    headers = {'Authorization': f'OAuth {YA_TOKEN}'}
    try:
        now = time.time()
        cached = _disk_link_cache.get(path)
        if cached and cached[1] > now:
            download_url = cached[0]
        else:
            link_response = requests.get(
                'https://cloud-api.yandex.net/v1/disk/resources/download',
                params={'path': path}, headers=headers, timeout=(3, 10)
            )
            if link_response.status_code == 404:
                return "Файл не найден", 404
            if link_response.status_code != 200:
                return "Яндекс.Диск временно недоступен", 502
            download_url = link_response.json().get('href', '')
            if not download_url:
                return "Ссылка не получена", 502

            for cached_path, cached_value in list(_disk_link_cache.items()):
                if cached_value[1] <= now:
                    _disk_link_cache.pop(cached_path, None)
            while len(_disk_link_cache) >= 2000:
                _disk_link_cache.pop(next(iter(_disk_link_cache)))
            _disk_link_cache[path] = (download_url, now + 600)

        # Forward the browser's single Range header directly to Yandex. The
        # upstream response determines the real status and Content-Range.
        upstream_headers = {}
        range_header = request.headers.get('Range')
        if range_header:
            upstream_headers['Range'] = range_header
        file_response = requests.get(
            download_url, headers=upstream_headers, stream=True, timeout=(5, 120)
        )
        if file_response.status_code not in (200, 206, 416):
            file_response.close()
            return "Не удалось получить файл с Яндекс.Диска", 502

        from flask import Response
        from urllib.parse import quote

        filename = os.path.basename(path)
        ext = os.path.splitext(filename)[1].lower()
        inline_mime_map = {
            '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.png': 'image/png',
            '.gif': 'image/gif', '.webp': 'image/webp',
            '.mp4': 'video/mp4', '.avi': 'video/x-msvideo',
            '.mkv': 'video/x-matroska', '.mov': 'video/quicktime',
            '.mp3': 'audio/mpeg',
        }
        content_type = inline_mime_map.get(ext, 'application/octet-stream')

        response = Response(
            file_response.iter_content(chunk_size=131072),
            status=file_response.status_code,
            content_type=content_type,
            direct_passthrough=True
        )
        disposition = 'inline' if ext in inline_mime_map else 'attachment'
        response.headers['Content-Disposition'] = (
            f"{disposition}; filename*=UTF-8''{quote(filename)}"
        )
        response.headers['X-Content-Type-Options'] = 'nosniff'
        response.headers['Accept-Ranges'] = 'bytes'
        for header in ('Content-Length', 'Content-Range'):
            value = file_response.headers.get(header)
            if value:
                response.headers[header] = value
        response.call_on_close(file_response.close)
        return response
    except requests.RequestException:
        logger.exception("Ошибка потоковой загрузки файла с Яндекс.Диска")
        return "Ошибка соединения с Яндекс.Диском", 502
    except Exception:
        logger.exception("Ошибка обработки файла с Яндекс.Диска")
        return "Ошибка обработки файла", 500


@backup_bp.route('/yadisk/links')
def yadisk_links():
    """Возвращает ограниченное число прямых ссылок для файлов бэкапа."""
    raw_paths = request.args.get('paths', '')
    if not raw_paths or not YA_TOKEN:
        return jsonify({})

    # This endpoint is called for one paginated topic view (30 files).
    # Bound request work and reject paths outside the configured backup root.
    if len(raw_paths) > 50 * 1024:
        abort(413)
    try:
        decoded_paths = json.loads(raw_paths)
        if not isinstance(decoded_paths, list) or not all(
            isinstance(path, str) for path in decoded_paths
        ):
            abort(400)
        requested_paths = decoded_paths
    except json.JSONDecodeError:
        # Keep support for older clients that used comma-separated paths.
        requested_paths = raw_paths.split(',')

    paths = list(dict.fromkeys(path for path in requested_paths if path))
    if len(paths) > 50:
        abort(413)

    for path in paths:
        if not _is_safe_backup_disk_path(path):
            abort(400)

    headers = {'Authorization': f'OAuth {YA_TOKEN}'}
    result = {}
    now = time.time()

    # Expire old entries and keep the in-process cache bounded.
    for cached_path, cached_value in list(_disk_link_cache.items()):
        if cached_value[1] <= now:
            _disk_link_cache.pop(cached_path, None)
    while len(_disk_link_cache) > 2000:
        _disk_link_cache.pop(next(iter(_disk_link_cache)))

    parent_cache = {}
    for path in paths:
        cached = _disk_link_cache.get(path)
        if cached and cached[1] > now:
            result[path] = cached[0]
            continue

        try:
            response = requests.get(
                'https://cloud-api.yandex.net/v1/disk/resources/download',
                params={'path': path}, headers=headers, timeout=(3, 5)
            )
            if response.status_code == 200:
                url = response.json().get('href', '')
                if url:
                    _disk_link_cache[path] = (url, now + 600)
                    result[path] = url
                    continue

            # Only a genuine missing-path response triggers the parent listing
            # fallback. Rate limits and server errors must not multiply requests.
            if response.status_code != 404:
                continue

            parent, filename = path.rsplit('/', 1)
            if parent not in parent_cache:
                listing = requests.get(
                    'https://cloud-api.yandex.net/v1/disk/resources',
                    params={'path': parent, 'limit': 500},
                    headers=headers, timeout=(3, 5)
                )
                if listing.status_code == 200:
                    parent_cache[parent] = listing.json().get('_embedded', {}).get('items', [])
                else:
                    parent_cache[parent] = []

            match = next(
                (item for item in parent_cache[parent] if item.get('name') == filename),
                None
            )
            if match and match.get('path'):
                link_response = requests.get(
                    'https://cloud-api.yandex.net/v1/disk/resources/download',
                    params={'path': match['path']},
                    headers=headers, timeout=(3, 5)
                )
                if link_response.status_code == 200:
                    url = link_response.json().get('href', '')
                    if url:
                        _disk_link_cache[path] = (url, now + 600)
                        result[path] = url
        except (requests.RequestException, ValueError, TypeError, KeyError) as error:
            logger.warning("Не удалось получить ссылку Яндекс.Диска для %s: %s", path, error)

    while len(_disk_link_cache) > 2000:
        _disk_link_cache.pop(next(iter(_disk_link_cache)))
    return jsonify(result)

@backup_bp.route('/dashboard/controls')
def dashboard_controls():
    conn = get_db()
    c = conn.cursor()
    running = is_running()
    age = get_heartbeat_age() if running else 0
    
    active = []
    for row in c.execute("SELECT qi.filename, qi.file_size, qp.worker_type, ap.progress, ap.speed, ap.eta FROM queue_items qi JOIN queue_processing qp ON qi.key = qp.key LEFT JOIN active_progress ap ON qi.key = ap.key"):
        active.append(dict(row))
    
    scan_progress = {}
    for row in c.execute("SELECT * FROM scan_progress WHERE completed=0"):
        scan_progress[str(row['chat_id'])] = dict(row)
    
    conn.close()
    return render_template('controls.html', running=running, heartbeat_age=age, active=active, scan_progress=scan_progress, fmt_size=fmt_size)

app.register_blueprint(backup_bp)

if __name__ == '__main__':
    app.run(host='127.0.0.1', port=5000, debug=False)
