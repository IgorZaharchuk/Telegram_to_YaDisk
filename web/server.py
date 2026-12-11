#!/usr/bin/env python3
import os
import sys
from pathlib import Path
from urllib.parse import urlsplit

import requests
from dotenv import load_dotenv
PROJECT_DIR = str(Path(__file__).resolve().parent.parent)
if PROJECT_DIR not in sys.path:
    sys.path.insert(0, PROJECT_DIR)

from helpers import acquire_instance_lock, is_main_running, release_instance_lock
from yandex_uploader import PathSanitizer
from db_backup import (
    cleanup_stale_temporary_backups, create_database_backup,
    latest_local_backup, local_backup_count,
)
load_dotenv(os.path.join(PROJECT_DIR, ".env"))
from database import (
    DB_FILE,
    STATE_NEW, STATE_SELECTED, STATE_UPLOADED, STATE_SKIPPED, STATE_ERROR, STATE_UNLOADED,
    fmt_size,
    DatabaseManager,
)
from helpers import call_application, call_db
__version__ = "0.21.0"
"""
Веб-интерфейс Telegram Backup — ПОЛНЫЙ ФУНКЦИОНАЛ
Автообновление, прогресс-бары, сессионные счётчики
"""

import json, time, shutil, threading
from collections import deque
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
DB_BACKUP_LOCK_FILE = os.getenv("TG2YA_DB_BACKUP_LOCK_FILE", os.path.join(PROJECT_DIR, "db_backup.lock"))
DB_BACKUP_STATE_KEY = "manual_db_backup"

MAIN_PY = os.getenv("TG2YA_MAIN_PY", os.path.join(PROJECT_DIR, "main.py"))
FILE_EMOJI = {
    'photo': '📸', 'video': '🎬', 'audio': '🎵', 'voice': '🎙️',
    'sticker': '🖼️', 'animation': '🎞️', 'video_note': '📹',
    'document': '📄', 'archive': '🗜️', 'other': '📎', 'unknown': '❔',
}
TYPE_NAMES = {
    'all': 'Все', 'photo': 'Фото', 'video': 'Видео', 'audio': 'Аудио',
    'voice': 'Голосовые', 'sticker': 'Стикеры', 'animation': 'Анимации',
    'video_note': 'Видеосообщения', 'document': 'Документы',
    'archive': 'Архивы', 'other': 'Другие', 'unknown': 'Неизвестный тип',
}
STATUS_NAMES = {
    'all': 'Все', 'unuploaded': '⬜ Незагр.', 'uploaded': '✅ Загруж.',
    'new': '🆕 Новые', 'selected': '☑️ Выбрано', 'error': '❌ Ошиб.',
    'skipped': '⏭️ Пропущено', 'unloaded': '⬜ Не скачано',
    STATE_NEW: '🆕 Новый', STATE_SELECTED: '☑️ Выбран',
    STATE_UPLOADED: '✅ Загружен', STATE_SKIPPED: '⏭️ Пропущен',
    STATE_ERROR: '❌ Ошибка', STATE_UNLOADED: '⬜ Не скачан',
    'queued': '⏳ В очереди', 'downloaded': '📥 Скачан',
    'compressed': '🗜️ Сжат',
}

def _cpu_percent_from_proc_stat(current_values, previous_values):
    """Calculate aggregate CPU busy percentage using psutil-compatible semantics.

    Linux reports counters for all logical CPUs in the aggregate CPU row.
    Idle and iowait are idle time; steal remains busy time, matching
    psutil.cpu_percent() used by the worker monitor.
    """
    if len(current_values) < 8 or len(previous_values) < 8:
        return None
    try:
        current = [int(value) for value in current_values[:8]]
        previous = [int(value) for value in previous_values[:8]]
    except (TypeError, ValueError, OverflowError):
        return None

    total_delta = sum(current) - sum(previous)
    idle_delta = (current[3] + current[4]) - (previous[3] + previous[4])
    if total_delta <= 0 or idle_delta < 0 or idle_delta > total_delta:
        return None

    busy_delta = total_delta - idle_delta
    return round(busy_delta * 100 / total_delta, 1)


def fmt_bar(p, width=13):
    """Прогресс-бар: ▰▰▰▱▱▱ 45%"""
    if p is None: p = 0
    try: p = float(p)
    except (TypeError, ValueError, OverflowError): p = 0
    p = max(0, min(100, p))
    filled = int(width * p / 100)
    return '▰' * filled + '▱' * (width - filled), p

def is_running():
    return is_main_running(PID_FILE, LOCK_FILE, MAIN_PY)


def _save_db_backup_status(status):
    call_db("set_app_state", DB_BACKUP_STATE_KEY, status, timeout=15)


def _get_db_backup_status():
    # Hold the same lock used by backup jobs while reconciling a stale status.
    # This makes the "no active job" check and the status transition atomic.
    lock_fd = acquire_instance_lock(DB_BACKUP_LOCK_FILE)
    if lock_fd is None:
        status = call_db("get_app_state", DB_BACKUP_STATE_KEY, None, timeout=5)
    else:
        try:
            status = call_db("get_app_state", DB_BACKUP_STATE_KEY, None, timeout=5)
            if isinstance(status, dict) and status.get("status") == "running":
                status = {
                    **status,
                    "status": "interrupted",
                    "stage": "interrupted",
                    "message": "Создание копии прервано перезапуском веб-процесса",
                    "updated_at": time.time(),
                }
                _save_db_backup_status(status)
        finally:
            release_instance_lock(lock_fd)

    if not isinstance(status, dict) or status.get("status") not in {
        "running", "completed", "failed", "interrupted"
    }:
        return None
    return status


def _run_db_backup_job(main_lock_fd, job_lock_fd, keep_count, remote_dir):
    def update_progress(stage, message):
        try:
            _save_db_backup_status({
                "status": "running",
                "stage": stage,
                "message": message,
                "updated_at": time.time(),
            })
        except Exception:
            logger.exception("Не удалось сохранить статус резервной копии БД")

    try:
        result = create_database_backup(
            DB_PATH, DB_BACKUP_DIR, YA_TOKEN, remote_dir, keep_count,
            progress_callback=update_progress,
        )
        message = (
            f"Копия БД создана и проверена: {fmt_size(result['size'])}"
            if result["created"]
            else "Содержимое БД не изменилось: новая копия не потребовалась"
        )
        if result["warnings"]:
            message += "; " + "; ".join(result["warnings"])
        _save_db_backup_status({
            "status": "completed",
            "stage": "completed",
            "message": message,
            "filename": result["filename"],
            "size": result["size"],
            "created": result["created"],
            "warnings": result["warnings"],
            "updated_at": time.time(),
        })
    except Exception as error:
        logger.exception("Не удалось создать резервную копию БД")
        try:
            _save_db_backup_status({
                "status": "failed",
                "stage": "failed",
                "message": f"Не удалось создать или загрузить копию БД: {error}",
                "updated_at": time.time(),
            })
        except Exception:
            logger.exception("Не удалось сохранить ошибку резервной копии БД")
    finally:
        try:
            release_instance_lock(job_lock_fd)
        finally:
            release_instance_lock(main_lock_fd)


def get_heartbeat_age():
    """Возраст последнего heartbeat через DatabaseManager."""
    try:
        return call_db("get_heartbeat_age", 3600, timeout=5)
    except Exception:
        return 0

def read_log(path, lines=500):
    if lines <= 0:
        return []
    try:
        with open(path, 'r', errors='ignore') as stream:
            return list(deque(stream, maxlen=lines))
    except OSError:
        return []


def _parse_chat_id(chat_id):
    try:
        return int(chat_id)
    except (TypeError, ValueError):
        abort(404)


def get_chat_ids_from_settings():
    try:
        return call_db("get_chat_ids", timeout=5)
    except Exception:
        return []

# ==================== API для автообновления ====================

@backup_bp.route('/api/status')
def api_status():
    snapshot = call_db("generate_status_snapshot", timeout=20)
    web_status = snapshot['web']
    running = is_running()
    age = get_heartbeat_age() if running else 0
    stats = web_status['file_counts']
    total = stats['total']
    uploaded = stats['uploaded']
    new_files = stats['new_files']
    errors = stats['errors']
    selected = stats['selected']
    skipped = stats['skipped']
    unloaded = stats['unloaded']
    queue_counts = snapshot['summary']['queue_counts']
    pending = snapshot['summary']['pending']
    active = web_status['active']
    downloading = [item for item in active if item['worker_type'] == 'download']
    compressing = [item for item in active if item['worker_type'] in ('compress_photo', 'compress_video')]
    uploading = [item for item in active if item['worker_type'] == 'upload']
    compressed_count = web_status['compressed_count']
    saved_bytes = web_status['saved_bytes']
    session = {
        key: snapshot['summary'].get(key, 0)
        for key in ('uploaded', 'downloaded', 'compressed', 'checked', 'skipped')
    }
    scan_progress = web_status['scan_progress']
    file_err_count = web_status['file_err_count']
    sys_err_count = web_status['sys_err_count']
    chat_stats = web_status['chat_stats']
    chat_overview = web_status['chat_overview']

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
                previous_data = _sys_cache['data'] or {}
                previous_values = previous_data.get('cpu_values')
                if previous_values is not None:
                    cpu_percent = _cpu_percent_from_proc_stat(
                        cpu_values, previous_values
                    )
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
                    'cpu_values': cpu_values if 'cpu_values' in locals() else None,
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
    snapshot = call_db("generate_status_snapshot", timeout=20)
    web_status = snapshot['web']
    running = is_running()
    age = get_heartbeat_age() if running else 0
    stats = web_status['file_counts']
    return render_template('dashboard.html',
        running=running, heartbeat_age=age,
        stats={**stats, 'pending': snapshot['summary']['pending']},
        session={
            key: snapshot['summary'].get(key, 0)
            for key in ('uploaded', 'downloaded', 'compressed', 'checked', 'skipped')
        },
        active=web_status['active'], scan_progress=web_status['scan_progress'],
        chat_stats=web_status['chat_stats_all'],
        compressed_count=web_status['compressed_count'],
        saved_bytes=web_status['saved_bytes'],
        file_err_count=web_status['file_err_count'],
        sys_err_count=web_status['sys_err_count'],
        fmt_size=fmt_size, fmt_bar=fmt_bar, FILE_EMOJI=FILE_EMOJI)


@backup_bp.route('/queue')
def queue():
    page = request.args.get('page', 1, type=int)
    per_page = 50
    result = call_db("get_queue_page", page, per_page, timeout=15)
    total = result['total']
    total_pages = max(1, (total + per_page - 1) // per_page)
    return render_template('queue.html',
        items=result['items'], status_counts=result['status_counts'],
        page=page, total_pages=total_pages, total=total,
        fmt_size=fmt_size)

@backup_bp.route('/history')
def history():
    page = request.args.get('page', 1, type=int)
    per_page = 50
    result = call_db("get_history_page", page, per_page, timeout=15)
    total = result['total']
    rows = result['items']

    grouped = {}
    for row in rows:
        item = dict(row)
        key = f"{item['chat_id']}_{item['message_id']}"
        ts = item.get('timestamp')
        item['date_str'] = (
            datetime.fromtimestamp(ts).strftime('%d.%m.%Y %H:%M:%S')
            if ts and ts > 1000000000 else str(ts)
        )
        if key not in grouped:
            item['statuses'] = [item['status']]
            grouped[key] = item
        else:
            if item['status'] not in grouped[key]['statuses']:
                grouped[key]['statuses'].append(item['status'])
                order = {'queued': 0, 'downloaded': 1, 'compressed': 2, 'uploaded': 3, 'skipped': 4, 'error': 5}
                grouped[key]['statuses'].sort(key=lambda value: order.get(value, 99))
            if item['status'] == 'compressed' and item.get('compressed_size', 0) > 0:
                grouped[key]['compressed_size'] = item['compressed_size']
            if item['timestamp'] > grouped[key]['timestamp']:
                for field in ('date_str', 'stage', 'error'):
                    grouped[key][field] = item[field]
            if item['status'] in ('downloaded', 'queued') and item.get('size', 0) > 0:
                grouped[key]['size'] = item['size']

    items = sorted(grouped.values(), key=lambda item: item['timestamp'], reverse=True)[:per_page]
    total_pages = max(1, (total + per_page - 1) // per_page)
    return render_template('history.html',
        items=items, page=page, total_pages=total_pages,
        fmt_size=fmt_size, STATUS_NAMES=STATUS_NAMES)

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
    page = max(1, min(page, total_pages))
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
    result = call_db("get_error_lists", 300, 100, timeout=15)
    file_rows = result['file_errors']
    sys_errs = result['system_errors']

    grouped_files = {}
    for row in file_rows:
        item = dict(row)
        key = f"{item['chat_id']}_{item['message_id']}"
        ts = item.get('timestamp')
        item['date_str'] = datetime.fromtimestamp(ts).strftime('%d.%m.%Y %H:%M:%S') if ts and ts > 1000000000 else str(ts)
        err_tuple = (item['stage'], item['error'][:100])
        if key not in grouped_files:
            item['errors'] = [{'stage': item['stage'], 'error': item['error']}]
            item['_seen'] = {err_tuple}
            grouped_files[key] = item
        elif err_tuple not in grouped_files[key]['_seen']:
            grouped_files[key]['_seen'].add(err_tuple)
            grouped_files[key]['errors'].append({'stage': item['stage'], 'error': item['error']})

    file_errs = sorted(grouped_files.values(), key=lambda item: item['timestamp'], reverse=True)
    total = len(file_errs)
    total_pages = max(1, (total + per_page - 1) // per_page)
    offset = (page - 1) * per_page
    file_errs = file_errs[offset:offset + per_page]
    for item in file_errs:
        item.pop('_seen', None)
    return render_template('errors.html', file_errs=file_errs, sys_errs=sys_errs, page=page, total_pages=total_pages)

@backup_bp.route('/chats')
def chats():
    chat_ids = get_chat_ids_from_settings()
    chat_data = call_db("get_chats_overview", chat_ids, timeout=15)
    return render_template('chats.html', chats=chat_data, fmt_size=fmt_size, running=is_running())

@backup_bp.route('/chat/<path:chat_id>')
def chat_detail(chat_id):
    chat_id = _parse_chat_id(chat_id)
    details = call_db("get_chat_detail", chat_id, timeout=15)
    return render_template('chat_detail.html',
        chat_id=chat_id, name=details['name'], stats=details['stats'],
        topics=details['topics'], scan=details['scan'], fmt_size=fmt_size)

@backup_bp.route('/api/chat/<path:chat_id>/status')
def chat_status(chat_id):
    """Live status for one chat detail page; read-only polling endpoint."""
    chat_id = _parse_chat_id(chat_id)
    details = call_db("get_chat_detail", chat_id, timeout=10)
    scan = details['scan']
    return jsonify({
        'chat_id': chat_id,
        'name': details['name'],
        'stats': details['stats'],
        'scan': scan,
        'scan_active': bool(scan) and not bool(scan.get('completed')),
        'topics': details['topics']
    })


@backup_bp.route('/chat/<path:chat_id>/topic/<int:topic_id>')
def topic_files(chat_id, topic_id):
    chat_id = _parse_chat_id(chat_id)
    type_filter = request.form.get('type', request.args.get('type', 'all'))
    status_filter = request.form.get('status', request.args.get('status', 'all'))
    sort_by = request.form.get('sort', request.args.get('sort', 'date'))
    sort_order = request.form.get('order', request.args.get('order', 'desc'))
    page = request.args.get('page', 1, type=int)
    per_page = 30

    result = call_db(
        "get_topic_files_page", chat_id, topic_id, type_filter, status_filter,
        sort_by, sort_order, page, per_page, timeout=15
    )
    files = result['files']
    chat_name = result['chat_name']
    topic = result['topic']
    stats = result['stats']
    total_pages = max(1, (result['total'] + per_page - 1) // per_page)

    disk_path = _build_topic_disk_path(chat_name, topic.get('topic_name'))
    return render_template('topic_files.html',
        chat_id=chat_id, topic_id=topic_id,
        chat_name=chat_name, topic=topic, files=files,
        stats=stats, type_filter=type_filter, status_filter=status_filter,
        sort_by=sort_by, sort_order=sort_order,
        page=page, total_pages=total_pages,
        fmt_size=fmt_size, FILE_EMOJI=FILE_EMOJI,
        TYPE_NAMES=TYPE_NAMES, STATUS_NAMES=STATUS_NAMES,
        disk_path=disk_path)

@backup_bp.route('/settings')
def settings():
    windows = []
    auto = False
    try:
        settings_dict = call_db("get_settings_snapshot", timeout=10)
        raw_windows = settings_dict.get('windows', [])
        windows = [
            {**window, 'index': index}
            for index, window in enumerate(raw_windows)
            if isinstance(window, dict)
            and isinstance(window.get('start'), str)
            and isinstance(window.get('end'), str)
        ] if isinstance(raw_windows, list) else []
        raw_auto = settings_dict.get('auto_backup_enabled', False)
        auto = DatabaseManager._is_auto_enabled(raw_auto)
    except Exception:
        settings_dict = {}
        app.logger.exception("Не удалось загрузить настройки веб-панели")
    editable_fields = [
        ('paths', 'download_dir', 'Папка загрузок', 'text', None, None),
        ('upload', 'base_path', 'Путь на Яндекс.Диске', 'text', None, None),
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
    try:
        db_backup_status = _get_db_backup_status()
    except Exception:
        logger.exception("Не удалось загрузить статус резервной копии БД")
        db_backup_status = None
    return render_template('settings.html',
        windows=windows, auto=auto, settings=settings_dict,
        editable_fields=field_rows, running=is_running(),
        db_backup_keep=db_backup_keep, last_db_backup=last_db_backup,
        db_backup_count=db_backup_count, db_backup_status=db_backup_status)


@backup_bp.route('/settings/db-backup/status')
def api_db_backup_status():
    return jsonify({"status": _get_db_backup_status()})


@backup_bp.route('/settings/db-backup', methods=['POST'])
def create_db_backup():
    """Starts a verified database snapshot in a background thread."""
    try:
        keep_count = int(request.form.get('keep_count', '10'))
    except (TypeError, ValueError, OverflowError):
        return redirect(url_for('backup.settings', msg='Количество копий должно быть числом от 1 до 50'))
    if not 1 <= keep_count <= 50:
        return redirect(url_for('backup.settings', msg='Количество копий должно быть числом от 1 до 50'))

    main_lock_fd = acquire_instance_lock(LOCK_FILE)
    if main_lock_fd is None:
        return redirect(url_for('backup.settings', msg='Копирование недоступно: выполняется backup или сканирование'))
    job_lock_fd = acquire_instance_lock(DB_BACKUP_LOCK_FILE)
    if job_lock_fd is None:
        release_instance_lock(main_lock_fd)
        return redirect(url_for('backup.settings', msg='Создание резервной копии уже выполняется'))

    try:
        # The exclusive backup lock guarantees no active snapshot owns these files.
        removed_temps = cleanup_stale_temporary_backups(DB_BACKUP_DIR)
        if removed_temps:
            logger.info("Удалено оставшихся временных файлов резервной копии БД: %s", removed_temps)
        state = call_db("prepare_database_backup", keep_count, timeout=15)
        if state['active_queue'] or state['active_scan']:
            release_instance_lock(job_lock_fd)
            release_instance_lock(main_lock_fd)
            return redirect(url_for(
                'backup.settings',
                msg='Копирование недоступно: ещё выполняется обработка очереди или сканирование'
            ))

        upload_settings = state['upload_settings']
        remote_base = str(upload_settings.get('base_path') or YA_BASE_PATH).rstrip('/')
        remote_dir = remote_base + '/database_backups'
        _save_db_backup_status({
            "status": "running",
            "stage": "starting",
            "message": "Резервная копия поставлена в работу",
            "updated_at": time.time(),
        })
        worker = threading.Thread(
            target=_run_db_backup_job,
            args=(main_lock_fd, job_lock_fd, keep_count, remote_dir),
            name="database-backup-job",
            daemon=True,
        )
        worker.start()
    except Exception:
        release_instance_lock(job_lock_fd)
        release_instance_lock(main_lock_fd)
        logger.exception("Не удалось запустить фоновое создание резервной копии БД")
        return redirect(url_for('backup.settings', msg='Не удалось запустить создание резервной копии'))
    return redirect(url_for('backup.settings', msg='Создание резервной копии запущено'))


@backup_bp.route('/settings/save', methods=['POST'])
def save_settings():
    lock_fd = acquire_instance_lock(LOCK_FILE)
    if lock_fd is None:
        return redirect(url_for('backup.settings', msg='Настройки нельзя менять во время бэкапа или сканирования'))

    numeric_ranges = {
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
    text_fields = {('paths', 'download_dir'), ('upload', 'base_path')}
    bool_fields = {
        ('compression', 'photo_compression_enabled'), ('compression', 'video_compression_enabled'),
        ('compression', 'convert_heic'), ('compression', 'use_cpulimit'),
        ('compression', 'skip_efficient_codecs'), ('compression', 'low_priority'),
    }
    try:
        updates = {}
        for group, key in text_fields | set(numeric_ranges) | bool_fields:
            updates.setdefault(group, {})

        for group, key in text_fields:
            value = request.form.get(f'setting__{group}__{key}', '').strip()
            if not value or len(value) > 512 or any(ord(char) < 32 for char in value):
                raise ValueError('Некорректное значение пути')
            if group == 'paths':
                download_path = Path(value)
                if (
                    '..' in download_path.parts
                    or download_path == Path('.')
                    or (
                        download_path.is_absolute()
                        and download_path == Path(download_path.anchor)
                    )
                ):
                    raise ValueError('Папка загрузок не должна содержать .. или указывать на корень')
            if group == 'upload' and ('..' in value.split('/') or not value.startswith('/')):
                raise ValueError('Путь на Яндекс.Диске должен быть абсолютным и без ..')
            updates[group][key] = value

        for (group, key), (minimum, maximum) in numeric_ranges.items():
            value = int(request.form.get(f'setting__{group}__{key}', '').strip())
            if not minimum <= value <= maximum:
                raise ValueError(f'Недопустимое значение параметра {key}')
            updates[group][key] = value

        for group, key in bool_fields:
            updates[group][key] = request.form.get(f'setting__{group}__{key}') == '1'

        telegram_settings = updates['telegram_client']
        if telegram_settings['min_concurrent_downloads'] > telegram_settings['max_concurrent_downloads_max']:
            raise ValueError('Мин. загрузок Telegram не может превышать верхний предел')
        if telegram_settings['max_concurrent_downloads'] > telegram_settings['max_concurrent_downloads_max']:
            raise ValueError('Макс. загрузок Telegram не может превышать верхний предел')

        call_db("update_settings_groups", updates, timeout=15)
    except (ValueError, TypeError, KeyError):
        return redirect(url_for('backup.settings', msg='Настройки не сохранены: проверьте значения и допустимые диапазоны'))
    except Exception:
        logger.exception("Не удалось сохранить настройки")
        return redirect(url_for('backup.settings', msg='Не удалось сохранить настройки'))
    finally:
        release_instance_lock(lock_fd)
    return redirect(url_for('backup.settings', msg='Настройки сохранены'))


# ==================== ДЕЙСТВИЯ ====================

@backup_bp.route('/start', methods=['POST'])
def start_backup():
    result = call_application("start_backup", [PYTHON, MAIN_PY], PROJECT_DIR)
    if not result.ok:
        message = 'Резервное копирование уже запущено' if result.code == 'running' else 'Не удалось запустить резервное копирование'
        return redirect(url_for('backup.dashboard', msg=message))
    return redirect(url_for('backup.dashboard'))


@backup_bp.route('/stop', methods=['POST'])
def stop_backup():
    result = call_application("request_stop_backup", PID_FILE, MAIN_PY)
    message = None if result.ok else 'Не найден принадлежащий проекту процесс main.py'
    return redirect(url_for('backup.dashboard', msg=message) if message else url_for('backup.dashboard'))


@backup_bp.route('/force_kill', methods=['POST'])
def force_kill():
    result = call_application("force_stop_backup", PID_FILE, MAIN_PY, timeout=10)
    if not result.ok:
        return redirect(url_for('backup.dashboard', msg='Процесс main.py уже завершён или не принадлежит проекту'))
    message = 'Процесс принудительно завершён после SIGTERM' if result.code == 'killed' else 'Процесс завершился штатно после SIGTERM'
    return redirect(url_for('backup.dashboard', msg=message))

@backup_bp.route('/clear_queue', methods=['POST'])
def clear_queue():
    result = call_application("clear_queue")
    if not result.ok:
        message = 'Остановите резервное копирование перед очисткой очереди' if result.code == 'running' else 'Процесс запускается; очистка отменена'
        return redirect(url_for('backup.dashboard', msg=message))
    return redirect(url_for('backup.dashboard'))


@backup_bp.route('/cleanup_temp', methods=['POST'])
def cleanup_temp():
    """Удаляет только временные файлы, не используемые очередью."""
    result = call_application("cleanup_temporary_files", timeout=30)
    if not result.ok:
        message = 'Очистка отменена: не удалось проверить очередь' if result.code == 'database_or_cleanup_error' else 'Очистка доступна только при остановленном backup/scan'
        return redirect(url_for('backup.dashboard', msg=message))
    return redirect(url_for('backup.dashboard', msg=f'Удалено {result.value} временных файлов'))

@backup_bp.route('/clear_errors', methods=['POST'])
def clear_errors():
    result = call_application("clear_errors")
    if not result.ok:
        return redirect(url_for('backup.errors_view', msg='Не удалось очистить ошибки: backup/scan выполняется'))
    return redirect(url_for('backup.errors_view'))


@backup_bp.route('/reset_all_stats', methods=['POST'])
def reset_all_stats():
    result = call_application("reset_all_stats")
    if not result.ok:
        message = 'Остановите резервное копирование перед полным сбросом' if result.code == 'running' else 'Процесс запускается; сброс отменён'
        return redirect(url_for('backup.dashboard', msg=message))
    return redirect(url_for('backup.dashboard'))


@backup_bp.route('/chat/<path:chat_id>/delete', methods=['POST'])
def delete_chat(chat_id):
    try:
        chat_id = _parse_chat_id(chat_id)
    except (TypeError, ValueError):
        abort(404)
    try:
        result = call_application("delete_chat", chat_id)
    except Exception:
        logger.exception("Не удалось удалить чат %s", chat_id)
        return redirect(url_for('backup.chats', msg='Не удалось удалить чат'))
    if not result.ok:
        message = 'Остановите резервное копирование перед удалением чата' if result.code == 'running' else 'Процесс запускается; удаление отменено'
        return redirect(url_for('backup.chats', msg=message))
    return redirect(url_for('backup.chats', msg='Чат и связанные данные удалены'))

@backup_bp.route('/chat/<path:chat_id>/reset_errors', methods=['POST'])
def reset_chat_errors(chat_id):
    chat_id = _parse_chat_id(chat_id)
    result = call_application("reset_chat_errors", chat_id)
    if not result.ok:
        message = 'Остановите backup или сканирование перед сбросом ошибок' if result.code == 'running' else 'Процесс запускается; сброс отменён'
        return redirect(url_for('backup.chat_detail', chat_id=chat_id, msg=message))
    return redirect(url_for('backup.chat_detail', chat_id=chat_id, msg=f'Сброшено ошибок: {result.value}'))


@backup_bp.route('/chat/<path:chat_id>/refresh_cache', methods=['POST'])
def refresh_cache(chat_id):
    chat_id = _parse_chat_id(chat_id)
    result = call_application(
        "start_full_scan", [PYTHON, MAIN_PY], PROJECT_DIR, chat_id
    )
    if not result.ok:
        message = 'Дождитесь завершения backup или другого сканирования' if result.code == 'running' else 'Не удалось подготовить сканирование: ошибка базы данных'
        return redirect(url_for('backup.chat_detail', chat_id=chat_id, msg=message))
    return redirect(url_for('backup.chat_detail', chat_id=chat_id))


@backup_bp.route('/refresh_all_cache', methods=['POST'])
def refresh_all_cache():
    result = call_application("start_full_scan", [PYTHON, MAIN_PY], PROJECT_DIR)
    if not result.ok:
        message = 'Дождитесь завершения backup или другого сканирования' if result.code == 'running' else 'Не удалось подготовить сканирование: ошибка базы данных'
        return redirect(url_for('backup.chats', msg=message))
    return redirect(url_for('backup.chats'))

@backup_bp.route('/topic/<path:chat_id>/<int:topic_id>/select', methods=['POST'])
def select_topic(chat_id, topic_id):
    call_db("select_topic", _parse_chat_id(chat_id), topic_id)
    return redirect(url_for('backup.chat_detail', chat_id=chat_id))


@backup_bp.route('/topic/<path:chat_id>/<int:topic_id>/deselect', methods=['POST'])
def deselect_topic(chat_id, topic_id):
    call_db("deselect_topic", _parse_chat_id(chat_id), topic_id)
    return redirect(url_for('backup.chat_detail', chat_id=chat_id))


@backup_bp.route('/file/<path:chat_id>/<int:message_id>/toggle', methods=['POST'])
def toggle_file(chat_id, message_id):
    chat_id = _parse_chat_id(chat_id)
    topic_id = request.args.get('topic_id', 0, type=int)
    call_db("toggle_file_selected", chat_id, topic_id, message_id)
    return redirect(request.referrer or url_for('backup.topic_files', chat_id=chat_id, topic_id=topic_id))


@backup_bp.route('/topic/<path:chat_id>/<int:topic_id>/deselect_all', methods=['POST'])
def deselect_all_files(chat_id, topic_id):
    call_db("deselect_all_files", _parse_chat_id(chat_id), topic_id)
    return _redirect_topic_files(_parse_chat_id(chat_id), topic_id)


@backup_bp.route('/topic/<path:chat_id>/<int:topic_id>/select_new', methods=['POST'])
def select_new_files(chat_id, topic_id):
    call_db("select_new_files", _parse_chat_id(chat_id), topic_id)
    return _redirect_topic_files(_parse_chat_id(chat_id), topic_id)


def _select_topic_files(chat_id, topic_id, include_uploaded):
    """Delegate topic selection to the centralized transactional database layer."""
    method = "select_all_files" if include_uploaded else "select_unuploaded_files"
    return call_db(method, chat_id, topic_id)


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
    chat_id = _parse_chat_id(chat_id)
    _select_topic_files(chat_id, topic_id, include_uploaded=True)
    return _redirect_topic_files(chat_id, topic_id)


@backup_bp.route('/topic/<path:chat_id>/<int:topic_id>/select_unuploaded', methods=['POST'])
def select_unuploaded_files(chat_id, topic_id):
    chat_id = _parse_chat_id(chat_id)
    _select_topic_files(chat_id, topic_id, include_uploaded=False)
    return _redirect_topic_files(chat_id, topic_id)

@backup_bp.route('/topic/<path:chat_id>/<int:topic_id>/reset_errors', methods=['POST'])
def reset_topic_errors(chat_id, topic_id):
    chat_id = _parse_chat_id(chat_id)
    result = call_application("reset_topic_errors", chat_id, topic_id)
    if not result.ok:
        message = 'Остановите backup или сканирование перед сбросом ошибок' if result.code == 'running' else 'Процесс запускается; сброс отменён'
        return redirect(url_for('backup.topic_files', chat_id=chat_id, topic_id=topic_id, msg=message))
    return redirect(url_for('backup.topic_files', chat_id=chat_id, topic_id=topic_id, msg=f'Сброшено ошибок: {result.value}'))


@backup_bp.route('/settings/add_window', methods=['POST'])
def add_window():
    call_db("add_window", request.form.get('start', '').strip(), request.form.get('end', '').strip())
    return redirect(url_for('backup.settings'))


@backup_bp.route('/settings/remove_window/<int:idx>', methods=['POST'])
def remove_window(idx):
    call_db("remove_window", idx)
    return redirect(url_for('backup.settings'))


@backup_bp.route('/settings/clear_windows', methods=['POST'])
def clear_windows():
    call_db("clear_windows")
    return redirect(url_for('backup.settings'))


@backup_bp.route('/settings/toggle_auto', methods=['POST'])
def toggle_auto():
    windows = call_db("get_windows")
    if not windows:
        return redirect(url_for('backup.settings'))
    call_db("toggle_auto_enabled")
    return redirect(url_for('backup.settings'))


@backup_bp.route('/settings/add_chat', methods=['POST'])
def add_chat():
    raw_chat = request.form.get('chat_id', '').strip()
    if not raw_chat:
        return redirect(url_for('backup.chats', msg='Укажите ID чата или публичную ссылку t.me'))

    result = call_application("resolve_and_add_chat", raw_chat, timeout=50)
    if not result.ok:
        messages = {
            "invalid_input": "Допустим ID чата или публичная ссылка https://t.me/username; пригласительные ссылки не поддерживаются",
            "running": "Бэкап или сканирование уже выполняется",
            "busy": "Процесс запускается; чат не добавлен",
            "credentials_missing": "Не настроены API_ID/API_HASH Telegram",
            "session_missing": "Не найдена существующая пользовательская Telegram-сессия",
            "not_member": "Аккаунт Telegram не состоит в этом чате",
            "telegram_or_database_error": "Не удалось проверить чат или сохранить его",
        }
        return redirect(url_for('backup.chats', msg=messages.get(result.code, 'Не удалось добавить чат')))
    return redirect(url_for('backup.chats', msg=f'Чат {int(result.value)} добавлен'))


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
    # Keep the web preview aligned with the uploader's DatabaseManager setting.
    configured_root = None
    try:
        upload_settings = call_db("get_upload_settings", timeout=5)
        if isinstance(upload_settings, dict):
            candidate = upload_settings.get("base_path")
            if isinstance(candidate, str) and candidate.strip():
                configured_root = candidate.strip()
    except Exception:
        pass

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


@backup_bp.route('/yadisk/links', methods=['GET', 'POST'])
def yadisk_links():
    """Возвращает ограниченное число прямых ссылок для файлов бэкапа."""
    if request.method == 'POST':
        payload = request.get_json(silent=True)
        requested_paths = payload.get('paths') if isinstance(payload, dict) else None
        if not isinstance(requested_paths, list) or not all(
            isinstance(path, str) for path in requested_paths
        ):
            abort(400)
    else:
        raw_paths = request.args.get('paths', '')
        if not raw_paths:
            return jsonify({})
        # Keep support for older clients that used JSON or comma-separated GET paths.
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
            requested_paths = raw_paths.split(',')

    if not YA_TOKEN:
        return jsonify({})

    # Bound request work and reject paths outside the configured backup root.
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
    snapshot = call_db("generate_status_snapshot", timeout=20)
    running = is_running()
    age = get_heartbeat_age() if running else 0
    return render_template(
        'controls.html',
        running=running,
        heartbeat_age=age,
        active=snapshot['web']['active'],
        scan_progress=snapshot['web']['scan_progress'],
        fmt_size=fmt_size,
    )


app.register_blueprint(backup_bp)

if __name__ == '__main__':
    app.run(host='127.0.0.1', port=5000, debug=False)
