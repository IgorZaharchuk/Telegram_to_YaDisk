#!/usr/bin/env python3
"""
Единый модуль работы с базой данных SQLite
ВЕРСИЯ 0.19.0 — _write_lock ДЛЯ ВСЕХ ТРАНЗАКЦИЙ, COUNT(DISTINCT), SESSION_STATS
"""

__version__ = "0.19.0"

import os
import json
import asyncio
import logging
import time
import re
import signal
from collections import Counter
from pathlib import Path
from typing import Optional, Dict, List, Any, Tuple, Set, Callable, Awaitable

import sqlite3
import aiosqlite

logger = logging.getLogger(__name__)

_configured_db_path = Path(os.getenv("TG2YA_DB_PATH", "backup.db")).expanduser()
DB_FILE: str = str(
    _configured_db_path
    if _configured_db_path.is_absolute()
    else Path(__file__).resolve().parent / _configured_db_path
)
SCHEMA_VERSION: int = 7

# ========== КОНСТАНТЫ СОСТОЯНИЙ ФАЙЛОВ ==========
STATE_NEW: int = 0
STATE_SELECTED: int = 1
STATE_UPLOADED: int = 2
STATE_SKIPPED: int = 3
STATE_ERROR: int = 4
STATE_UNLOADED: int = 5

# ========== КОНСТАНТЫ СТАТУСОВ ОЧЕРЕДИ ==========
STATUS_PENDING_CHECK: str = "pending_check"
STATUS_PENDING_DOWNLOAD: str = "pending_download"
STATUS_PENDING_COMPRESS: str = "pending_compress"
STATUS_PENDING_UPLOAD: str = "pending_upload"
STATUS_COMPLETED: str = "completed"
STATUS_FAILED: str = "failed"

# ========== СХЕМА БД ==========
DB_SCHEMA: str = """
CREATE TABLE IF NOT EXISTS topics (chat_id INTEGER, topic_id INTEGER, topic_name TEXT, is_selected BOOLEAN DEFAULT 0, PRIMARY KEY (chat_id, topic_id));
CREATE TABLE IF NOT EXISTS files (chat_id INTEGER, topic_id INTEGER, message_id INTEGER, filename TEXT, remote_filename TEXT, remote_dir TEXT, force_overwrite INTEGER DEFAULT 0, file_type TEXT, size INTEGER, state INTEGER DEFAULT 5, attempts INTEGER DEFAULT 0, last_error TEXT, file_id TEXT, dc_id INTEGER, timestamp REAL, md5 TEXT, PRIMARY KEY (chat_id, message_id));
CREATE TABLE IF NOT EXISTS chat_names (chat_id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE IF NOT EXISTS queue_items (key TEXT PRIMARY KEY, chat_id INTEGER, message_id INTEGER, topic_id INTEGER, filename TEXT, remote_dir TEXT, local_path TEXT, compressed_path TEXT, file_size INTEGER, file_type TEXT, status TEXT DEFAULT 'pending_check', attempts INTEGER DEFAULT 0, max_attempts INTEGER DEFAULT 3, last_error TEXT, last_attempt_time REAL, created_at REAL, updated_at REAL, metadata TEXT, file_info TEXT);
CREATE TABLE IF NOT EXISTS queue_processing (key TEXT PRIMARY KEY, worker_id INTEGER, worker_type TEXT, started_at REAL, updated_at REAL, FOREIGN KEY (key) REFERENCES queue_items(key) ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS queue_retry (key TEXT PRIMARY KEY, retry_at REAL, FOREIGN KEY (key) REFERENCES queue_items(key) ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS active_progress (key TEXT PRIMARY KEY, stage TEXT, progress REAL, speed REAL, eta REAL, downloaded INTEGER, uploaded INTEGER, total_size INTEGER, updated_at REAL, FOREIGN KEY (key) REFERENCES queue_items(key) ON DELETE CASCADE);
CREATE TABLE IF NOT EXISTS history (id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp REAL, chat_id INTEGER, topic_id INTEGER, message_id INTEGER, filename TEXT, status TEXT, size INTEGER, compressed_size INTEGER, stage TEXT, error TEXT, details TEXT, chat_name TEXT, topic_name TEXT);
CREATE TABLE IF NOT EXISTS chat_stats (chat_id INTEGER PRIMARY KEY, total INTEGER DEFAULT 0, uploaded INTEGER DEFAULT 0, skipped INTEGER DEFAULT 0, errors INTEGER DEFAULT 0, compressed INTEGER DEFAULT 0, total_bytes INTEGER DEFAULT 0, uploaded_bytes INTEGER DEFAULT 0, saved_bytes INTEGER DEFAULT 0, updated_at REAL);
CREATE TABLE IF NOT EXISTS stage_stats (stage TEXT PRIMARY KEY, processed INTEGER DEFAULT 0, skipped INTEGER DEFAULT 0, from_cache INTEGER DEFAULT 0, success INTEGER DEFAULT 0, failed INTEGER DEFAULT 0, saved_bytes INTEGER DEFAULT 0, updated_at REAL);
CREATE TABLE IF NOT EXISTS file_errors (id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp REAL, chat_id INTEGER, chat_name TEXT, topic_id INTEGER, topic_name TEXT, message_id INTEGER, filename TEXT, stage TEXT, error TEXT);
CREATE TABLE IF NOT EXISTS system_errors (id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp REAL, component TEXT, error TEXT, details TEXT);
CREATE TABLE IF NOT EXISTS scan_progress (chat_id INTEGER PRIMARY KEY, chat_name TEXT, current_id INTEGER, max_id INTEGER, percent REAL, files_found INTEGER, current_topic TEXT, completed BOOLEAN DEFAULT 0, updated_at REAL);
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT, updated_at REAL);
CREATE TABLE IF NOT EXISTS app_state (key TEXT PRIMARY KEY, value TEXT, updated_at REAL);
CREATE INDEX IF NOT EXISTS idx_files_state ON files(state);
CREATE INDEX IF NOT EXISTS idx_files_chat_topic ON files(chat_id, topic_id);
CREATE INDEX IF NOT EXISTS idx_queue_status ON queue_items(status);
CREATE INDEX IF NOT EXISTS idx_queue_created ON queue_items(created_at);
CREATE INDEX IF NOT EXISTS idx_queue_chat_msg ON queue_items(chat_id, message_id);
CREATE INDEX IF NOT EXISTS idx_files_chat_msg_state ON files(chat_id, message_id, state);
CREATE INDEX IF NOT EXISTS idx_history_timestamp ON history(timestamp);
CREATE INDEX IF NOT EXISTS idx_history_chat ON history(chat_id);
"""


def _is_main_process_alive() -> bool:
    """Checks the configured PID record against the exact main.py process."""
    from process_control import get_owned_main_pid

    pid_file = os.getenv(
        "TG2YA_PID_FILE",
        str(Path(__file__).resolve().with_name("backup.pid")),
    )
    main_script = Path(__file__).resolve().with_name("main.py")
    return get_owned_main_pid(pid_file, str(main_script)) is not None


def fmt_size(b: int) -> str:
    """Форматирует размер в байтах в читаемый вид."""
    if b < 1024:
        return f"{b}B"
    if b < 1024**2:
        return f"{b/1024:.1f}KB"
    if b < 1024**3:
        return f"{b/(1024**2):.1f}MB"
    return f"{b/(1024**3):.1f}GB"


def _sanitize_name(name: str) -> str:
    """Очищает имя папки от недопустимых символов."""
    if not name:
        return "general"
    name = re.sub(r'\.{2,}', '_', name)
    name = re.sub(r'[<>:"/\\|?*]', '_', name)
    name = name.strip().replace(' ', '_')
    return re.sub(r'_+', '_', name)[:100]


def _sanitize_filename(filename: str) -> str:
    """Очищает имя файла от недопустимых символов."""
    if not filename:
        return "unnamed"
    filename = re.sub(r'[<>:"/\\|?*]', '_', filename)
    filename = re.sub(r'[\x00-\x1f\x7f]', '', filename)
    if len(filename) > 200:
        name, ext = os.path.splitext(filename)
        filename = name[:195] + ext
    return filename


def build_local_path(
    download_dir: str, chat_name: str, topic_name: str,
    filename: str, message_id: Optional[int] = None,
    chat_id: Optional[int] = None
) -> str:
    """Строит уникальный локальный путь для конкретного Telegram-сообщения."""
    safe_chat: str = _sanitize_name(chat_name)
    if chat_id is not None:
        safe_chat = f"{chat_id}_{safe_chat}"
    safe_topic: str = _sanitize_name(topic_name) if topic_name else "general"
    safe_filename: str = _sanitize_filename(filename)
    if message_id is not None:
        safe_filename = f"{message_id}_{safe_filename}"
    return os.path.join(download_dir, safe_chat, safe_topic, safe_filename)


def build_compressed_path(
    download_dir: str, chat_name: str, topic_name: str,
    filename: str, message_id: Optional[int] = None,
    chat_id: Optional[int] = None
) -> str:
    """Строит уникальный путь для сжатого файла."""
    base: str = build_local_path(
        download_dir, chat_name, topic_name, filename, message_id, chat_id
    )
    name, ext = os.path.splitext(base)
    if ext.lower() in ('.jpg', '.jpeg', '.png', '.heic', '.heif', '.webp', '.bmp', '.tiff'):
        return f"{name}_compressed.jpg"
    elif ext.lower() in ('.mp4', '.avi', '.mkv', '.mov', '.webm', '.flv', '.m4v', '.3gp'):
        return f"{name}_compressed.mp4"
    return f"{name}_compressed{ext}"


def calculate_md5(file_path: str) -> str:
    """Вычисляет MD5 хеш файла."""
    import hashlib
    hash_md5: hashlib._Hash = hashlib.md5()
    try:
        with open(file_path, "rb") as f:
            for chunk in iter(lambda: f.read(8192), b""):
                hash_md5.update(chunk)
        return hash_md5.hexdigest()
    except Exception:
        return ""


def is_valid_image(path: str) -> bool:
    """Проверяет, является ли файл валидным изображением."""
    try:
        from PIL import Image
        with Image.open(path) as img:
            img.verify()
        return True
    except Exception:
        return False


FFPROBE_TIMEOUT = 30.0


async def _stop_ffprobe_process(process: asyncio.subprocess.Process) -> None:
    """Завершает ffprobe (и его дочерние процессы) и дожидается выхода."""
    if process.returncode is not None:
        return

    try:
        if os.name == 'posix':
            os.killpg(process.pid, signal.SIGKILL)
        else:
            process.kill()
    except ProcessLookupError:
        pass
    except OSError:
        try:
            process.kill()
        except OSError:
            pass

    try:
        await asyncio.wait_for(process.communicate(), timeout=5.0)
    except asyncio.TimeoutError:
        try:
            process.kill()
        except OSError:
            pass
        await process.wait()


async def is_valid_video(path: str) -> bool:
    """Проверяет видео через ffprobe с ограничением времени и очисткой процесса."""
    import shutil

    if not shutil.which('ffprobe'):
        try:
            return os.path.getsize(path) > 0
        except OSError:
            return False

    process: Optional[asyncio.subprocess.Process] = None
    try:
        cmd: List[str] = [
            'ffprobe', '-v', 'quiet', '-print_format', 'json',
            '-show_streams', path
        ]
        process_kwargs = {
            "stdout": asyncio.subprocess.PIPE,
            "stderr": asyncio.subprocess.PIPE,
        }
        if os.name == 'posix':
            process_kwargs["start_new_session"] = True

        process = await asyncio.create_subprocess_exec(*cmd, **process_kwargs)
        stdout, _ = await asyncio.wait_for(
            process.communicate(), timeout=FFPROBE_TIMEOUT
        )
        if process.returncode != 0:
            return False

        data: dict = json.loads(stdout)
        return any(
            stream.get('codec_type') == 'video'
            for stream in data.get('streams', [])
        )

    except asyncio.TimeoutError:
        logger.warning("ffprobe timeout для %s", path)
        if process is not None:
            await _stop_ffprobe_process(process)
        return False
    except asyncio.CancelledError:
        if process is not None:
            await _stop_ffprobe_process(process)
        raise
    except Exception:
        if process is not None:
            await _stop_ffprobe_process(process)
        return False


class _LockedCursor:
    """Holds the shared connection lock until a read cursor is consumed."""
    def __init__(self, cursor: aiosqlite.Cursor, lock: asyncio.Lock) -> None:
        self._cursor = cursor
        self._lock = lock
        self._released = False

    def _release(self) -> None:
        if not self._released:
            self._released = True
            self._lock.release()

    async def fetchone(self):
        try:
            return await self._cursor.fetchone()
        finally:
            self._release()

    async def fetchall(self):
        try:
            return await self._cursor.fetchall()
        finally:
            self._release()

    async def fetchmany(self, size=None):
        try:
            return await self._cursor.fetchmany(size)
        finally:
            self._release()

    async def close(self):
        try:
            await self._cursor.close()
        finally:
            self._release()

    @property
    def rowcount(self):
        return self._cursor.rowcount

    def __getattr__(self, name):
        return getattr(self._cursor, name)

class DatabaseManager:
    """Менеджер базы данных SQLite."""
    
    _instance: Optional['DatabaseManager'] = None
    _db: Optional[aiosqlite.Connection] = None
    _lock: asyncio.Lock = asyncio.Lock()
    _write_lock: asyncio.Lock = asyncio.Lock()
    
    DEFAULT_PATHS: Dict[str, str] = {'download_dir': 'downloads'}
    DEFAULT_DOWNLOAD: Dict[str, int] = {'max_concurrent': 3, 'min_concurrent': 1, 'max_concurrent_max': 5, 'rate_limit_calls': 30, 'rate_limit_period': 60}
    DEFAULT_UPLOAD: Dict[str, Any] = {'base_path': '/tg_backup', 'min_free_space_mb': 100, 'rate_limit_calls': 100, 'rate_limit_period': 60, 'max_concurrent_uploads': 3, 'upload_timeout': 60}
    DEFAULT_COMPRESSION: Dict[str, Any] = {'photo_compression_enabled': True, 'video_compression_enabled': True, 'min_photo_size_kb': 500, 'image_quality': 92, 'convert_heic': True, 'min_video_size_mb': 15, 'min_video_duration': 10, 'video_crf': 23, 'video_preset': 'veryfast', 'video_threads': 2, 'photo_processes': 4, 'skip_efficient_codecs': True, 'use_cpulimit': True, 'video_cpu_limit': 50, 'low_priority': True}
    DEFAULT_QUEUE: Dict[str, int] = {'check_workers': 10, 'download_workers': 6, 'photo_workers': 2, 'video_workers': 1, 'upload_workers': 5}
    DEFAULT_TELEGRAM_CLIENT: Dict[str, Any] = {'topics_cache_ttl': 86400, 'dialogs_cache_ttl': 300, 'rate_limit_calls': 30, 'rate_limit_period': 60, 'max_concurrent_downloads': 3, 'min_concurrent_downloads': 1, 'max_concurrent_downloads_max': 8}
    DEFAULT_FILE_TYPES: Dict[str, List[str]] = {
        'photo': ['.jpg', '.jpeg', '.png', '.webp', '.heic', '.heif', '.gif', '.bmp', '.tiff'],
        'video': ['.mp4', '.avi', '.mkv', '.mov', '.wmv', '.webm', '.flv', '.m4v', '.3gp'],
        'audio': ['.mp3', '.wav', '.ogg', '.flac', '.m4a', '.aac', '.opus'],
        'document': ['.pdf', '.doc', '.docx', '.xls', '.xlsx', '.ppt', '.pptx', '.txt', '.rtf', '.md']
    }
    
    def __new__(cls) -> 'DatabaseManager':
        """Создаёт singleton экземпляр."""
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance
    
    def __init__(self) -> None:
        """Инициализирует менеджер БД."""
        self._cache: Dict[str, Any] = {}
        self._loaded: bool = False
        self._settings_lock: asyncio.Lock = asyncio.Lock()
    
    async def _migrate_schema(self) -> None:
        """Выполняет миграцию схемы БД до актуальной версии."""
        cursor: aiosqlite.Cursor = await self._db.execute("SELECT value FROM app_state WHERE key = 'schema_version'")
        row: Optional[aiosqlite.Row] = await cursor.fetchone()
        current_version: int = 1
        if row:
            try:
                stored_version = json.loads(row['value'])
                # The schema marker is untrusted persisted data. Only a
                # positive JSON integer is a valid version; values such as
                # null, strings, arrays, or booleans must trigger migration
                # from the oldest supported schema instead of a TypeError.
                if type(stored_version) is int and stored_version > 0:
                    current_version = stored_version
            except (TypeError, ValueError, json.JSONDecodeError):
                current_version = 1
        
        if current_version >= SCHEMA_VERSION:
            return
        
        logger.info(f"📦 Миграция схемы БД: v{current_version} → v{SCHEMA_VERSION}")
        
        if current_version < 4:
            await self._db.execute("""
                CREATE INDEX IF NOT EXISTS idx_files_state_selected 
                ON files(state, chat_id, topic_id, message_id) 
                WHERE state = 1
            """)
            await self._db.commit()
            current_version = 4
            await self._db.execute("INSERT OR REPLACE INTO app_state (key, value, updated_at) VALUES ('schema_version', ?, ?)", (json.dumps(current_version), time.time()))
            await self._db.commit()

        if current_version < 5:
            cursor = await self._db.execute("PRAGMA table_info(files)")
            columns = {row['name'] for row in await cursor.fetchall()}
            if 'remote_filename' not in columns:
                await self._db.execute("ALTER TABLE files ADD COLUMN remote_filename TEXT")
            current_version = 5
            await self._db.execute(
                "INSERT OR REPLACE INTO app_state (key, value, updated_at) VALUES ('schema_version', ?, ?)",
                (json.dumps(current_version), time.time())
            )
            await self._db.commit()

        if current_version < 6:
            cursor = await self._db.execute("PRAGMA table_info(files)")
            columns = {row['name'] for row in await cursor.fetchall()}
            if 'force_overwrite' not in columns:
                try:
                    await self._db.execute(
                        "ALTER TABLE files ADD COLUMN force_overwrite INTEGER NOT NULL DEFAULT 0"
                    )
                except sqlite3.OperationalError as error:
                    if "duplicate column name" not in str(error).lower():
                        raise
            current_version = 6
            await self._db.execute(
                "INSERT OR REPLACE INTO app_state (key, value, updated_at) VALUES ('schema_version', ?, ?)",
                (json.dumps(current_version), time.time())
            )
            await self._db.commit()

        if current_version < 7:
            cursor = await self._db.execute("PRAGMA table_info(files)")
            columns = {row['name'] for row in await cursor.fetchall()}
            if 'remote_dir' not in columns:
                try:
                    await self._db.execute("ALTER TABLE files ADD COLUMN remote_dir TEXT")
                except sqlite3.OperationalError as error:
                    if "duplicate column name" not in str(error).lower():
                        raise
            current_version = 7
            await self._db.execute(
                "INSERT OR REPLACE INTO app_state (key, value, updated_at) VALUES ('schema_version', ?, ?)",
                (json.dumps(current_version), time.time())
            )
            await self._db.commit()

        logger.info(f"✅ Миграция схемы завершена (v{SCHEMA_VERSION})")
    
    async def init(self) -> None:
        """Инициализирует подключение к БД и создаёт таблицы."""
        async with self._lock:
            if self._db is not None:
                return

            connection = await aiosqlite.connect(DB_FILE)
            self._db = connection
            try:
                connection.row_factory = aiosqlite.Row
                await connection.execute("PRAGMA foreign_keys = ON;")
                await connection.execute("PRAGMA journal_mode=WAL;")
                await connection.execute("PRAGMA synchronous=NORMAL;")
                await connection.execute("PRAGMA busy_timeout=15000;")
                await connection.execute("PRAGMA cache_size=-8000;")
                await connection.execute("PRAGMA temp_store=MEMORY;")
                await connection.executescript(DB_SCHEMA)
                await connection.commit()
                await self._migrate_schema()
                logger.info("🗄️ База данных инициализирована")
            except BaseException:
                # Do not leave a half-configured connection behind: a later
                # get_db()/get_connection() call must be able to retry init.
                if self._db is connection:
                    self._db = None
                try:
                    await connection.close()
                except Exception:
                    logger.warning("Не удалось закрыть SQLite после ошибки инициализации", exc_info=True)
                raise
    
    async def get_connection(self) -> aiosqlite.Connection:
        """Возвращает активное подключение к БД."""
        await self.init()
        return self._db
    
    async def execute(self, sql: str, params: tuple = ()) -> aiosqlite.Cursor:
        """Выполняет SQL с сериализацией относительно общих транзакций."""
        db: aiosqlite.Connection = await self.get_connection()
        statement = sql.lstrip().upper()
        is_read = statement.startswith(("SELECT", "PRAGMA", "WITH", "EXPLAIN"))
        if is_read:
            await self._write_lock.acquire()
            try:
                cursor = await db.execute(sql, params)
                return _LockedCursor(cursor, self._write_lock)
            except BaseException:
                self._write_lock.release()
                raise
        async with self._write_lock:
            return await db.execute(sql, params)

    async def executemany(self, sql: str, params: list) -> aiosqlite.Cursor:
        """Выполняет множественный SQL под общим write lock."""
        db: aiosqlite.Connection = await self.get_connection()
        async with self._write_lock:
            return await db.executemany(sql, params)

    async def commit(self) -> None:
        """Фиксирует транзакцию под общим write lock."""
        async with self._write_lock:
            if self._db:
                await self._db.commit()

    async def rollback(self) -> None:
        """Откатывает транзакцию под общим write lock."""
        async with self._write_lock:
            if self._db:
                await self._db.rollback()
    
    async def close(self) -> None:
        """Закрывает подключение после завершения всех транзакций."""
        async with self._write_lock:
            if self._db:
                connection = self._db
                self._db = None
                await connection.close()
                logger.info("🔌 База данных закрыта")

    async def checkpoint(self) -> None:
        """Выполняет WAL checkpoint под общим write lock."""
        async with self._write_lock:
            if self._db:
                await self._db.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                logger.debug("✅ Checkpoint выполнен")
    
    async def _with_read_snapshot(
        self, operation: Callable[[aiosqlite.Connection], Awaitable[Any]]
    ) -> Any:
        """Run related SELECTs against one SQLite read snapshot."""
        async with self._write_lock:
            db = await self.get_connection()
            await db.execute("BEGIN")
            try:
                result = await operation(db)
                await db.commit()
                return result
            except BaseException:
                await db.rollback()
                raise

    async def get_queue_page(self, page: int = 1, per_page: int = 50) -> dict:
        """Returns a paginated queue view and its status counts."""
        page = max(1, int(page))
        per_page = max(1, min(int(per_page), 500))
        offset = (page - 1) * per_page

        async def op(db):
            cursor = await db.execute("SELECT COUNT(*) FROM queue_items")
            total = (await cursor.fetchone())[0]
            cursor = await db.execute(
                """SELECT qi.*, qp.worker_type, ap.progress, ap.speed, ap.stage,
                          cn.name AS chat_name, t.topic_name
                   FROM queue_items qi
                   LEFT JOIN queue_processing qp ON qi.key = qp.key
                   LEFT JOIN active_progress ap ON qi.key = ap.key
                   LEFT JOIN chat_names cn ON qi.chat_id = cn.chat_id
                   LEFT JOIN topics t ON qi.chat_id = t.chat_id AND qi.topic_id = t.topic_id
                   ORDER BY qi.created_at DESC LIMIT ? OFFSET ?""",
                (per_page, offset)
            )
            items = [dict(item) for item in await cursor.fetchall()]
            cursor = await db.execute(
                "SELECT status, COUNT(*) AS cnt FROM queue_items GROUP BY status"
            )
            status_counts = {item['status']: item['cnt'] for item in await cursor.fetchall()}
            return {'total': total, 'items': items, 'status_counts': status_counts}
        return await self._with_read_snapshot(op)

    async def get_history_page(self, page: int = 1, per_page: int = 50) -> dict:
        """Returns a paginated history slice using the panel's existing grouping window."""
        page = max(1, int(page))
        per_page = max(1, min(int(per_page), 500))
        offset = (page - 1) * per_page

        async def op(db):
            cursor = await db.execute("SELECT COUNT(*) FROM history")
            total = (await cursor.fetchone())[0]
            cursor = await db.execute(
                "SELECT * FROM history ORDER BY timestamp DESC LIMIT ? OFFSET ?",
                (per_page * 3, offset)
            )
            return {'total': total, 'items': [dict(item) for item in await cursor.fetchall()]}
        return await self._with_read_snapshot(op)

    async def get_error_lists(
        self, file_limit: int = 300, system_limit: int = 100
    ) -> dict:
        """Returns file and system errors from one read snapshot."""
        async def op(db):
            cursor = await db.execute(
                "SELECT * FROM file_errors ORDER BY timestamp DESC LIMIT ?",
                (max(1, min(int(file_limit), 5000)),)
            )
            file_errors = [dict(item) for item in await cursor.fetchall()]
            cursor = await db.execute(
                "SELECT * FROM system_errors ORDER BY timestamp DESC LIMIT ?",
                (max(1, min(int(system_limit), 5000)),)
            )
            system_errors = [dict(item) for item in await cursor.fetchall()]
            return {'file_errors': file_errors, 'system_errors': system_errors}
        return await self._with_read_snapshot(op)

    async def get_chats_overview(self, chat_ids: List[int]) -> List[dict]:
        """Returns names, statistics, scan progress and topic counts for configured chats."""
        normalized = list(dict.fromkeys(int(value) for value in chat_ids))
        if not normalized:
            return []

        async def op(db):
            result = []
            for chat_id in normalized:
                cursor = await db.execute(
                    "SELECT name FROM chat_names WHERE chat_id = ?", (chat_id,)
                )
                name_row = await cursor.fetchone()
                cursor = await db.execute(
                    "SELECT * FROM chat_stats WHERE chat_id = ?", (chat_id,)
                )
                stats_row = await cursor.fetchone()
                cursor = await db.execute(
                    "SELECT * FROM scan_progress WHERE chat_id = ?", (chat_id,)
                )
                scan_row = await cursor.fetchone()
                cursor = await db.execute(
                    "SELECT COUNT(*) FROM topics WHERE chat_id = ?", (chat_id,)
                )
                topics_count = (await cursor.fetchone())[0]
                result.append({
                    'id': chat_id,
                    'name': name_row['name'] if name_row and name_row['name'] else f"Chat {chat_id}",
                    'stats': dict(stats_row) if stats_row else {},
                    'topics_count': topics_count,
                    'scan': dict(scan_row) if scan_row else {},
                })
            return result
        return await self._with_read_snapshot(op)

    async def get_chat_detail(self, chat_id: int) -> dict:
        """Returns chat details and topic counts from one read snapshot."""
        async def op(db):
            cursor = await db.execute(
                "SELECT name FROM chat_names WHERE chat_id = ?", (chat_id,)
            )
            name_row = await cursor.fetchone()
            cursor = await db.execute(
                "SELECT * FROM chat_stats WHERE chat_id = ?", (chat_id,)
            )
            stats_row = await cursor.fetchone()
            cursor = await db.execute(
                "SELECT * FROM scan_progress WHERE chat_id = ?", (chat_id,)
            )
            scan_row = await cursor.fetchone()
            cursor = await db.execute(
                """SELECT t.*,
                          COUNT(f.message_id) AS files_count,
                          SUM(CASE WHEN f.state = ? THEN 1 ELSE 0 END) AS uploaded_count,
                          SUM(CASE WHEN f.state = ? THEN 1 ELSE 0 END) AS selected_count,
                          SUM(CASE WHEN f.state = ? THEN 1 ELSE 0 END) AS error_count
                   FROM topics t LEFT JOIN files f
                     ON f.chat_id = t.chat_id AND f.topic_id = t.topic_id
                   WHERE t.chat_id = ?
                   GROUP BY t.chat_id, t.topic_id
                   ORDER BY t.topic_name""",
                (STATE_UPLOADED, STATE_SELECTED, STATE_ERROR, chat_id)
            )
            topics = [dict(item) for item in await cursor.fetchall()]
            for topic in topics:
                for key in ('uploaded_count', 'selected_count', 'error_count'):
                    topic[key] = topic[key] or 0
            return {
                'chat_id': chat_id,
                'name': name_row['name'] if name_row and name_row['name'] else f"Chat {chat_id}",
                'stats': dict(stats_row) if stats_row else {},
                'scan': dict(scan_row) if scan_row else {},
                'topics': topics,
            }
        return await self._with_read_snapshot(op)

    async def get_topic_files_page(
        self, chat_id: int, topic_id: int, type_filter: str = 'all',
        status_filter: str = 'all', sort_by: str = 'date',
        sort_order: str = 'desc', page: int = 1, per_page: int = 30
    ) -> dict:
        """Returns a filtered, sorted topic page and unfiltered topic statistics."""
        page = max(1, int(page))
        per_page = max(1, min(int(per_page), 500))
        sort_map = {'date': 'timestamp', 'name': 'filename', 'size': 'size'}
        sort_column = sort_map.get(sort_by, 'timestamp')
        order = 'DESC' if sort_order == 'desc' else 'ASC'
        state_map = {
            'uploaded': STATE_UPLOADED, 'new': STATE_NEW,
            'selected': STATE_SELECTED, 'error': STATE_ERROR,
            'skipped': STATE_SKIPPED, 'unloaded': STATE_UNLOADED,
        }
        conditions = ["chat_id = ?", "topic_id = ?"]
        params: List[Any] = [chat_id, topic_id]
        if type_filter != 'all':
            conditions.append("file_type = ?")
            params.append(type_filter)
        if status_filter in state_map:
            conditions.append("state = ?")
            params.append(state_map[status_filter])
        elif status_filter == 'unuploaded':
            conditions.append("state IN (?, ?, ?)")
            params.extend((STATE_UNLOADED, STATE_NEW, STATE_ERROR))
        where = " AND ".join(conditions)

        async def op(db):
            cursor = await db.execute(
                f"SELECT COUNT(*) FROM files WHERE {where}", tuple(params)
            )
            total = (await cursor.fetchone())[0]
            cursor = await db.execute(
                f"SELECT * FROM files WHERE {where} ORDER BY {sort_column} {order} LIMIT ? OFFSET ?",
                (*params, per_page, (page - 1) * per_page)
            )
            files = [dict(item) for item in await cursor.fetchall()]
            cursor = await db.execute(
                """SELECT COUNT(*) AS total,
                          SUM(CASE WHEN state = ? THEN 1 ELSE 0 END) AS uploaded,
                          SUM(CASE WHEN state = ? THEN 1 ELSE 0 END) AS selected,
                          SUM(CASE WHEN state = ? THEN 1 ELSE 0 END) AS error,
                          SUM(CASE WHEN state = ? THEN 1 ELSE 0 END) AS new,
                          SUM(CASE WHEN state = ? THEN 1 ELSE 0 END) AS unloaded
                   FROM files WHERE chat_id = ? AND topic_id = ?""",
                (STATE_UPLOADED, STATE_SELECTED, STATE_ERROR, STATE_NEW, STATE_UNLOADED,
                 chat_id, topic_id)
            )
            stats_row = await cursor.fetchone()
            cursor = await db.execute(
                "SELECT name FROM chat_names WHERE chat_id = ?", (chat_id,)
            )
            name_row = await cursor.fetchone()
            cursor = await db.execute(
                "SELECT * FROM topics WHERE chat_id = ? AND topic_id = ?",
                (chat_id, topic_id)
            )
            topic_row = await cursor.fetchone()
            return {
                'total': total,
                'files': files,
                'stats': {key: (stats_row[key] or 0) for key in
                          ('total', 'uploaded', 'selected', 'error', 'new', 'unloaded')},
                'chat_name': name_row['name'] if name_row and name_row['name'] else f"Chat {chat_id}",
                'topic': dict(topic_row) if topic_row else {
                    'topic_name': f'Topic {topic_id}', 'is_selected': False
                },
            }
        return await self._with_read_snapshot(op)

    async def get_topics(self, chat_id: int) -> List[dict]:
        """Возвращает список тем чата."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT topic_id, topic_name, is_selected FROM topics WHERE chat_id = ?", (chat_id,))
        return [dict(r) for r in await cursor.fetchall()]
    
    async def update_topics(self, chat_id: int, topics_dict: Dict[str, str]) -> None:
        """Атомарно добавляет и обновляет темы, сохраняя пользовательский выбор."""
        async def op(db_conn):
            for topic_id, topic_name in topics_dict.items():
                await db_conn.execute(
                    "INSERT OR IGNORE INTO topics (chat_id, topic_id, topic_name) VALUES (?, ?, ?)",
                    (chat_id, int(topic_id), topic_name)
                )
                await db_conn.execute(
                    "UPDATE topics SET topic_name = ? WHERE chat_id = ? AND topic_id = ?",
                    (topic_name, chat_id, int(topic_id))
                )
        await self._with_transaction(op)
    
    async def get_chat_name(self, chat_id: int) -> str:
        """Возвращает имя чата."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT name FROM chat_names WHERE chat_id = ?", (chat_id,))
        row: Optional[aiosqlite.Row] = await cursor.fetchone()
        if row and row['name']:
            return row['name']
        cursor = await self.execute("SELECT topic_name FROM topics WHERE chat_id = ? LIMIT 1", (chat_id,))
        row = await cursor.fetchone()
        return row['topic_name'] if row else f"Chat {chat_id}"
    
    async def set_chat_name(self, chat_id: int, name: str) -> None:
        """Атомарно устанавливает имя чата."""
        async def op(db_conn):
            await db_conn.execute(
                "INSERT OR REPLACE INTO chat_names (chat_id, name) VALUES (?, ?)",
                (chat_id, name)
            )
        await self._with_transaction(op)
    
    async def get_files(self, chat_id: int, topic_id: Optional[int] = None, state_filter: Optional[int] = None) -> List[dict]:
        """Возвращает список файлов с опциональной фильтрацией."""
        if topic_id is not None:
            if state_filter is not None:
                cursor: aiosqlite.Cursor = await self.execute("SELECT * FROM files WHERE chat_id = ? AND topic_id = ? AND state = ?", (chat_id, topic_id, state_filter))
            else:
                cursor = await self.execute("SELECT * FROM files WHERE chat_id = ? AND topic_id = ?", (chat_id, topic_id))
        else:
            if state_filter is not None:
                cursor = await self.execute("SELECT * FROM files WHERE chat_id = ? AND state = ?", (chat_id, state_filter))
            else:
                cursor = await self.execute("SELECT * FROM files WHERE chat_id = ?", (chat_id,))
        return [dict(r) for r in await cursor.fetchall()]
    
    async def get_unuploaded_files(self, chat_id: int, topic_id: int, limit: Optional[int] = None) -> List[dict]:
        """Возвращает нескачанные файлы из выбранной темы."""
        sql: str = """
            SELECT * FROM files 
            WHERE chat_id = ? AND topic_id = ? 
            AND state IN (?, ?, ?)
            ORDER BY message_id
        """
        params: List[Any] = [chat_id, topic_id, STATE_UNLOADED, STATE_NEW, STATE_SELECTED]
        if limit is not None:
            sql += " LIMIT ?"
            params.append(limit)
        cursor: aiosqlite.Cursor = await self.execute(sql, tuple(params))
        return [dict(row) for row in await cursor.fetchall()]
    
    async def get_selected_files(self, chat_id: int, topic_id: int) -> List[dict]:
        """Возвращает выбранные файлы темы."""
        return await self.get_files(chat_id, topic_id, STATE_SELECTED)
    
    async def add_files(self, chat_id: int, topic_id: int, files_info: List[dict], topic_name: Optional[str] = None, remote_dir: Optional[str] = None) -> List[str]:
        """Обновляет метаданные заменённых вложений, сохраняя статус неизменившихся."""
        async def op(db_conn):
            if topic_name:
                await db_conn.execute(
                    """INSERT INTO topics (chat_id, topic_id, topic_name) VALUES (?, ?, ?)
                       ON CONFLICT(chat_id, topic_id) DO UPDATE SET topic_name = excluded.topic_name""",
                    (chat_id, topic_id, topic_name)
                )
            cursor = await db_conn.execute("SELECT * FROM files WHERE chat_id = ?", (chat_id,))
            existing = {row["message_id"]: dict(row) for row in await cursor.fetchall()}
            cursor = await db_conn.execute("SELECT is_selected FROM topics WHERE chat_id = ? AND topic_id = ?", (chat_id, topic_id))
            topic_row = await cursor.fetchone()
            topic_selected = bool(topic_row and topic_row["is_selected"])
            stale_paths = []
            batch_id_counts = Counter(int(info["message_id"]) for info in files_info)
            now = time.time()
            for info in files_info:
                message_id = int(info["message_id"])
                old = existing.get(message_id)
                values = (topic_id, info["filename"], info.get("type", "document"), info.get("size", 0),
                          info.get("file_id"), info.get("dc_id"), info.get("timestamp", now),
                          info.get("md5", old.get("md5") if old else None))
                if old is None:
                    try:
                        await db_conn.execute(
                            """INSERT INTO files (chat_id, topic_id, message_id, filename, file_type, size, state,
                               attempts, last_error, file_id, dc_id, timestamp, md5)
                               VALUES (?, ?, ?, ?, ?, ?, ?, 0, '', ?, ?, ?, ?)""",
                            (chat_id, values[0], message_id, values[1], values[2], values[3], info.get("state", STATE_UNLOADED),
                             values[4], values[5], values[6], values[7])
                        )
                    except sqlite3.IntegrityError as error:
                        conflict_row = None
                        database_list = None
                        diagnostic_error = None
                        try:
                            conflict_cursor = await db_conn.execute(
                                "SELECT message_id, typeof(message_id) AS message_id_type, topic_id "
                                "FROM files WHERE chat_id = ? AND message_id = ?",
                                (chat_id, message_id)
                            )
                            conflict_row = await conflict_cursor.fetchone()
                            database_cursor = await db_conn.execute("PRAGMA database_list")
                            database_list = [dict(row) for row in await database_cursor.fetchall()]
                        except Exception as diagnostic_exception:
                            diagnostic_error = repr(diagnostic_exception)
                        same_text_keys = [
                            {"value": repr(key), "type": type(key).__name__}
                            for key in existing
                            if str(key) == str(message_id)
                        ]
                        logger.error(
                            "FILES_INSERT_CONFLICT_DIAGNOSTIC chat_id=%r topic_id=%r "
                            "message_id=%r message_id_type=%s batch_occurrences=%d "
                            "existing_dict_match=%s same_text_existing_keys=%r db_row=%r "
                            "sqlite_errorcode=%r sqlite_errorname=%r database_list=%r "
                            "connection_id=%r in_transaction=%r diagnostic_error=%r",
                            chat_id, topic_id, message_id, type(message_id).__name__,
                            batch_id_counts[message_id], message_id in existing,
                            same_text_keys, dict(conflict_row) if conflict_row else None,
                            getattr(error, "sqlite_errorcode", None),
                            getattr(error, "sqlite_errorname", None),
                            database_list, id(db_conn), db_conn.in_transaction,
                            diagnostic_error, exc_info=True
                        )
                        raise
                    existing[message_id] = {
                        "topic_id": values[0], "filename": values[1],
                        "file_type": values[2], "size": values[3],
                        "file_id": values[4], "dc_id": values[5],
                        "timestamp": values[6], "md5": values[7],
                        "state": info.get("state", STATE_UNLOADED),
                    }
                    continue
                old_values = (old["topic_id"], old["filename"], old["file_type"], old["size"], old["file_id"],
                              old["dc_id"], old["timestamp"], old["md5"])
                if old_values == values:
                    if remote_dir is not None:
                        await db_conn.execute("UPDATE queue_items SET remote_dir = ? WHERE key = ?", (remote_dir, f"{chat_id}:{message_id}"))
                    continue
                new_state = STATE_SELECTED if old["state"] == STATE_SELECTED or topic_selected else STATE_UNLOADED
                await db_conn.execute(
                    """UPDATE files SET topic_id=?, filename=?, file_type=?, size=?, state=?, attempts=0,
                       last_error=NULL, file_id=?, dc_id=?, timestamp=?, md5=NULL, remote_filename=NULL
                       WHERE chat_id=? AND message_id=?""",
                    (topic_id, values[1], values[2], values[3], new_state, values[4], values[5], values[6], chat_id, message_id)
                )
                key = f"{chat_id}:{message_id}"
                cursor = await db_conn.execute("SELECT local_path, compressed_path, metadata FROM queue_items WHERE key=?", (key,))
                queued = await cursor.fetchone()
                if queued:
                    stale_paths.extend(path for path in (queued["local_path"], queued["compressed_path"]) if path)
                    metadata = json.loads(queued["metadata"]) if queued["metadata"] else {}
                    metadata["topic_id"] = topic_id
                    await db_conn.execute(
                        """UPDATE queue_items SET topic_id=?, remote_dir=?, filename=?, file_type=?, file_size=?, file_info=?, metadata=?,
                           local_path='', compressed_path='', status=?, attempts=0, last_error=NULL,
                           last_attempt_time=NULL, updated_at=? WHERE key=?""",
                        (topic_id, remote_dir, values[1], values[2], values[3], json.dumps(info, ensure_ascii=False),
                         json.dumps(metadata, ensure_ascii=False), STATUS_PENDING_CHECK, now, key)
                    )
                    for table in ("queue_retry", "queue_processing", "active_progress"):
                        await db_conn.execute(f"DELETE FROM {table} WHERE key=?", (key,))
            cursor = await db_conn.execute("SELECT COUNT(*), COALESCE(SUM(size), 0) FROM files WHERE chat_id=?", (chat_id,))
            total, total_bytes = await cursor.fetchone()
            await db_conn.execute(
                """INSERT INTO chat_stats (chat_id, total, total_bytes, updated_at) VALUES (?, ?, ?, ?)
                   ON CONFLICT(chat_id) DO UPDATE SET total=excluded.total, total_bytes=excluded.total_bytes,
                   updated_at=excluded.updated_at""",
                (chat_id, total, total_bytes, now)
            )
            return stale_paths
        return await self._with_transaction(op)

    async def reconcile_full_scan_snapshot(
        self, chat_id: int, new_message_ids: Set[int],
        actual_topic_ids: Set[int], topics_load_complete: bool
    ) -> List[Tuple[int, str]]:
        """Removes stale files and topics after a verified complete Telegram scan."""
        new_ids = {int(value) for value in new_message_ids}
        actual_ids = {int(value) for value in actual_topic_ids}
        removed_topics: List[Tuple[int, str]] = []

        async def op(db_conn):
            if topics_load_complete:
                cursor = await db_conn.execute(
                    "SELECT topic_id, topic_name FROM topics WHERE chat_id = ?",
                    (chat_id,)
                )
                db_topics = await cursor.fetchall()
                for topic in db_topics:
                    topic_id = int(topic['topic_id'])
                    if topic_id not in actual_ids and topic_id != 0:
                        for table in ("queue_retry", "active_progress", "queue_processing"):
                            await db_conn.execute(
                                "DELETE FROM " + table + " WHERE key IN "
                                "(SELECT key FROM queue_items WHERE chat_id = ? AND topic_id = ?)",
                                (chat_id, topic_id)
                            )
                        await db_conn.execute(
                            "DELETE FROM queue_items WHERE chat_id = ? AND topic_id = ?",
                            (chat_id, topic_id)
                        )
                        await db_conn.execute(
                            "DELETE FROM topics WHERE chat_id = ? AND topic_id = ?",
                            (chat_id, topic_id)
                        )
                        await db_conn.execute(
                            "DELETE FROM files WHERE chat_id = ? AND topic_id = ?",
                            (chat_id, topic_id)
                        )
                        removed_topics.append((topic_id, topic['topic_name']))

            cursor = await db_conn.execute(
                "SELECT message_id FROM files WHERE chat_id = ?", (chat_id,)
            )
            existing_ids = {row['message_id'] for row in await cursor.fetchall()}
            for message_id in existing_ids - new_ids:
                key = f"{chat_id}:{message_id}"
                for table in ("queue_retry", "active_progress", "queue_processing", "queue_items"):
                    await db_conn.execute(
                        "DELETE FROM " + table + " WHERE key = ?", (key,)
                    )
                await db_conn.execute(
                    "DELETE FROM files WHERE chat_id = ? AND message_id = ?",
                    (chat_id, message_id)
                )

            cursor = await db_conn.execute(
                "SELECT key, message_id FROM queue_items WHERE chat_id = ?",
                (chat_id,)
            )
            for queued in await cursor.fetchall():
                if queued['message_id'] not in new_ids:
                    for table in ("queue_retry", "active_progress", "queue_processing", "queue_items"):
                        await db_conn.execute(
                            "DELETE FROM " + table + " WHERE key = ?", (queued['key'],)
                        )
            return removed_topics

        return await self._with_transaction(op)

    async def recalculate_chat_file_stats(self, chat_id: int) -> None:
        """Recalculates the chat's file totals after a full scan reconciliation."""
        async def op(db_conn):
            cursor = await db_conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(size), 0) FROM files WHERE chat_id = ?",
                (chat_id,)
            )
            row = await cursor.fetchone()
            actual_total, actual_bytes = row[0], row[1] or 0
            cursor = await db_conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(size), 0) FROM files "
                "WHERE chat_id = ? AND state IN (?, ?)",
                (chat_id, STATE_UPLOADED, STATE_SKIPPED)
            )
            uploaded_row = await cursor.fetchone()
            actual_uploaded, uploaded_bytes = uploaded_row[0], uploaded_row[1] or 0
            await db_conn.execute(
                "UPDATE chat_stats SET total = ?, uploaded = ?, total_bytes = ?, "
                "uploaded_bytes = ?, updated_at = ? WHERE chat_id = ?",
                (actual_total, actual_uploaded, actual_bytes, uploaded_bytes, time.time(), chat_id)
            )

        await self._with_transaction(op)

    async def update_file_state(self, chat_id: int, message_id: int, state: int) -> bool:
        """Обновляет статус файла."""
        async def op(db_conn):
            cursor = await db_conn.execute("UPDATE files SET state = ?, attempts = 0, last_error = NULL WHERE chat_id = ? AND message_id = ?", (state, chat_id, message_id))
            return cursor.rowcount > 0
        return await self._with_transaction(op)
    
    async def _with_transaction(self, operation: Callable[[aiosqlite.Connection], Awaitable[Any]], max_retries: int = 5) -> Any:
        """Выполняет операцию в транзакции с retry при блокировках."""
        last_error = None
        for attempt in range(max_retries):
            try:
                async with self._write_lock:
                    db: aiosqlite.Connection = await self.get_connection()
                    await db.execute("BEGIN IMMEDIATE")
                    try:
                        result: Any = await operation(db)
                        await db.commit()
                        return result
                    except BaseException:
                        try:
                            await db.rollback()
                        except Exception as rollback_error:
                            logger.error("❌ Не удалось откатить транзакцию SQLite: %s", rollback_error)
                        raise
            except (sqlite3.OperationalError, aiosqlite.OperationalError) as e:
                last_error = e
                if 'locked' in str(e).lower() or 'busy' in str(e).lower():
                    if attempt < max_retries - 1:
                        delay = 0.1 * (2 ** attempt)
                        logger.debug(f"🔄 БД занята, повтор через {delay:.2f}с (попытка {attempt+1}/{max_retries})")
                        import asyncio as _asyncio
                        await _asyncio.sleep(delay)
                        continue
                raise
            except Exception as e:
                last_error = e
                raise
        raise last_error or Exception("Max retries exceeded for DB transaction")

    async def claim_next_queue_item(
        self, status: str, worker_id: str, worker_type: str,
        file_type: Optional[str] = None
    ) -> Optional[str]:
        """Atomically claims the next eligible queue item for one worker."""
        now = time.time()

        async def op(db_conn):
            cursor = await db_conn.execute(
                """INSERT OR IGNORE INTO queue_processing
                       (key, worker_id, worker_type, started_at, updated_at)
                   SELECT key, ?, ?, ?, ?
                   FROM queue_items
                   WHERE status = ?
                     AND (? IS NULL OR file_type = ?)
                     AND key NOT IN (SELECT key FROM queue_processing)
                     AND COALESCE(
                         (SELECT retry_at FROM queue_retry WHERE queue_retry.key = queue_items.key),
                         0
                     ) <= ?
                   ORDER BY created_at
                   LIMIT 1
                   RETURNING key""",
                (worker_id, worker_type, now, now, status, file_type, file_type, now)
            )
            row = await cursor.fetchone()
            return row['key'] if row else None

        return await self._with_transaction(op)

    async def release_queue_claim(self, key: str, worker_id: str) -> bool:
        """Releases a worker claim and its progress only while still owned."""
        async def op(db_conn):
            cursor = await db_conn.execute(
                "SELECT worker_id FROM queue_processing WHERE key = ?", (key,)
            )
            row = await cursor.fetchone()
            if not row or row['worker_id'] != worker_id:
                return False
            await db_conn.execute("DELETE FROM active_progress WHERE key = ?", (key,))
            await db_conn.execute(
                "DELETE FROM queue_processing WHERE key = ? AND worker_id = ?",
                (key, worker_id)
            )
            return True

        return await self._with_transaction(op)

    async def update_queue_item(
        self, key: str, status: Optional[str], attempts: int,
        last_error: str, release: bool = True, worker_id: Optional[str] = None
    ) -> bool:
        """Updates queue state and optionally releases a claim, checking ownership."""
        async def op(db_conn):
            if worker_id and release:
                cursor = await db_conn.execute(
                    "SELECT worker_id FROM queue_processing WHERE key = ?", (key,)
                )
                row = await cursor.fetchone()
                if not row or row['worker_id'] != worker_id:
                    return False
            if status:
                await db_conn.execute(
                    "UPDATE queue_items SET status = ?, attempts = ?, last_error = ?, "
                    "updated_at = ? WHERE key = ?",
                    (status, attempts, last_error, time.time(), key)
                )
            if release and worker_id:
                await db_conn.execute("DELETE FROM active_progress WHERE key = ?", (key,))
                await db_conn.execute(
                    "DELETE FROM queue_processing WHERE key = ? AND worker_id = ?",
                    (key, worker_id)
                )
            return True

        return await self._with_transaction(op)

    async def complete_queue_item(
        self, key: str, worker_id: Optional[str] = None
    ) -> bool:
        """Deletes a completed queue item only if the optional worker still owns it."""
        async def op(db_conn):
            if worker_id:
                cursor = await db_conn.execute(
                    "SELECT worker_id FROM queue_processing WHERE key = ?", (key,)
                )
                row = await cursor.fetchone()
                if not row or row['worker_id'] != worker_id:
                    return False
            await db_conn.execute("DELETE FROM active_progress WHERE key = ?", (key,))
            await db_conn.execute("DELETE FROM queue_retry WHERE key = ?", (key,))
            await db_conn.execute("DELETE FROM queue_processing WHERE key = ?", (key,))
            await db_conn.execute("DELETE FROM queue_items WHERE key = ?", (key,))
            return True

        return await self._with_transaction(op)

    async def fail_queue_item(
        self, key: str, chat_id: int, message_id: int,
        worker_id: Optional[str], error: str, status: str,
        attempts: int, last_attempt_time: float,
        retry_delay: Optional[float] = None,
        compressed_path: Optional[str] = None,
    ) -> str:
        """Atomically records a worker failure without resurrecting deselected files."""
        async def op(db_conn):
            if worker_id:
                cursor = await db_conn.execute(
                    "SELECT worker_id FROM queue_processing WHERE key = ?", (key,)
                )
                row = await cursor.fetchone()
                if not row or row['worker_id'] != worker_id:
                    return "ignored"

            cursor = await db_conn.execute(
                "SELECT state FROM files WHERE chat_id = ? AND message_id = ?",
                (chat_id, message_id)
            )
            state_row = await cursor.fetchone()
            if not state_row or state_row['state'] != STATE_SELECTED:
                for table in ('queue_retry', 'active_progress', 'queue_processing', 'queue_items'):
                    await db_conn.execute(
                        "DELETE FROM " + table + " WHERE key = ?", (key,)
                    )
                return "deselected"

            await db_conn.execute("DELETE FROM queue_retry WHERE key = ?", (key,))
            await db_conn.execute("DELETE FROM active_progress WHERE key = ?", (key,))
            await db_conn.execute("DELETE FROM queue_processing WHERE key = ?", (key,))

            if compressed_path:
                await db_conn.execute(
                    "UPDATE queue_items SET compressed_path = ? WHERE key = ?",
                    (compressed_path, key)
                )

            now = time.time()
            await db_conn.execute(
                """UPDATE queue_items SET status = ?, attempts = ?,
                   last_error = ?, last_attempt_time = ?, updated_at = ? WHERE key = ?""",
                (status, attempts, error, last_attempt_time, now, key)
            )

            if status == STATUS_FAILED:
                await db_conn.execute(
                    "UPDATE files SET state = ? WHERE chat_id = ? AND message_id = ?",
                    (STATE_ERROR, chat_id, message_id)
                )
                return "failed"

            if retry_delay is not None:
                await db_conn.execute(
                    "INSERT OR REPLACE INTO queue_retry (key, retry_at) VALUES (?, ?)",
                    (key, time.time() + retry_delay)
                )
            return "retry"

        return await self._with_transaction(op)

    async def recover_stuck_queue_items(self, stuck_before: float) -> dict:
        """Recovers stale worker claims and removes orphan queue state atomically."""
        rollback_map = {
            STATUS_PENDING_UPLOAD: STATUS_PENDING_COMPRESS,
            STATUS_PENDING_COMPRESS: STATUS_PENDING_DOWNLOAD,
            STATUS_PENDING_DOWNLOAD: STATUS_PENDING_CHECK,
        }

        async def op(db_conn):
            cursor = await db_conn.execute(
                """SELECT qi.key, qi.chat_id, qi.message_id, qi.filename,
                          qi.status, qi.attempts, qi.max_attempts,
                          f.state AS file_state
                   FROM queue_items qi
                   JOIN queue_processing qp ON qi.key = qp.key
                   LEFT JOIN files f
                     ON f.chat_id = qi.chat_id AND f.message_id = qi.message_id
                   WHERE qp.updated_at < ?""",
                (stuck_before,)
            )
            stuck_rows = await cursor.fetchall()
            recovered = []
            stuck_count = 0

            for row in stuck_rows:
                attempts = row['attempts'] or 0
                max_attempts = row['max_attempts'] if row['max_attempts'] else 3
                key = row['key']
                await db_conn.execute("DELETE FROM queue_processing WHERE key = ?", (key,))
                await db_conn.execute("DELETE FROM active_progress WHERE key = ?", (key,))
                await db_conn.execute("DELETE FROM queue_retry WHERE key = ?", (key,))

                if row['file_state'] != STATE_SELECTED:
                    await db_conn.execute("DELETE FROM queue_items WHERE key = ?", (key,))
                    continue

                now = time.time()
                if attempts >= max_attempts:
                    await db_conn.execute(
                        """UPDATE queue_items
                           SET status = ?, attempts = ?, last_error = ?, updated_at = ?
                           WHERE key = ?""",
                        (STATUS_FAILED, attempts, "Recovery: max attempts exceeded", now, key)
                    )
                    await db_conn.execute(
                        "UPDATE files SET state = ? WHERE chat_id = ? AND message_id = ?",
                        (STATE_ERROR, row['chat_id'], row['message_id'])
                    )
                else:
                    rollback_status = rollback_map.get(row['status'], STATUS_PENDING_CHECK)
                    await db_conn.execute(
                        """UPDATE queue_items
                           SET status = ?, attempts = ?, last_error = ?, updated_at = ?
                           WHERE key = ?""",
                        (
                            rollback_status, attempts,
                            f"Recovered from {row['status']} after crash", now, key
                        )
                    )
                    recovered.append((row['filename'], row['status'], rollback_status))
                    stuck_count += 1

            cursor = await db_conn.execute(
                "DELETE FROM queue_processing WHERE key NOT IN (SELECT key FROM queue_items)"
            )
            orphan_processing = cursor.rowcount
            cursor = await db_conn.execute(
                "DELETE FROM active_progress WHERE key NOT IN (SELECT key FROM queue_items)"
            )
            orphan_progress = cursor.rowcount
            return {
                'stuck_count': stuck_count,
                'orphan_processing': orphan_processing,
                'orphan_progress': orphan_progress,
                'recovered': recovered,
            }

        return await self._with_transaction(op)

    async def select_new_files_in_selected_topics(
        self, chat_ids: List[int]
    ) -> List[Tuple[int, str, int]]:
        """Selects NEW files in selected topics and returns per-topic update counts."""
        normalized = list(dict.fromkeys(int(value) for value in chat_ids))

        async def op(db_conn):
            updated_topics = []
            for chat_id in normalized:
                cursor = await db_conn.execute(
                    "SELECT topic_id, topic_name FROM topics "
                    "WHERE chat_id = ? AND is_selected = 1",
                    (chat_id,)
                )
                for topic in await cursor.fetchall():
                    updated = await db_conn.execute(
                        """UPDATE files SET state = ?
                           WHERE chat_id = ? AND topic_id = ? AND state = ?""",
                        (STATE_SELECTED, chat_id, topic['topic_id'], STATE_NEW)
                    )
                    if updated.rowcount > 0:
                        updated_topics.append(
                            (chat_id, topic['topic_name'], updated.rowcount)
                        )
            return updated_topics

        return await self._with_transaction(op)

    async def select_topic(self, chat_id: int, topic_id: int) -> None:
        """Выбирает тему для загрузки."""
        async def op(db: aiosqlite.Connection) -> None:
            await db.execute("UPDATE topics SET is_selected = 1 WHERE chat_id = ? AND topic_id = ?", (chat_id, topic_id))
            terminal_cursor = await db.execute(
                "SELECT message_id FROM files WHERE chat_id = ? AND topic_id = ? AND state IN (?, ?)",
                (chat_id, topic_id, STATE_UPLOADED, STATE_SKIPPED)
            )
            terminal_ids = [row["message_id"] for row in await terminal_cursor.fetchall()]
            selected_cursor = await db.execute(
                "SELECT message_id FROM queue_items "
                "WHERE chat_id = ? AND topic_id = ? AND status IN (?, ?)",
                (chat_id, topic_id, STATUS_COMPLETED, STATUS_FAILED)
            )
            selected_ids = [row["message_id"] for row in await selected_cursor.fetchall()]
            await db.execute("UPDATE files SET state = ? WHERE chat_id = ? AND topic_id = ? AND state != ?", (STATE_SELECTED, chat_id, topic_id, STATE_ERROR))
            now = time.time()
            await db.execute("DELETE FROM queue_retry WHERE key IN (SELECT key FROM queue_items WHERE chat_id = ? AND topic_id = ?)", (chat_id, topic_id))
            await db.execute(
                """UPDATE queue_items SET status = ?, attempts = 0, last_error = NULL,
                   last_attempt_time = NULL, updated_at = ?
                   WHERE chat_id = ? AND topic_id = ?
                     AND (status = ? OR (
                         status = ? AND EXISTS (
                             SELECT 1 FROM files
                             WHERE files.chat_id = queue_items.chat_id
                               AND queue_items.key = CAST(files.chat_id AS TEXT) || ':' || CAST(files.message_id AS TEXT)
                               AND files.state != ?
                         )
                     ))""",
                (STATUS_PENDING_CHECK, now, chat_id, topic_id,
                 STATUS_COMPLETED, STATUS_FAILED, STATE_ERROR)
            )
            if selected_ids:
                selected_keys = [(f"{chat_id}:{message_id}",) for message_id in selected_ids]
                for table in ("queue_processing", "active_progress"):
                    await db.executemany(
                        f"DELETE FROM {table} WHERE key = ?", selected_keys
                    )
            if terminal_ids:
                keys = [(f"{chat_id}:{message_id}",) for message_id in terminal_ids]
                await db.executemany(
                    "UPDATE files SET md5 = NULL, force_overwrite = 1 WHERE chat_id = ? AND message_id = ?",
                    [(chat_id, message_id) for message_id in terminal_ids]
                )
                await db.executemany(
                    "UPDATE queue_items SET local_path = '', compressed_path = '' WHERE key = ?",
                    keys
                )
        await self._with_transaction(op)
    
    async def set_all_topics_selected(self, chat_id: int, selected: bool) -> None:
        """Атомарно выбирает или снимает выбор со всех тем чата."""
        async def op(db: aiosqlite.Connection) -> None:
            now = time.time()
            if not selected:
                await db.execute(
                    "UPDATE topics SET is_selected = 0 WHERE chat_id = ?",
                    (chat_id,)
                )
                await db.execute(
                    "UPDATE files SET state = ?, force_overwrite = 0 "
                    "WHERE chat_id = ? AND state = ? "
                    "AND topic_id IN (SELECT topic_id FROM topics WHERE chat_id = ?)",
                    (STATE_UNLOADED, chat_id, STATE_SELECTED, chat_id)
                )
                return

            terminal_cursor = await db.execute(
                "SELECT message_id FROM files WHERE chat_id = ? "
                "AND topic_id IN (SELECT topic_id FROM topics WHERE chat_id = ?) "
                "AND state IN (?, ?)",
                (chat_id, chat_id, STATE_UPLOADED, STATE_SKIPPED)
            )
            terminal_ids = [row["message_id"] for row in await terminal_cursor.fetchall()]
            selected_cursor = await db.execute(
                "SELECT message_id FROM queue_items "
                "WHERE chat_id = ? AND status IN (?, ?)",
                (chat_id, STATUS_COMPLETED, STATUS_FAILED)
            )
            selected_ids = [row["message_id"] for row in await selected_cursor.fetchall()]

            await db.execute(
                "UPDATE topics SET is_selected = 1 WHERE chat_id = ?",
                (chat_id,)
            )
            await db.execute(
                "UPDATE files SET state = ? WHERE chat_id = ? "
                "AND topic_id IN (SELECT topic_id FROM topics WHERE chat_id = ?) "
                "AND state != ?",
                (STATE_SELECTED, chat_id, chat_id, STATE_ERROR)
            )
            await db.execute(
                "DELETE FROM queue_retry WHERE key IN "
                "(SELECT key FROM queue_items WHERE chat_id = ?)",
                (chat_id,)
            )
            await db.execute(
                "UPDATE queue_items SET status = ?, attempts = 0, last_error = NULL, "
                "last_attempt_time = NULL, updated_at = ? "
                "WHERE chat_id = ? AND (status = ? OR ("
                "status = ? AND EXISTS ("
                "SELECT 1 FROM files WHERE files.chat_id = queue_items.chat_id "
                "AND queue_items.key = CAST(files.chat_id AS TEXT) || ':' || CAST(files.message_id AS TEXT) "
                "AND files.state != ?)))",
                (STATUS_PENDING_CHECK, now, chat_id,
                 STATUS_COMPLETED, STATUS_FAILED, STATE_ERROR)
            )
            if selected_ids:
                selected_keys = [(f"{chat_id}:{message_id}",) for message_id in selected_ids]
                for table in ("queue_processing", "active_progress"):
                    await db.executemany(
                        f"DELETE FROM {table} WHERE key = ?", selected_keys
                    )
            if terminal_ids:
                keys = [(f"{chat_id}:{message_id}",) for message_id in terminal_ids]
                await db.executemany(
                    "UPDATE files SET md5 = NULL, force_overwrite = 1 "
                    "WHERE chat_id = ? AND message_id = ?",
                    [(chat_id, message_id) for message_id in terminal_ids]
                )
                await db.executemany(
                    "UPDATE queue_items SET local_path = '', compressed_path = '' WHERE key = ?",
                    keys
                )

        await self._with_transaction(op)

    async def deselect_topic(self, chat_id: int, topic_id: int) -> None:
        """Снимает выбор с темы."""
        async def op(db: aiosqlite.Connection) -> None:
            await db.execute("UPDATE topics SET is_selected = 0 WHERE chat_id = ? AND topic_id = ?", (chat_id, topic_id))
            await db.execute(
                "UPDATE files SET state = ?, force_overwrite = 0 "
                "WHERE chat_id = ? AND topic_id = ? AND state = ?",
                (STATE_UNLOADED, chat_id, topic_id, STATE_SELECTED)
            )
        await self._with_transaction(op)
    
    async def is_topic_selected(self, chat_id: int, topic_id: int) -> bool:
        """Проверяет, выбрана ли тема."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT is_selected FROM topics WHERE chat_id = ? AND topic_id = ?", (chat_id, topic_id))
        row: Optional[aiosqlite.Row] = await cursor.fetchone()
        return bool(row['is_selected']) if row else False
    
    async def toggle_file_selected(self, chat_id: int, topic_id: int, message_id: int) -> int:
        """Переключает выбор отдельного файла."""
        async def op(db: aiosqlite.Connection) -> int:
            cursor: aiosqlite.Cursor = await db.execute("SELECT state FROM files WHERE chat_id = ? AND message_id = ?", (chat_id, message_id))
            row: Optional[aiosqlite.Row] = await cursor.fetchone()
            if not row:
                return -1
            current: int = row['state']
            if current in (STATE_UNLOADED, STATE_NEW, STATE_ERROR, STATE_UPLOADED, STATE_SKIPPED):
                new: int = STATE_SELECTED
                if current in (STATE_UPLOADED, STATE_SKIPPED):
                    await db.execute(
                        "UPDATE files SET force_overwrite = 1 WHERE chat_id = ? AND message_id = ?",
                        (chat_id, message_id)
                    )
                if current in (STATE_ERROR, STATE_UPLOADED, STATE_SKIPPED):
                    key = f"{chat_id}:{message_id}"
                    if current == STATE_ERROR:
                        await db.execute(
                            "UPDATE chat_stats SET errors = MAX(0, errors - 1) WHERE chat_id = ?",
                            (chat_id,)
                        )
                    await db.execute("DELETE FROM queue_retry WHERE key = ?", (key,))
                    await db.execute("DELETE FROM queue_processing WHERE key = ?", (key,))
                    await db.execute("DELETE FROM active_progress WHERE key = ?", (key,))
                    if current in (STATE_UPLOADED, STATE_SKIPPED):
                        await db.execute(
                            "UPDATE files SET md5 = NULL WHERE chat_id = ? AND message_id = ?",
                            (chat_id, message_id)
                        )
                        await db.execute(
                            "UPDATE queue_items SET local_path = '', compressed_path = '' WHERE key = ?",
                            (key,)
                        )
                    await db.execute(
                        "UPDATE queue_items SET status = ?, attempts = 0, last_error = NULL, "
                        "last_attempt_time = NULL, updated_at = ? WHERE key = ? AND status IN (?, ?)",
                        (STATUS_PENDING_CHECK, time.time(), key, STATUS_FAILED, STATUS_COMPLETED)
                    )
            elif current == STATE_SELECTED:
                new = STATE_UNLOADED
                await db.execute(
                    "UPDATE files SET force_overwrite = 0 WHERE chat_id = ? AND message_id = ?",
                    (chat_id, message_id)
                )
            else:
                return current
            await db.execute("UPDATE files SET state = ? WHERE chat_id = ? AND message_id = ?", (new, chat_id, message_id))
            return new
        return await self._with_transaction(op)
    
    async def _select_files_by_states(
        self, chat_id: int, topic_id: int, states: Tuple[int, ...]
    ) -> int:
        """Выбирает файлы заданных состояний и возвращает завершённые задания в очередь."""
        async def op(db: aiosqlite.Connection) -> int:
            placeholders = ", ".join("?" for _ in states)
            cursor = await db.execute(
                f"SELECT message_id, state FROM files "
                f"WHERE chat_id=? AND topic_id=? AND state IN ({placeholders})",
                (chat_id, topic_id, *states)
            )
            selected_rows = await cursor.fetchall()
            selected_ids = [row["message_id"] for row in selected_rows]
            error_ids = [
                row["message_id"] for row in selected_rows
                if row["state"] == STATE_ERROR
            ]
            terminal_ids = [
                row["message_id"] for row in selected_rows
                if row["state"] in (STATE_UPLOADED, STATE_SKIPPED)
            ]
            cursor = await db.execute(
                f"UPDATE files SET state=? WHERE chat_id=? AND topic_id=? "
                f"AND state IN ({placeholders})",
                (STATE_SELECTED, chat_id, topic_id, *states)
            )
            count = cursor.rowcount
            now = time.time()
            for message_id in selected_ids:
                key = f"{chat_id}:{message_id}"
                await db.execute("DELETE FROM queue_retry WHERE key=?", (key,))
                if message_id in error_ids or message_id in terminal_ids:
                    await db.execute("DELETE FROM queue_processing WHERE key=?", (key,))
                    await db.execute("DELETE FROM active_progress WHERE key=?", (key,))
                if message_id in terminal_ids:
                    await db.execute(
                        "UPDATE files SET md5=NULL, force_overwrite=1 WHERE chat_id=? AND message_id=?",
                        (chat_id, message_id)
                    )
                    await db.execute(
                        "UPDATE queue_items SET local_path='', compressed_path='' WHERE key=?",
                        (key,)
                    )
                await db.execute(
                    "UPDATE queue_items SET status=?, attempts=0, last_error=NULL, "
                    "last_attempt_time=NULL, updated_at=? WHERE key=? AND status IN (?, ?)",
                    (STATUS_PENDING_CHECK, now, key, STATUS_FAILED, STATUS_COMPLETED)
                )
            if error_ids:
                await db.execute(
                    "UPDATE chat_stats SET errors=MAX(0, errors-?) WHERE chat_id=?",
                    (len(error_ids), chat_id)
                )
            return count
        return await self._with_transaction(op)

    async def select_all_files(self, chat_id: int, topic_id: int) -> int:
        """Выбирает все файлы темы, включая уже загруженные и пропущенные."""
        return await self._select_files_by_states(
            chat_id, topic_id,
            (STATE_UNLOADED, STATE_NEW, STATE_ERROR, STATE_UPLOADED, STATE_SKIPPED)
        )

    async def select_unuploaded_files(self, chat_id: int, topic_id: int) -> int:
        """Выбирает файлы, ещё не загруженные на Диск, включая ошибки."""
        return await self._select_files_by_states(
            chat_id, topic_id,
            (STATE_UNLOADED, STATE_NEW, STATE_ERROR)
        )

    async def select_new_files(self, chat_id: int, topic_id: int) -> int:
        """Атомарно выбирает только новые файлы темы."""
        return await self._select_files_by_states(
            chat_id, topic_id, (STATE_NEW,)
        )

    async def deselect_all_files(self, chat_id: int, topic_id: int) -> int:
        """Снимает выбор со всех файлов в теме."""
        async def op(db: aiosqlite.Connection) -> int:
            cursor: aiosqlite.Cursor = await db.execute("UPDATE files SET state = ?, force_overwrite = 0 WHERE chat_id = ? AND topic_id = ? AND state = ?", (STATE_UNLOADED, chat_id, topic_id, STATE_SELECTED))
            return cursor.rowcount
        return await self._with_transaction(op)
    
    async def reset_chat_errors(self, chat_id: int) -> int:
        """Сбрасывает ошибки для всех файлов чата."""
        async def op(db: aiosqlite.Connection) -> int:
            cursor: aiosqlite.Cursor = await db.execute("UPDATE files SET state = ?, attempts = 0, last_error = NULL WHERE chat_id = ? AND state = ?", (STATE_UNLOADED, chat_id, STATE_ERROR))
            count: int = cursor.rowcount
            # Reset makes these files available for explicit reselection.
            # Remove terminal queue records so they cannot be claimed while the
            # corresponding files are in STATE_UNLOADED.
            for table in ("queue_retry", "active_progress", "queue_processing"):
                await db.execute(
                    f"""DELETE FROM {table}
                        WHERE key IN (
                            SELECT key FROM queue_items
                            WHERE chat_id = ? AND status = ?
                        )""",
                    (chat_id, STATUS_FAILED)
                )
            await db.execute(
                "DELETE FROM queue_items WHERE chat_id = ? AND status = ?",
                (chat_id, STATUS_FAILED)
            )
            await db.execute("UPDATE chat_stats SET errors = 0 WHERE chat_id = ?", (chat_id,))
            return count
        return await self._with_transaction(op)
    
    async def reset_topic_errors(self, chat_id: int, topic_id: int) -> int:
        """Сбрасывает ошибки темы и удаляет старые terminal queue records."""
        async def op(db_conn):
            cursor = await db_conn.execute(
                "SELECT message_id FROM files WHERE chat_id = ? AND topic_id = ? AND state = ?",
                (chat_id, topic_id, STATE_ERROR)
            )
            error_ids = [row["message_id"] for row in await cursor.fetchall()]
            await db_conn.execute(
                "UPDATE files SET state = ?, attempts = 0, last_error = NULL "
                "WHERE chat_id = ? AND topic_id = ? AND state = ?",
                (STATE_UNLOADED, chat_id, topic_id, STATE_ERROR)
            )
            for message_id in error_ids:
                key = f"{chat_id}:{message_id}"
                for table in ("queue_retry", "active_progress", "queue_processing"):
                    await db_conn.execute(
                        f"DELETE FROM {table} WHERE key = ?", (key,)
                    )
                await db_conn.execute(
                    "DELETE FROM queue_items WHERE key = ? AND status = ?",
                    (key, STATUS_FAILED)
                )
            await db_conn.execute(
                "UPDATE chat_stats SET errors = MAX(0, errors - ?) WHERE chat_id = ?",
                (len(error_ids), chat_id)
            )
            return len(error_ids)
        return await self._with_transaction(op)

    async def get_stats(self, chat_id: int, topic_id: Optional[int] = None) -> dict:
        """Возвращает статистику по чату/теме."""
        if topic_id is not None:
            cursor: aiosqlite.Cursor = await self.execute("SELECT COUNT(*) as total, SUM(CASE WHEN state = ? THEN 1 ELSE 0 END) as uploaded, SUM(CASE WHEN state = ? THEN 1 ELSE 0 END) as new_count, SUM(CASE WHEN state = ? THEN 1 ELSE 0 END) as error_count, SUM(CASE WHEN state = ? THEN 1 ELSE 0 END) as selected_count, SUM(CASE WHEN state = ? THEN 1 ELSE 0 END) as unloaded_count FROM files WHERE chat_id = ? AND topic_id = ?", (STATE_UPLOADED, STATE_NEW, STATE_ERROR, STATE_SELECTED, STATE_UNLOADED, chat_id, topic_id))
        else:
            cursor = await self.execute("SELECT COUNT(*) as total, SUM(CASE WHEN state = ? THEN 1 ELSE 0 END) as uploaded, SUM(CASE WHEN state = ? THEN 1 ELSE 0 END) as new_count, SUM(CASE WHEN state = ? THEN 1 ELSE 0 END) as error_count, SUM(CASE WHEN state = ? THEN 1 ELSE 0 END) as selected_count, SUM(CASE WHEN state = ? THEN 1 ELSE 0 END) as unloaded_count FROM files WHERE chat_id = ?", (STATE_UPLOADED, STATE_NEW, STATE_ERROR, STATE_SELECTED, STATE_UNLOADED, chat_id))
        row: Optional[aiosqlite.Row] = await cursor.fetchone()
        if not row:
            return {'total': 0, 'uploaded': 0, 'new': 0, 'error': 0, 'selected': 0, 'unloaded': 0, 'pending': 0}
        total: int = row['total'] or 0
        uploaded: int = row['uploaded'] or 0
        return {'total': total, 'uploaded': uploaded, 'new': row['new_count'] or 0, 'error': row['error_count'] or 0, 'selected': row['selected_count'] or 0, 'unloaded': row['unloaded_count'] or 0, 'pending': total - uploaded}
    
    async def get_all_stats(self) -> dict:
        """Возвращает общую статистику."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT COUNT(*) as total FROM files")
        total: int = (await cursor.fetchone())['total'] or 0
        cursor = await self.execute("SELECT COUNT(*) FROM files WHERE state = ?", (STATE_UPLOADED,))
        uploaded: int = (await cursor.fetchone())[0] or 0
        cursor = await self.execute("SELECT COUNT(*) FROM files WHERE state = ?", (STATE_NEW,))
        new_files: int = (await cursor.fetchone())[0] or 0
        cursor = await self.execute("SELECT COUNT(*) FROM files WHERE state = ?", (STATE_ERROR,))
        error_files: int = (await cursor.fetchone())[0] or 0
        cursor = await self.execute("SELECT COUNT(*) FROM files WHERE state = ?", (STATE_SELECTED,))
        selected_files: int = (await cursor.fetchone())[0] or 0
        cursor = await self.execute("SELECT COUNT(*) FROM files WHERE state = ?", (STATE_SKIPPED,))
        skipped_files: int = (await cursor.fetchone())[0] or 0
        cursor = await self.execute("SELECT COUNT(*) FROM files WHERE state = ?", (STATE_UNLOADED,))
        unloaded_files: int = (await cursor.fetchone())[0] or 0
        return {'total_files': total, 'uploaded': uploaded, 'new_files': new_files, 'error_files': error_files, 'selected_files': selected_files, 'skipped_files': skipped_files, 'unloaded_files': unloaded_files, 'pending': total - uploaded - skipped_files - error_files}
    
    async def get_topic_name(self, chat_id: int, topic_id: int) -> str:
        """Возвращает имя темы."""
        topics: List[dict] = await self.get_topics(chat_id)
        for t in topics:
            if t['topic_id'] == topic_id:
                return t['topic_name']
        return f"Тема {topic_id}"
    
    async def set_file_md5(self, chat_id: int, message_id: int, md5: Optional[str]) -> bool:
        """Устанавливает MD5 хеш файла."""
        async def op(db_conn):
            cursor = await db_conn.execute("UPDATE files SET md5 = ? WHERE chat_id = ? AND message_id = ?", (md5, chat_id, message_id))
            return cursor.rowcount > 0
        return await self._with_transaction(op)
    
    async def get_remote_filename(self, chat_id: int, message_id: int) -> Optional[str]:
        """Возвращает фактическое имя файла на Яндекс.Диске."""
        cursor = await self.execute(
            "SELECT remote_filename FROM files WHERE chat_id = ? AND message_id = ?",
            (chat_id, message_id)
        )
        row = await cursor.fetchone()
        return row['remote_filename'] if row and row['remote_filename'] else None

    async def get_remote_dir(self, chat_id: int, message_id: int) -> Optional[str]:
        """Возвращает точный каталог объекта на Яндекс.Диске."""
        cursor = await self.execute(
            "SELECT remote_dir FROM files WHERE chat_id = ? AND message_id = ?",
            (chat_id, message_id)
        )
        row = await cursor.fetchone()
        return row['remote_dir'] if row and row['remote_dir'] else None

    async def get_file_size(self, chat_id: int, message_id: int) -> Optional[int]:
        """Возвращает исходный размер файла из Telegram-снимка."""
        cursor = await self.execute(
            "SELECT size FROM files WHERE chat_id = ? AND message_id = ?",
            (chat_id, message_id)
        )
        row = await cursor.fetchone()
        return int(row['size']) if row and row['size'] is not None else None

    async def get_file_md5(self, chat_id: int, message_id: int) -> Optional[str]:
        """Возвращает MD5 хеш файла."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT md5 FROM files WHERE chat_id = ? AND message_id = ?", (chat_id, message_id))
        row: Optional[aiosqlite.Row] = await cursor.fetchone()
        return row['md5'] if row else None
    
    async def get_file_state(self, chat_id: int, message_id: int) -> Optional[int]:
        """Возвращает статус файла."""
        cursor: aiosqlite.Cursor = await self.execute(
            "SELECT state FROM files WHERE chat_id = ? AND message_id = ?",
            (chat_id, message_id))
        row: Optional[aiosqlite.Row] = await cursor.fetchone()
        return row['state'] if row else None

    async def get_force_overwrite(self, chat_id: int, message_id: int) -> bool:
        cursor = await self.execute(
            "SELECT force_overwrite FROM files WHERE chat_id = ? AND message_id = ?",
            (chat_id, message_id)
        )
        row = await cursor.fetchone()
        return bool(row and row['force_overwrite'])

    async def discard_queue_item_if_unselected(
        self, chat_id: int, message_id: int, key: str, worker_id: str
    ) -> bool:
        """Атомарно завершает задание, только если файл всё ещё не выбран."""
        async def op(db_conn):
            cursor = await db_conn.execute(
                """SELECT f.state, qp.worker_id
                   FROM queue_processing AS qp
                   LEFT JOIN files AS f
                     ON f.chat_id = ? AND f.message_id = ?
                   WHERE qp.key = ?""",
                (chat_id, message_id, key),
            )
            row = await cursor.fetchone()
            if not row or row['worker_id'] != worker_id:
                return True
            if row['state'] == STATE_SELECTED:
                return False

            await db_conn.execute(
                "DELETE FROM active_progress WHERE key = ?", (key,)
            )
            await db_conn.execute(
                "DELETE FROM queue_retry WHERE key = ?", (key,)
            )
            await db_conn.execute(
                "DELETE FROM queue_processing WHERE key = ? AND worker_id = ?",
                (key, worker_id),
            )
            await db_conn.execute(
                "DELETE FROM queue_items WHERE key = ?", (key,)
            )
            return True

        return await self._with_transaction(op)
    
    async def add_queue_item(self, item: dict) -> bool:
        """Добавляет элемент в очередь (атомарно)."""
        await self.ensure_loaded()
        key: str = f"{item['chat_id']}:{item['message_id']}"
        
        async def do_add(db_conn):
            cursor = await db_conn.execute("SELECT key FROM queue_items WHERE key = ?", (key,))
            if await cursor.fetchone():
                return False
            ext: str = os.path.splitext(item['filename'])[1].lower()
            file_type: str = 'other'
            for ft, exts in self._cache.get('file_types', {}).items():
                if ext in exts:
                    file_type = ft
                    break
            await db_conn.execute("INSERT INTO queue_items (key, chat_id, message_id, topic_id, filename, remote_dir, local_path, compressed_path, file_size, file_type, status, attempts, max_attempts, created_at, updated_at, metadata, file_info) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (key, item['chat_id'], item['message_id'], item.get('topic_id'), item['filename'], item['remote_dir'], item.get('local_path', ''), item.get('compressed_path', ''), item.get('file_size', 0), file_type, item.get('status', STATUS_PENDING_CHECK), item.get('attempts', 0), item.get('max_attempts', 3), item.get('created_at', time.time()), item.get('updated_at', time.time()), json.dumps(item.get('metadata', {})), json.dumps(item.get('file_info', {}))))
            return True
        
        return await self._with_transaction(do_add)
    
    async def get_queue_item(self, key: str) -> Optional[dict]:
        """Возвращает элемент очереди; ошибки SQLite не маскируются как отсутствие."""
        cursor = await self.execute("SELECT * FROM queue_items WHERE key = ?", (key,))
        row = await cursor.fetchone()
        if not row:
            return None
        item = dict(row)
        item['metadata'] = json.loads(item['metadata']) if item['metadata'] else {}
        item['file_info'] = json.loads(item['file_info']) if item['file_info'] else {}
        return item

    async def get_queue_items(self, status: Optional[str] = None, limit: Optional[int] = None) -> List[dict]:
        """Возвращает список элементов очереди."""
        if status:
            sql, params = "SELECT * FROM queue_items WHERE status = ? ORDER BY created_at", (status,)
        else:
            sql, params = "SELECT * FROM queue_items WHERE status NOT IN (?, ?) ORDER BY created_at", (STATUS_COMPLETED, STATUS_FAILED)
        if limit:
            sql += " LIMIT ?"
            params += (limit,)
        cursor: aiosqlite.Cursor = await self.execute(sql, params)
        return [dict(r) for r in await cursor.fetchall()]
    
    async def get_next_queue_item(self, status: str, file_type: Optional[str] = None, exclude_keys: Optional[List[str]] = None) -> Optional[dict]:
        """Возвращает следующий элемент очереди для обработки."""
        sql, params = "SELECT * FROM queue_items WHERE status = ?", [status]
        if file_type:
            sql += " AND file_type = ?"
            params.append(file_type)
        if exclude_keys:
            placeholders: str = ','.join('?' * len(exclude_keys))
            sql += f" AND key NOT IN ({placeholders})"
            params.extend(exclude_keys)
        sql += " ORDER BY created_at LIMIT 1"
        cursor: aiosqlite.Cursor = await self.execute(sql, tuple(params))
        row: Optional[aiosqlite.Row] = await cursor.fetchone()
        if not row:
            return None
        item: dict = dict(row)
        item['metadata'] = json.loads(item['metadata']) if item['metadata'] else {}
        item['file_info'] = json.loads(item['file_info']) if item['file_info'] else {}
        return item
    
    async def update_queue_status(self, key: str, status: str, attempts: Optional[int] = None, last_error: Optional[str] = None) -> None:
        """Обновляет статус элемента очереди."""
        async def op(db_conn):
            if attempts is not None:
                await db_conn.execute("UPDATE queue_items SET status = ?, attempts = ?, last_error = ?, updated_at = ? WHERE key = ?", (status, attempts, last_error, time.time(), key))
            else:
                await db_conn.execute("UPDATE queue_items SET status = ?, updated_at = ? WHERE key = ?", (status, time.time(), key))
        await self._with_transaction(op)
    
    async def update_queue_item_paths(self, key: str, local_path: Optional[str] = None, compressed_path: Optional[str] = None, file_size: Optional[int] = None) -> None:
        """Атомарно обновляет пути и размер элемента очереди."""
        updates: List[str] = []
        params: List[Any] = []
        if local_path is not None:
            updates.append("local_path = ?")
            params.append(local_path)
        if compressed_path is not None:
            updates.append("compressed_path = ?")
            params.append(compressed_path)
        if file_size is not None:
            updates.append("file_size = ?")
            params.append(file_size)
        if updates:
            updates.append("updated_at = ?")
            params.append(time.time())
            params.append(key)
            async def do_update(db_conn):
                await db_conn.execute(f"UPDATE queue_items SET {', '.join(updates)} WHERE key = ?", tuple(params))
            await self._with_transaction(do_update)
    
    async def delete_queue_item(self, key: str) -> None:
        """Удаляет элемент из очереди."""
        async def op(db_conn):
            await db_conn.execute("DELETE FROM queue_items WHERE key = ?", (key,))
        await self._with_transaction(op)
    
    async def clear_queue(self) -> None:
        """Атомарно очищает все очереди."""
        async def op(db_conn):
            await db_conn.execute("DELETE FROM queue_items")
            await db_conn.execute("DELETE FROM queue_processing")
            await db_conn.execute("DELETE FROM queue_retry")
            await db_conn.execute("DELETE FROM active_progress")
        await self._with_transaction(op)
        logger.info("🗑️ Очередь очищена")
    
    async def count_pending(self) -> int:
        """Возвращает количество ожидающих задач."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT COUNT(*) FROM queue_items WHERE status NOT IN (?, ?)", (STATUS_COMPLETED, STATUS_FAILED))
        row: aiosqlite.Row = await cursor.fetchone()
        return row[0] if row else 0
    
    async def get_queue_counts(self) -> Dict[str, int]:
        """Возвращает количество задач по статусам."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT status, COUNT(*) as cnt FROM queue_items GROUP BY status")
        return {r['status']: r['cnt'] for r in await cursor.fetchall()}
    
    async def are_files_in_queue(self, keys: List[str]) -> Set[str]:
        """Пакетная проверка наличия файлов в очереди."""
        if not keys:
            return set()
        result: Set[str] = set()
        chunk_size: int = 500
        for i in range(0, len(keys), chunk_size):
            chunk: List[str] = keys[i:i + chunk_size]
            placeholders: str = ','.join('?' * len(chunk))
            cursor: aiosqlite.Cursor = await self.execute(f"SELECT key FROM queue_items WHERE key IN ({placeholders})", chunk)
            result.update(row['key'] for row in await cursor.fetchall())
        return result
    
    async def has_selected_files_remaining(self, chat_ids: Optional[List[int]] = None) -> bool:
        """Проверяет, остались ли именно выбранные файлы для обработки."""
        if chat_ids:
            placeholders: str = ','.join('?' * len(chat_ids))
            sql: str = f"""
                SELECT COUNT(*) FROM files f
                JOIN topics t ON f.chat_id = t.chat_id AND f.topic_id = t.topic_id
                WHERE t.is_selected = 1
                AND f.state = ?
                AND f.chat_id IN ({placeholders})
            """
            params: List[Any] = [STATE_SELECTED] + list(chat_ids)
        else:
            sql = """
                SELECT COUNT(*) FROM files f
                JOIN topics t ON f.chat_id = t.chat_id AND f.topic_id = t.topic_id
                WHERE t.is_selected = 1
                AND f.state = ?
            """
            params = [STATE_SELECTED]
        cursor: aiosqlite.Cursor = await self.execute(sql, tuple(params))
        row: aiosqlite.Row = await cursor.fetchone()
        return (row[0] or 0) > 0

    async def add_processing(self, key: str, worker_id: int, worker_type: str) -> bool:
        """Добавляет запись о обработке элемента."""
        try:
            async def op(db_conn):
                now: float = time.time()
                cursor = await db_conn.execute("INSERT OR IGNORE INTO queue_processing (key, worker_id, worker_type, started_at, updated_at) VALUES (?, ?, ?, ?, ?)", (key, worker_id, worker_type, now, now))
                return cursor.rowcount == 1
            return await self._with_transaction(op)
        except Exception:
            return False
    
    async def remove_processing(self, key: str) -> None:
        """Удаляет запись о обработке элемента."""
        async def op(db_conn):
            await db_conn.execute("DELETE FROM queue_processing WHERE key = ?", (key,))
        await self._with_transaction(op)
    
    async def clear_processing(self) -> None:
        """Атомарно очищает блокировки и прогресс незавершённых воркеров."""
        async def op(db_conn):
            await db_conn.execute("DELETE FROM queue_processing")
            await db_conn.execute("DELETE FROM active_progress")
        await self._with_transaction(op)
    
    async def get_processing_keys(self) -> Set[str]:
        """Возвращает ключи обрабатываемых элементов."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT key FROM queue_processing")
        return {r['key'] for r in await cursor.fetchall()}
    
    async def get_queue_protected_paths(self) -> List[str]:
        """Returns local and compressed paths currently referenced by the queue."""
        cursor = await self.execute(
            "SELECT local_path, compressed_path FROM queue_items"
        )
        paths = set()
        for row in await cursor.fetchall():
            paths.update(path for path in (row['local_path'], row['compressed_path']) if path)
        return list(paths)

    async def prepare_database_backup(
        self, keep_count: int, queue_max_age: float = 120, scan_max_age: float = 300
    ) -> Dict[str, Any]:
        """Checks active work and persists backup retention settings atomically."""
        async def op(db_conn):
            now = time.time()
            cursor = await db_conn.execute(
                "SELECT COUNT(*) FROM queue_processing WHERE updated_at > ?",
                (now - queue_max_age,)
            )
            active_queue = (await cursor.fetchone())[0]
            cursor = await db_conn.execute(
                "SELECT COUNT(*) FROM scan_progress WHERE completed=0 AND updated_at > ?",
                (now - scan_max_age,)
            )
            active_scan = (await cursor.fetchone())[0]
            cursor = await db_conn.execute(
                "SELECT value FROM settings WHERE key='upload'"
            )
            row = await cursor.fetchone()
            try:
                upload_settings = json.loads(row['value']) if row else {}
            except (TypeError, ValueError):
                upload_settings = {}
            if not isinstance(upload_settings, dict):
                upload_settings = {}
            cursor = await db_conn.execute(
                "SELECT value FROM settings WHERE key='db_backup'"
            )
            row = await cursor.fetchone()
            try:
                backup_settings = json.loads(row['value']) if row else {}
            except (TypeError, ValueError):
                backup_settings = {}
            if not isinstance(backup_settings, dict):
                backup_settings = {}
            if backup_settings.get('keep_count') != keep_count:
                await db_conn.execute(
                    "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
                    ('db_backup', json.dumps({'keep_count': keep_count}), now)
                )
            return {
                'active_queue': active_queue,
                'active_scan': active_scan,
                'upload_settings': upload_settings,
            }

        return await self._with_transaction(op)

    async def get_heartbeat_age(self, max_age: float = 3600) -> float:
        """Возвращает возраст последнего heartbeat активной обработки."""
        cutoff = time.time() - max(0, max_age)
        cursor = await self.execute(
            """SELECT MAX(updated_at) FROM (
                   SELECT updated_at FROM queue_processing WHERE started_at > ?
                   UNION ALL
                   SELECT updated_at FROM active_progress WHERE updated_at > ?
               )""",
            (cutoff, cutoff)
        )
        row = await cursor.fetchone()
        return max(0.0, time.time() - row[0]) if row and row[0] else 0.0

    async def get_active_items(self) -> List[dict]:
        """Возвращает активные элементы очереди."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT qi.*, qp.worker_id, qp.worker_type, qp.started_at, qp.updated_at as qp_updated_at, ap.stage, ap.progress, ap.speed, ap.eta, ap.downloaded, ap.uploaded, ap.total_size, ap.updated_at as ap_updated_at FROM queue_items qi JOIN queue_processing qp ON qi.key = qp.key LEFT JOIN active_progress ap ON qi.key = ap.key")
        items: List[dict] = []
        for row in await cursor.fetchall():
            item: dict = dict(row)
            item['metadata'] = json.loads(item['metadata']) if item['metadata'] else {}
            item['file_info'] = json.loads(item['file_info']) if item['file_info'] else {}
            items.append(item)
        return items
    
    async def add_retry(self, key: str, delay: float) -> None:
        """Добавляет задачу на повторную попытку."""
        async def op(db_conn):
            await db_conn.execute("INSERT OR REPLACE INTO queue_retry (key, retry_at) VALUES (?, ?)", (key, time.time() + delay))
        await self._with_transaction(op)
    
    async def cancel_retry(self, key: str) -> None:
        """Отменяет повторную попытку."""
        async def op(db_conn):
            await db_conn.execute("DELETE FROM queue_retry WHERE key = ?", (key,))
        await self._with_transaction(op)
    
    async def update_progress(self, key: str, data: dict, worker_id: Optional[str] = None) -> bool:
        """Обновляет прогресс и heartbeat только у текущего владельца задания."""
        now = time.time()

        async def op(db_conn):
            cursor = await db_conn.execute("SELECT worker_id FROM queue_processing WHERE key = ?", (key,))
            owner = await cursor.fetchone()
            if not owner or (worker_id is not None and owner['worker_id'] != worker_id):
                return False
            await db_conn.execute(
                "INSERT OR REPLACE INTO active_progress "
                "(key, stage, progress, speed, eta, downloaded, uploaded, total_size, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (key, data.get('stage', ''), data.get('progress'), data.get('speed'),
                 data.get('eta'), data.get('downloaded'), data.get('uploaded'), data.get('total_size'), now)
            )
            await db_conn.execute(
                "UPDATE queue_processing SET updated_at = ? WHERE key = ? AND worker_id = ?",
                (now, key, owner['worker_id'])
            )
            return True

        try:
            return await self._with_transaction(op)
        except Exception as error:
            logger.debug("Не удалось обновить прогресс %s: %s", key, error)
            return False
    
    async def clear_progress(self, key: str) -> None:
        """Очищает прогресс элемента."""
        async def op(db_conn):
            await db_conn.execute("DELETE FROM active_progress WHERE key = ?", (key,))
        await self._with_transaction(op)
    
    async def add_history(self, entry: dict) -> None:
        """Добавляет запись в историю."""
        async def op(db_conn):
            await db_conn.execute("INSERT INTO history (timestamp, chat_id, topic_id, message_id, filename, status, size, compressed_size, stage, error, details, chat_name, topic_name) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (entry.get('timestamp', time.time()), entry.get('chat_id'), entry.get('topic_id'), entry.get('message_id'), entry.get('filename'), entry.get('status'), entry.get('size', 0), entry.get('compressed_size', 0), entry.get('stage', ''), entry.get('error', ''), json.dumps(entry.get('details', {})), entry.get('chat_name', ''), entry.get('topic_name', '')))
        await self._with_transaction(op)
    
    async def _record_event(self, event_type: str, **kwargs: Any) -> None:
        """Записывает событие в историю и обновляет статистику."""
        chat_id: Optional[int] = kwargs.get('chat_id')
        topic_id: Optional[int] = kwargs.get('topic_id')
        chat_name: str = kwargs.get('chat_name') or (await self.get_chat_name(chat_id) if chat_id else f"Chat {chat_id}")
        topic_name: str = kwargs.get('topic_name') or (await self.get_topic_name(chat_id, topic_id) if chat_id and topic_id else "Общая тема")
        entry: dict = {'timestamp': time.time(), 'chat_id': chat_id, 'topic_id': topic_id, 'message_id': kwargs.get('message_id'), 'filename': kwargs.get('filename', ''), 'status': event_type, 'size': kwargs.get('size', 0), 'compressed_size': kwargs.get('compressed_size', 0), 'stage': kwargs.get('stage', event_type), 'error': kwargs.get('error', ''), 'details': kwargs.get('details', {}), 'chat_name': chat_name, 'topic_name': topic_name}
        try:
            await self.add_history(entry)
        except Exception as e:
            # add_history/_with_transaction already rolled back its own failed write.
            # A second connection-wide rollback here could cancel another task's work.
            logger.error(f"❌ Ошибка записи в history: {e}")
        if event_type == 'uploaded':
            actual_size: int = kwargs.get('compressed_size') or kwargs.get('size', 0)
            await self.update_chat_stats(chat_id, {'uploaded': 1, 'uploaded_bytes': actual_size})
            await self.update_stage_stats('upload', {'processed': 1, 'success': 1})
        elif event_type == 'downloaded':
            await self.update_chat_stats(chat_id, {'total_bytes': kwargs.get('size', 0)})
            await self.update_stage_stats('download', {'processed': 1, 'from_cache': 1 if kwargs.get('from_cache') else 0})
        elif event_type == 'compressed':
            original_size: int = kwargs.get('size', 0)
            compressed_size: int = kwargs.get('compressed_size', 0)
            saved: int = original_size - compressed_size
            if original_size > 0 and (saved / original_size * 100) >= 5:
                await self.update_chat_stats(chat_id, {'compressed': 1, 'saved_bytes': saved})
                await self.update_stage_stats('compress', {'processed': 1, 'saved_bytes': saved})
            else:
                await self.update_stage_stats('compress', {'skipped': 1})
        elif event_type == 'skipped':
            await self.update_chat_stats(chat_id, {'skipped': 1, 'total_bytes': kwargs.get('size', 0)})
            await self.update_stage_stats('check', {'processed': 1, 'skipped': 1})
    
    async def record_queued(self, chat_id: int, filename: str, size: int, topic_id: Optional[int] = None) -> None:
        """Записывает событие добавления в очередь."""
        await self._record_event('queued', chat_id=chat_id, topic_id=topic_id, filename=filename, size=size)
    
    async def record_uploaded(self, chat_id: int, message_id: int, filename: str, size: int, topic_id: Optional[int] = None, compressed_size: int = 0, chat_name: Optional[str] = None, topic_name: Optional[str] = None) -> None:
        """Записывает событие успешной загрузки."""
        await self._record_event('uploaded', chat_id=chat_id, topic_id=topic_id, message_id=message_id, filename=filename, size=size, compressed_size=compressed_size, chat_name=chat_name, topic_name=topic_name)
    
    async def record_downloaded(self, chat_id: int, message_id: int, filename: str, size: int, topic_id: Optional[int] = None, from_cache: bool = False, chat_name: Optional[str] = None, topic_name: Optional[str] = None) -> None:
        """Записывает событие успешного скачивания."""
        await self._record_event('downloaded', chat_id=chat_id, topic_id=topic_id, message_id=message_id, filename=filename, size=size, details={'from_cache': from_cache}, chat_name=chat_name, topic_name=topic_name)
    
    async def record_compressed(self, chat_id: int, message_id: int, filename: str, original_size: int, compressed_size: int, compression_type: str, topic_id: Optional[int] = None, chat_name: Optional[str] = None, topic_name: Optional[str] = None) -> None:
        """Записывает событие сжатия файла."""
        await self._record_event('compressed', chat_id=chat_id, topic_id=topic_id, message_id=message_id, filename=filename, size=original_size, compressed_size=compressed_size, details={'type': compression_type}, chat_name=chat_name, topic_name=topic_name)
    
    async def set_remote_filename(
        self, chat_id: int, message_id: int, remote_filename: str
    ) -> None:
        """Сохраняет фактическое имя файла на Яндекс.Диске."""
        async def op(db_conn):
            await db_conn.execute(
                "UPDATE files SET remote_filename = ? WHERE chat_id = ? AND message_id = ?",
                (remote_filename, chat_id, message_id)
            )
        await self._with_transaction(op)

    async def record_skipped(self, chat_id: int, message_id: int, filename: str, size: int, reason: str = "", topic_id: Optional[int] = None, chat_name: Optional[str] = None, topic_name: Optional[str] = None) -> None:
        """Записывает событие пропуска файла."""
        await self._record_event('skipped', chat_id=chat_id, topic_id=topic_id, message_id=message_id, filename=filename, size=size, details={'reason': reason}, chat_name=chat_name, topic_name=topic_name)
    
    async def complete_queue_event(
        self, key: str, worker_id: str, state: int, remote_filename: str,
        event: dict, event_type: str
    ) -> bool:
        """Атомарно фиксирует uploaded/skipped, историю, статистику и удаляет queue job."""
        async def op(db_conn):
            cursor = await db_conn.execute("SELECT worker_id FROM queue_processing WHERE key = ?", (key,))
            owner = await cursor.fetchone()
            if not owner or owner['worker_id'] != worker_id:
                return False
            if event_type == 'skipped':
                file_cursor = await db_conn.execute(
                    "SELECT state FROM files WHERE chat_id = ? AND message_id = ?",
                    (event['chat_id'], event['message_id'])
                )
                file_row = await file_cursor.fetchone()
                if not file_row or file_row['state'] != STATE_SELECTED:
                    # The user deselected the file while this stage was running.
                    # Discard this stale job without recording a skipped result.
                    for table in ('active_progress', 'queue_retry', 'queue_processing', 'queue_items'):
                        await db_conn.execute("DELETE FROM " + table + " WHERE key = ?", (key,))
                    return False
            await db_conn.execute(
                "UPDATE files SET state = ?, remote_filename = ?, remote_dir = ?, force_overwrite = 0, attempts = 0, last_error = NULL "
                "WHERE chat_id = ? AND message_id = ?",
                (state, remote_filename, event.get('remote_dir'), event['chat_id'], event['message_id'])
            )
            await db_conn.execute(
                "INSERT INTO history (timestamp, chat_id, topic_id, message_id, filename, status, size, "
                "compressed_size, stage, error, details, chat_name, topic_name) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (event.get('timestamp', time.time()), event['chat_id'], event.get('topic_id'),
                 event['message_id'], event.get('filename', ''), event_type, event.get('size', 0),
                 event.get('compressed_size', 0), event.get('stage', event_type), event.get('error', ''),
                 json.dumps(event.get('details', {}), ensure_ascii=False),
                 event.get('chat_name', ''), event.get('topic_name', ''))
            )
            now = time.time()
            await db_conn.execute("INSERT OR IGNORE INTO chat_stats (chat_id, updated_at) VALUES (?, ?)", (event['chat_id'], now))
            if event_type == 'uploaded':
                actual_size = event.get('compressed_size') or event.get('size', 0)
                await db_conn.execute(
                    "UPDATE chat_stats SET uploaded = uploaded + 1, uploaded_bytes = uploaded_bytes + ?, updated_at = ? WHERE chat_id = ?",
                    (actual_size, now, event['chat_id'])
                )
                await db_conn.execute(
                    "INSERT OR IGNORE INTO stage_stats (stage, updated_at) VALUES ('upload', ?)", (now,)
                )
                await db_conn.execute(
                    "UPDATE stage_stats SET processed = processed + 1, success = success + 1, updated_at = ? WHERE stage = 'upload'",
                    (now,)
                )
            elif event_type == 'skipped':
                await db_conn.execute(
                    "UPDATE chat_stats SET skipped = skipped + 1, total_bytes = total_bytes + ?, updated_at = ? WHERE chat_id = ?",
                    (event.get('size', 0), now, event['chat_id'])
                )
                await db_conn.execute(
                    "INSERT OR IGNORE INTO stage_stats (stage, updated_at) VALUES ('check', ?)", (now,)
                )
                await db_conn.execute(
                    "UPDATE stage_stats SET processed = processed + 1, skipped = skipped + 1, updated_at = ? WHERE stage = 'check'",
                    (now,)
                )
            for table in ('active_progress', 'queue_retry', 'queue_processing', 'queue_items'):
                await db_conn.execute("DELETE FROM " + table + " WHERE key = ?", (key,))
            return True
        return await self._with_transaction(op)
    async def record_file_error(self, chat_id: int, message_id: int, filename: str, stage: str, error: str, topic_id: Optional[int] = None, chat_name: Optional[str] = None, topic_name: Optional[str] = None) -> None:
        """Записывает ошибку обработки файла."""
        if chat_name is None:
            chat_name = await self.get_chat_name(chat_id)
        if topic_name is None and topic_id:
            topic_name = await self.get_topic_name(chat_id, topic_id)
        elif topic_name is None:
            topic_name = "Общая тема"
        await self._record_event('error', chat_id=chat_id, topic_id=topic_id, message_id=message_id, filename=filename, stage=stage, error=error, chat_name=chat_name, topic_name=topic_name)
        await self.add_file_error({'timestamp': time.time(), 'chat_id': chat_id, 'chat_name': chat_name, 'topic_id': topic_id, 'topic_name': topic_name, 'message_id': message_id, 'filename': filename, 'stage': stage, 'error': error[:500]})
        await self.update_chat_stats(chat_id, {'errors': 1})
        await self.update_stage_stats(stage, {'failed': 1})
    
    async def record_system_error(self, component: str, error: str, details: Optional[dict] = None) -> None:
        """Записывает системную ошибку."""
        await self.add_system_error({'timestamp': time.time(), 'component': component, 'error': error[:500], 'details': details or {}})
    
    async def get_history(self, limit: int = 20) -> List[dict]:
        """Возвращает историю операций."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT * FROM history ORDER BY timestamp DESC LIMIT ?", (limit,))
        return [dict(r) for r in await cursor.fetchall()]
    
    async def update_chat_stats(self, chat_id: int, data: dict) -> None:
        """Обновляет статистику чата."""
        async def op(db_conn):
            await db_conn.execute("INSERT INTO chat_stats (chat_id, total, uploaded, skipped, errors, compressed, total_bytes, uploaded_bytes, saved_bytes, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(chat_id) DO UPDATE SET total = total + ?, uploaded = uploaded + ?, skipped = skipped + ?, errors = errors + ?, compressed = compressed + ?, total_bytes = total_bytes + ?, uploaded_bytes = uploaded_bytes + ?, saved_bytes = saved_bytes + ?, updated_at = ?", (chat_id, data.get('total', 0), data.get('uploaded', 0), data.get('skipped', 0), data.get('errors', 0), data.get('compressed', 0), data.get('total_bytes', 0), data.get('uploaded_bytes', 0), data.get('saved_bytes', 0), time.time(), data.get('total', 0), data.get('uploaded', 0), data.get('skipped', 0), data.get('errors', 0), data.get('compressed', 0), data.get('total_bytes', 0), data.get('uploaded_bytes', 0), data.get('saved_bytes', 0), time.time()))
        await self._with_transaction(op)
    
    async def update_stage_stats(self, stage: str, data: dict) -> None:
        """Обновляет статистику этапа обработки."""
        async def op(db_conn):
            await db_conn.execute("INSERT INTO stage_stats (stage, processed, skipped, from_cache, success, failed, saved_bytes, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(stage) DO UPDATE SET processed = processed + ?, skipped = skipped + ?, from_cache = from_cache + ?, success = success + ?, failed = failed + ?, saved_bytes = saved_bytes + ?, updated_at = ?", (stage, data.get('processed', 0), data.get('skipped', 0), data.get('from_cache', 0), data.get('success', 0), data.get('failed', 0), data.get('saved_bytes', 0), time.time(), data.get('processed', 0), data.get('skipped', 0), data.get('from_cache', 0), data.get('success', 0), data.get('failed', 0), data.get('saved_bytes', 0), time.time()))
        await self._with_transaction(op)
    
    async def get_chat_stats(self, chat_id: Optional[int] = None) -> dict:
        """Возвращает статистику по всем чатам или конкретному."""
        if chat_id:
            cursor: aiosqlite.Cursor = await self.execute("SELECT * FROM chat_stats WHERE chat_id = ?", (chat_id,))
            row: Optional[aiosqlite.Row] = await cursor.fetchone()
            return dict(row) if row else {}
        cursor = await self.execute("SELECT * FROM chat_stats")
        return {str(r['chat_id']): dict(r) for r in await cursor.fetchall()}
    
    async def get_stage_stats(self) -> dict:
        """Возвращает статистику по этапам."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT * FROM stage_stats")
        return {r['stage']: dict(r) for r in await cursor.fetchall()}
    
    async def add_file_error(self, error: dict) -> None:
        """Добавляет ошибку файла."""
        async def op(db_conn):
            await db_conn.execute("INSERT INTO file_errors (timestamp, chat_id, chat_name, topic_id, topic_name, message_id, filename, stage, error) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", (error.get('timestamp', time.time()), error.get('chat_id'), error.get('chat_name', ''), error.get('topic_id'), error.get('topic_name', ''), error.get('message_id'), error.get('filename'), error.get('stage', ''), error.get('error', '')[:500]))
        await self._with_transaction(op)
    
    async def add_system_error(self, error: dict) -> None:
        """Добавляет системную ошибку."""
        async def op(db_conn):
            await db_conn.execute("INSERT INTO system_errors (timestamp, component, error, details) VALUES (?, ?, ?, ?)", (error.get('timestamp', time.time()), error.get('component', ''), error.get('error', '')[:500], json.dumps(error.get('details', {}))))
        await self._with_transaction(op)
    
    async def get_file_errors(self, limit: int = 50) -> List[dict]:
        """Возвращает ошибки файлов."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT * FROM file_errors ORDER BY timestamp DESC LIMIT ?", (limit,))
        return [dict(r) for r in await cursor.fetchall()]
    
    async def get_system_errors(self, limit: int = 50) -> List[dict]:
        """Возвращает системные ошибки."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT * FROM system_errors ORDER BY timestamp DESC LIMIT ?", (limit,))
        return [dict(r) for r in await cursor.fetchall()]
    
    async def clear_errors(self) -> None:
        """Атомарно очищает ошибки."""
        async def op(db_conn):
            await db_conn.execute("DELETE FROM file_errors")
            await db_conn.execute("DELETE FROM system_errors")
        await self._with_transaction(op)
        logger.info("📋 Ошибки очищены")
    
    async def get_error_counts(self) -> Tuple[int, int]:
        """Возвращает количество ошибок файлов и системы."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT COUNT(*) FROM file_errors")
        file_count: int = (await cursor.fetchone())[0] or 0
        cursor = await self.execute("SELECT COUNT(*) FROM system_errors")
        system_count: int = (await cursor.fetchone())[0] or 0
        return file_count, system_count
    
    async def update_scan_progress(self, chat_id: int, chat_name: str, current_id: int, max_id: int, files_found: int, current_topic: Optional[str] = None, completed: bool = False) -> None:
        """Обновляет прогресс сканирования."""
        async def op(db_conn):
            percent: float = 100 if completed else (0 if max_id == 0 else min(100, max(0, ((max_id - current_id) / max_id) * 100)))
            await db_conn.execute("INSERT INTO scan_progress (chat_id, chat_name, current_id, max_id, percent, files_found, current_topic, completed, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(chat_id) DO UPDATE SET current_id = ?, max_id = ?, percent = ?, files_found = ?, current_topic = ?, completed = ?, updated_at = ?", (chat_id, chat_name, current_id, max_id, percent, files_found, current_topic, completed, time.time(), current_id, max_id, percent, files_found, current_topic, completed, time.time()))
        await self._with_transaction(op)
    
    async def get_scan_progress(self) -> Dict[str, dict]:
        """Возвращает прогресс сканирования."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT * FROM scan_progress")
        return {str(r['chat_id']): dict(r) for r in await cursor.fetchall()}
    
    async def clear_scan_progress(self) -> None:
        """Атомарно отмечает все сканирования завершёнными."""
        async def op(db_conn):
            await db_conn.execute(
                "UPDATE scan_progress SET completed = 1, percent = 100, updated_at = ?",
                (time.time(),)
            )
        await self._with_transaction(op)
    
    async def ensure_loaded(self) -> None:
        """Гарантирует загрузку настроек."""
        if not self._loaded:
            async with self._settings_lock:
                if not self._loaded:
                    await self.init()
                    await self._load_settings()
                    
                    for key in ['paths', 'download', 'upload', 'compression', 'queue', 'telegram_client', 'file_types']:
                        cursor = await self.execute("SELECT value FROM settings WHERE key = ?", (key,))
                        if not await cursor.fetchone():
                            await self._save_key(key, self._cache[key])
                    
                    self._loaded = True
    
    async def _load_settings(self) -> None:
        """Загружает настройки из БД."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT key, value FROM settings")
        rows: Dict[str, str] = {r['key']: r['value'] for r in await cursor.fetchall()}
        def safe_json_loads(data: str, default: Any) -> Any:
            try:
                return json.loads(data) if data else default
            except Exception:
                return default
        self._cache = {
            'paths': safe_json_loads(rows.get('paths'), self.DEFAULT_PATHS),
            'download': safe_json_loads(rows.get('download'), self.DEFAULT_DOWNLOAD),
            'upload': safe_json_loads(rows.get('upload'), self.DEFAULT_UPLOAD),
            'compression': safe_json_loads(rows.get('compression'), self.DEFAULT_COMPRESSION),
            'queue': safe_json_loads(rows.get('queue'), self.DEFAULT_QUEUE),
            'telegram_client': safe_json_loads(rows.get('telegram_client'), self.DEFAULT_TELEGRAM_CLIENT),
            'file_types': safe_json_loads(rows.get('file_types'), self.DEFAULT_FILE_TYPES),
            'chat_ids': safe_json_loads(rows.get('chat_ids'), []),
            'windows': safe_json_loads(rows.get('windows'), []),
            'auto_backup_enabled': safe_json_loads(rows.get('auto_backup_enabled'), False),
        }
        logger.info("📁 Настройки загружены из БД")
    
    async def get_settings_snapshot(self) -> Dict[str, Any]:
        """Returns all persisted settings decoded from one database snapshot."""
        cursor = await self.execute("SELECT key, value FROM settings")
        rows = await cursor.fetchall()
        result: Dict[str, Any] = {}
        for row in rows:
            try:
                result[row['key']] = json.loads(row['value'])
            except (TypeError, ValueError):
                result[row['key']] = row['value']
        return result

    async def update_settings_groups(
        self, updates: Dict[str, Dict[str, Any]]
    ) -> Dict[str, Dict[str, Any]]:
        """Atomically merge and save settings groups without losing concurrent fields."""
        await self.ensure_loaded()
        if not isinstance(updates, dict) or any(
            not isinstance(group, str) or not isinstance(values, dict)
            for group, values in updates.items()
        ):
            raise ValueError("Settings updates must be a mapping of group dictionaries")

        async def op(db_conn):
            saved: Dict[str, Dict[str, Any]] = {}
            now = time.time()
            for group, values in updates.items():
                cursor = await db_conn.execute(
                    "SELECT value FROM settings WHERE key = ?", (group,)
                )
                row = await cursor.fetchone()
                try:
                    current = json.loads(row['value']) if row and row['value'] else {}
                except (TypeError, ValueError):
                    current = {}
                if not isinstance(current, dict):
                    current = {}
                current.update(values)
                await db_conn.execute(
                    "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
                    (group, json.dumps(current, ensure_ascii=False), now)
                )
                saved[group] = current
            return saved

        saved = await self._with_transaction(op)
        self._cache.update(saved)
        return saved

    async def _save_key(self, key: str, value: Any) -> None:
        """Атомарно сохраняет отдельный ключ настроек."""
        async def op(db_conn):
            await db_conn.execute(
                "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
                (key, json.dumps(value, ensure_ascii=False), time.time())
            )
        await self._with_transaction(op)
    
    async def _get_setting_value(self, key: str, default: Any) -> Any:
        """Читает актуальное значение настройки, включая изменения из web-панели."""
        await self.ensure_loaded()
        cursor = await self.execute(
            "SELECT value FROM settings WHERE key = ?", (key,)
        )
        row = await cursor.fetchone()
        if row:
            try:
                value = json.loads(row['value'])
            except (TypeError, ValueError):
                logger.warning("Некорректное значение настройки %s; используется default", key)
                value = default
            self._cache[key] = value
            return value
        return self._cache.get(key, default)

    async def get_chat_ids(self) -> List[int]:
        """Возвращает актуальный список ID чатов."""
        raw_chat_ids = await self._get_setting_value('chat_ids', [])
        chat_ids = raw_chat_ids if isinstance(raw_chat_ids, list) else []
        seen: Set[int] = set()
        unique_ids: List[int] = []
        for value in chat_ids:
            try:
                chat_id = int(value)
            except (TypeError, ValueError):
                continue
            if chat_id not in seen:
                seen.add(chat_id)
                unique_ids.append(chat_id)
        if not isinstance(raw_chat_ids, list) or raw_chat_ids != unique_ids:
            logger.warning("Обнаружены некорректные или повторяющиеся chat_ids: %s", raw_chat_ids)
            self._cache['chat_ids'] = unique_ids
            await self._save_key('chat_ids', unique_ids)
        return unique_ids

    async def get_windows(self) -> List[dict]:
        """Возвращает актуальные окна работы."""
        value = await self._get_setting_value('windows', [])
        return value if isinstance(value, list) else []

    async def is_auto_enabled(self) -> bool:
        """Проверяет актуальное состояние автозапуска."""
        return bool(await self._get_setting_value('auto_backup_enabled', False))

    async def get_download_dir(self) -> str:
        """Возвращает актуальную директорию для скачивания."""
        paths = await self._get_setting_value('paths', {})
        if not isinstance(paths, dict):
            return 'downloads'
        return paths.get('download_dir', 'downloads')

    async def get_compression_settings(self) -> dict:
        """Возвращает актуальные настройки сжатия."""
        value = await self._get_setting_value('compression', self.DEFAULT_COMPRESSION.copy())
        return value if isinstance(value, dict) else self.DEFAULT_COMPRESSION.copy()

    async def get_queue_settings(self) -> dict:
        """Возвращает актуальные настройки очереди."""
        value = await self._get_setting_value('queue', self.DEFAULT_QUEUE.copy())
        return value if isinstance(value, dict) else self.DEFAULT_QUEUE.copy()

    async def get_telegram_client_settings(self) -> dict:
        """Возвращает актуальные настройки Telegram клиента."""
        value = await self._get_setting_value(
            'telegram_client', self.DEFAULT_TELEGRAM_CLIENT.copy()
        )
        return value if isinstance(value, dict) else self.DEFAULT_TELEGRAM_CLIENT.copy()

    async def get_upload_settings(self) -> dict:
        """Возвращает актуальные настройки загрузки."""
        value = await self._get_setting_value('upload', self.DEFAULT_UPLOAD.copy())
        return value if isinstance(value, dict) else self.DEFAULT_UPLOAD.copy()

    async def get_file_types(self) -> dict:
        """Возвращает актуальные типы файлов."""
        value = await self._get_setting_value('file_types', self.DEFAULT_FILE_TYPES.copy())
        return value if isinstance(value, dict) else self.DEFAULT_FILE_TYPES.copy()

    async def is_photo(self, filename: str) -> bool:
        """Проверяет, является ли файл фото."""
        file_types = await self.get_file_types()
        ext: str = os.path.splitext(filename)[1].lower()
        return ext in file_types.get('photo', [])
    
    async def is_video(self, filename: str) -> bool:
        """Проверяет, является ли файл видео."""
        file_types = await self.get_file_types()
        ext: str = os.path.splitext(filename)[1].lower()
        return ext in file_types.get('video', [])
    
    async def add_chat_id(self, chat_id: int) -> bool:
        """Добавляет ID чата без потери параллельных изменений из web-панели."""
        await self.ensure_loaded()

        async def op(db_conn):
            cursor = await db_conn.execute(
                "SELECT value FROM settings WHERE key = 'chat_ids'"
            )
            row = await cursor.fetchone()
            try:
                raw_ids = json.loads(row['value']) if row and row['value'] else []
            except (TypeError, ValueError):
                raw_ids = []
            if not isinstance(raw_ids, list):
                raw_ids = []

            chat_ids = []
            seen = set()
            for value in raw_ids:
                try:
                    value = int(value)
                except (TypeError, ValueError):
                    continue
                if value not in seen:
                    seen.add(value)
                    chat_ids.append(value)

            added = chat_id not in seen
            if added:
                chat_ids.append(chat_id)
                await db_conn.execute(
                    "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
                    ('chat_ids', json.dumps(chat_ids, ensure_ascii=False), time.time())
                )
            return chat_ids, added

        chat_ids, added = await self._with_transaction(op)
        self._cache['chat_ids'] = chat_ids
        return added
    
    async def remove_chat_id(self, chat_id: int) -> bool:
        """Удаляет ID чата без потери параллельных изменений из web-панели."""
        await self.ensure_loaded()

        async def op(db_conn):
            cursor = await db_conn.execute(
                "SELECT value FROM settings WHERE key = 'chat_ids'"
            )
            row = await cursor.fetchone()
            try:
                raw_ids = json.loads(row['value']) if row and row['value'] else []
            except (TypeError, ValueError):
                raw_ids = []
            if not isinstance(raw_ids, list):
                raw_ids = []

            chat_ids = []
            seen = set()
            for value in raw_ids:
                try:
                    value = int(value)
                except (TypeError, ValueError):
                    continue
                if value not in seen:
                    seen.add(value)
                    chat_ids.append(value)

            removed = chat_id in seen
            if removed:
                chat_ids = [value for value in chat_ids if value != chat_id]
                await db_conn.execute(
                    "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
                    ('chat_ids', json.dumps(chat_ids, ensure_ascii=False), time.time())
                )
            return chat_ids, removed

        chat_ids, removed = await self._with_transaction(op)
        self._cache['chat_ids'] = chat_ids
        return removed
    
    async def delete_chat_completely(self, chat_id: int) -> bool:
        """Атомарно удаляет чат и все связанные данные."""
        await self.ensure_loaded()
        async def op(db_conn):
            # Read-modify-write chat_ids inside the same transaction so a
            # concurrent web-panel update cannot be overwritten by this delete.
            cursor = await db_conn.execute(
                "SELECT value FROM settings WHERE key = 'chat_ids'"
            )
            settings_row = await cursor.fetchone()
            try:
                raw_chat_ids = (
                    json.loads(settings_row['value'])
                    if settings_row and settings_row['value'] else []
                )
            except (TypeError, ValueError):
                raw_chat_ids = []
            updated_chat_ids = []
            seen_chat_ids = set()
            if isinstance(raw_chat_ids, list):
                for value in raw_chat_ids:
                    try:
                        value = int(value)
                    except (TypeError, ValueError):
                        continue
                    if value != chat_id and value not in seen_chat_ids:
                        seen_chat_ids.add(value)
                        updated_chat_ids.append(value)

            cursor = await db_conn.execute(
                "SELECT COUNT(*) FROM history WHERE chat_id = ? AND status = 'uploaded'",
                (chat_id,)
            )
            uploaded = (await cursor.fetchone())[0]
            cursor = await db_conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(size - COALESCE(compressed_size, 0)), 0) "
                "FROM history WHERE chat_id = ? AND status = 'compressed' "
                "AND size > 0 AND ((size - COALESCE(compressed_size, 0)) * 100.0 / size) >= 5",
                (chat_id,)
            )
            compressed, saved_bytes = await cursor.fetchone()

            cursor = await db_conn.execute(
                "SELECT COUNT(*) FROM history WHERE chat_id = ? AND status = 'downloaded'", (chat_id,)
            )
            downloaded = (await cursor.fetchone())[0]
            cursor = await db_conn.execute(
                "SELECT COUNT(*) FROM history WHERE chat_id = ? AND status = 'downloaded' AND details LIKE '%\"from_cache\": true%'",
                (chat_id,)
            )
            from_cache = (await cursor.fetchone())[0]
            cursor = await db_conn.execute(
                "SELECT COUNT(*) FROM history WHERE chat_id = ? AND status = 'skipped'", (chat_id,)
            )
            skipped = (await cursor.fetchone())[0]
            cursor = await db_conn.execute(
                "SELECT stage, COUNT(*) AS count FROM history "
                "WHERE chat_id = ? AND status = 'error' GROUP BY stage",
                (chat_id,)
            )
            failed_by_stage = {
                row["stage"]: row["count"] for row in await cursor.fetchall()
            }
            cursor = await db_conn.execute(
                "SELECT COUNT(*) FROM history WHERE chat_id = ? AND status = 'compressed' "
                "AND (size <= 0 OR ((size - compressed_size) * 100.0 / size) < 5)",
                (chat_id,)
            )
            compress_skipped = (await cursor.fetchone())[0]

            for table in ('queue_processing', 'queue_retry', 'active_progress'):
                await db_conn.execute(
                    f"DELETE FROM {table} WHERE key LIKE ?",
                    (f"{chat_id}:%",)
                )
            for table in (
                'queue_items', 'files', 'topics', 'chat_names', 'chat_stats',
                'scan_progress', 'history', 'file_errors'
            ):
                await db_conn.execute(f"DELETE FROM {table} WHERE chat_id = ?", (chat_id,))

            now = time.time()
            if uploaded > 0:
                await db_conn.execute(
                    "UPDATE stage_stats SET processed = MAX(0, processed - ?), "
                    "success = MAX(0, success - ?), updated_at = ? WHERE stage = 'upload'",
                    (uploaded, uploaded, now)
                )
            if compressed > 0 or saved_bytes > 0 or compress_skipped > 0:
                await db_conn.execute(
                    "UPDATE stage_stats SET processed = MAX(0, processed - ?), "
                    "saved_bytes = MAX(0, saved_bytes - ?), skipped = MAX(0, skipped - ?), "
                    "updated_at = ? WHERE stage = 'compress'",
                    (compressed, saved_bytes, compress_skipped, now)
                )
            if downloaded > 0 or from_cache > 0:
                await db_conn.execute(
                    "UPDATE stage_stats SET processed = MAX(0, processed - ?), "
                    "from_cache = MAX(0, from_cache - ?), updated_at = ? WHERE stage = 'download'",
                    (downloaded, from_cache, now)
                )
            if skipped > 0:
                await db_conn.execute(
                    "UPDATE stage_stats SET processed = MAX(0, processed - ?), "
                    "skipped = MAX(0, skipped - ?), updated_at = ? WHERE stage = 'check'",
                    (skipped, skipped, now)
                )
            for stage, count in failed_by_stage.items():
                await db_conn.execute(
                    "UPDATE stage_stats SET failed = MAX(0, failed - ?), updated_at = ? "
                    "WHERE stage = ?",
                    (count, now, stage)
                )

            await db_conn.execute(
                "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
                ('chat_ids', json.dumps(updated_chat_ids, ensure_ascii=False), now)
            )
            cursor = await db_conn.execute("SELECT COUNT(*) FROM chat_names")
            if (await cursor.fetchone())[0] == 0:
                await db_conn.execute(
                    "INSERT OR REPLACE INTO app_state (key, value, updated_at) VALUES (?, ?, ?)",
                    ('selected_snapshot', json.dumps(0), now)
                )
            return updated_chat_ids

        updated_chat_ids = await self._with_transaction(op)
        self._cache['chat_ids'] = updated_chat_ids
        logger.info(f"🗑️ Чат {chat_id} полностью удалён")
        return True
    
    async def reset_all_stats(self) -> bool:
        """Атомарно сбрасывает всю статистику и связанные настройки."""
        await self.ensure_loaded()
        tables = [
            'chat_names', 'topics', 'files', 'chat_stats', 'scan_progress',
            'history', 'file_errors', 'system_errors', 'stage_stats',
            'queue_items', 'queue_processing', 'queue_retry', 'active_progress'
        ]

        async def op(db_conn):
            for table in tables:
                await db_conn.execute(f"DELETE FROM {table}")
            now = time.time()
            await db_conn.execute(
                "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
                ('chat_ids', json.dumps([], ensure_ascii=False), now)
            )
            await db_conn.execute(
                "INSERT OR REPLACE INTO app_state (key, value, updated_at) VALUES (?, ?, ?)",
                ('selected_snapshot', json.dumps(0), now)
            )
            await db_conn.execute(
                "INSERT OR REPLACE INTO app_state (key, value, updated_at) VALUES (?, ?, ?)",
                ('session_stats', json.dumps({
                    'uploaded': 0, 'downloaded': 0, 'compressed': 0,
                    'checked': 0, 'skipped': 0
                }), now)
            )

        await self._with_transaction(op)
        self._cache['chat_ids'] = []
        logger.info("🗑️ Вся статистика сброшена")
        return True
    
    async def add_window(self, start: str, end: str) -> bool:
        """Добавляет окно атомарно относительно изменений из web-панели."""
        await self.ensure_loaded()
        try:
            start_minutes = self._time_to_minutes(start)
            end_minutes = self._time_to_minutes(end)
        except (TypeError, ValueError):
            return False
        if start_minutes == end_minutes:
            return False

        async def op(db_conn):
            cursor = await db_conn.execute(
                "SELECT value FROM settings WHERE key = 'windows'"
            )
            row = await cursor.fetchone()
            try:
                windows = json.loads(row['value']) if row and row['value'] else []
            except (TypeError, ValueError):
                windows = []
            if not isinstance(windows, list):
                windows = []

            for window in windows:
                if not isinstance(window, dict):
                    continue
                try:
                    if (
                        self._time_to_minutes(window.get('start')) == start_minutes
                        and self._time_to_minutes(window.get('end')) == end_minutes
                    ):
                        return windows, False
                except (TypeError, ValueError):
                    continue

            windows.append({'start': start, 'end': end})
            await db_conn.execute(
                "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
                ('windows', json.dumps(windows, ensure_ascii=False), time.time())
            )
            return windows, True

        windows, added = await self._with_transaction(op)
        self._cache['windows'] = windows
        return added
    
    async def remove_window(self, index: int) -> bool:
        """Удаляет окно атомарно относительно изменений из web-панели."""
        await self.ensure_loaded()

        async def op(db_conn):
            cursor = await db_conn.execute(
                "SELECT value FROM settings WHERE key = 'windows'"
            )
            row = await cursor.fetchone()
            try:
                windows = json.loads(row['value']) if row and row['value'] else []
            except (TypeError, ValueError):
                windows = []
            if not isinstance(windows, list):
                windows = []

            if not 0 <= index < len(windows):
                return windows, False

            windows.pop(index)
            await db_conn.execute(
                "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
                ('windows', json.dumps(windows, ensure_ascii=False), time.time())
            )
            return windows, True

        windows, removed = await self._with_transaction(op)
        self._cache['windows'] = windows
        return removed
    
    async def clear_windows(self) -> None:
        """Очищает все окна работы."""
        await self.ensure_loaded()
        self._cache['windows'] = []
        await self._save_key('windows', [])
    
    async def set_auto_enabled(self, enabled: bool) -> None:
        """Включает/выключает автозапуск."""
        await self.ensure_loaded()
        self._cache['auto_backup_enabled'] = enabled
        await self._save_key('auto_backup_enabled', enabled)

    async def toggle_auto_enabled(self) -> bool:
        """Атомарно переключает автозапуск и возвращает новое состояние."""
        await self.ensure_loaded()

        async def op(db_conn):
            cursor = await db_conn.execute(
                "SELECT value FROM settings WHERE key = 'auto_backup_enabled'"
            )
            row = await cursor.fetchone()
            try:
                current = json.loads(row['value']) if row and row['value'] else False
            except (TypeError, ValueError):
                current = False
            if not isinstance(current, bool):
                current = str(current).lower() in ('1', 'true', 'yes', 'on')
            updated = not current
            await db_conn.execute(
                "INSERT OR REPLACE INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
                ('auto_backup_enabled', json.dumps(updated), time.time())
            )
            return updated

        enabled = await self._with_transaction(op)
        self._cache['auto_backup_enabled'] = enabled
        return enabled
    
    async def should_run_now(self) -> bool:
        """Проверяет, нужно ли запускать бэкап сейчас."""
        if not await self.is_auto_enabled():
            return False
        windows: List[dict] = await self.get_windows()
        if not windows:
            return True
        now: time.struct_time = time.localtime()
        current: int = now.tm_hour * 60 + now.tm_min
        for window in windows:
            if not isinstance(window, dict):
                continue
            try:
                start = self._time_to_minutes(window.get('start'))
                end = self._time_to_minutes(window.get('end'))
            except (TypeError, ValueError):
                logger.warning("Пропущено некорректное окно автозапуска: %s", window)
                continue
            if start == end:
                continue
            if start < end:
                if start <= current < end:
                    return True
            elif current >= start or current < end:
                return True
        return False
    
    @staticmethod
    def _time_to_minutes(time_str: str) -> int:
        """Проверяет время и переводит его в минуты после полуночи."""
        if not isinstance(time_str, str):
            raise ValueError("time must be a string")
        parts = time_str.strip().split(':')
        if (
            len(parts) != 2 or len(parts[0]) not in (1, 2) or len(parts[1]) != 2
            or not all(part.isdigit() for part in parts)
        ):
            raise ValueError("time must use H:MM or HH:MM format")
        hour, minute = map(int, parts)
        if not 0 <= hour <= 23 or not 0 <= minute <= 59:
            raise ValueError("time is outside the 24-hour clock")
        return hour * 60 + minute
    
    async def get_app_state(self, key: str, default: Any = None) -> Any:
        """Возвращает состояние приложения."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT value FROM app_state WHERE key = ?", (key,))
        row: Optional[aiosqlite.Row] = await cursor.fetchone()
        if row:
            try:
                return json.loads(row['value'])
            except Exception:
                return default
        return default
    
    async def set_app_state(self, key: str, value: Any) -> None:
        """Устанавливает состояние приложения."""
        async def op(db_conn):
            await db_conn.execute("INSERT OR REPLACE INTO app_state (key, value, updated_at) VALUES (?, ?, ?)", (key, json.dumps(value, ensure_ascii=False), time.time()))
        await self._with_transaction(op)
    
    async def get_chat_topics_status(self, chat_id: int) -> List[dict]:
        """Возвращает статус тем чата."""
        topics: List[dict] = await self.get_topics(chat_id)
        result: List[dict] = []
        for t in topics:
            tid: int = t['topic_id']
            files: List[dict] = await self.get_files(chat_id, tid)
            if not files:
                continue
            total: int = len(files)
            uploaded: int = sum(1 for f in files if f['state'] == STATE_UPLOADED)
            new_count: int = sum(1 for f in files if f['state'] == STATE_NEW)
            unloaded: int = sum(1 for f in files if f['state'] == STATE_UNLOADED)
            errors: int = sum(1 for f in files if f['state'] == STATE_ERROR)
            selected: int = sum(1 for f in files if f['state'] == STATE_SELECTED)
            result.append({'topic_id': tid, 'topic_name': t['topic_name'], 'total': total, 'uploaded': uploaded, 'new': new_count, 'unloaded': unloaded, 'errors': errors, 'selected': selected, 'pending': total - uploaded - sum(1 for f in files if f['state'] == STATE_SKIPPED), 'is_selected': t['is_selected'], 'is_fully_uploaded': uploaded == total})
        return result
    
    async def generate_status_snapshot(self) -> dict:
        """Build one consistent status snapshot shared by the bot and web panel."""
        await self.ensure_loaded()
        now = time.time()

        async with self._write_lock:
            db = await self.get_connection()
            await db.execute("BEGIN")
            try:
                async def rows(sql, params=()):
                    cursor = await db.execute(sql, params)
                    return await cursor.fetchall()

                async def row(sql, params=()):
                    cursor = await db.execute(sql, params)
                    return await cursor.fetchone()

                state_rows = await rows("SELECT state, COUNT(*) AS count FROM files GROUP BY state")
                file_counts = {}
                total_files = 0
                for item in state_rows:
                    total_files += item['count']
                    if item['state'] is not None:
                        try:
                            file_counts[int(item['state'])] = item['count']
                        except (TypeError, ValueError, OverflowError):
                            continue
                queue_rows = await rows("SELECT status, COUNT(*) AS cnt FROM queue_items GROUP BY status")
                queue_counts = {item['status']: item['cnt'] for item in queue_rows}
                pending = sum(
                    count for status, count in queue_counts.items()
                    if status not in (STATUS_COMPLETED, STATUS_FAILED)
                )
                active_rows = await rows(
                    """SELECT qi.*, qp.worker_id, qp.worker_type, qp.started_at,
                              qp.updated_at AS qp_updated_at, ap.stage, ap.progress,
                              ap.speed, ap.eta, ap.downloaded, ap.uploaded,
                              ap.total_size, ap.updated_at AS ap_updated_at
                       FROM queue_items qi JOIN queue_processing qp ON qi.key = qp.key
                       LEFT JOIN active_progress ap ON qi.key = ap.key"""
                )
                active_items = []
                for item_row in active_rows:
                    item = dict(item_row)
                    item['metadata'] = json.loads(item['metadata']) if item.get('metadata') else {}
                    item['file_info'] = json.loads(item['file_info']) if item.get('file_info') else {}
                    active_items.append(item)
                chat_stats_rows = await rows("SELECT * FROM chat_stats")
                chat_stats = {str(item['chat_id']): dict(item) for item in chat_stats_rows}
                stage_rows = await rows("SELECT * FROM stage_stats")
                stage_stats = {item['stage']: dict(item) for item in stage_rows}
                error_counts = await row(
                    "SELECT (SELECT COUNT(*) FROM file_errors) AS files, "
                    "(SELECT COUNT(*) FROM system_errors) AS system"
                )
                scan_rows = await rows("SELECT * FROM scan_progress WHERE completed = 0")
                scan_progress = {str(item['chat_id']): dict(item) for item in scan_rows}
                chat_top_rows = await rows(
                    """SELECT cs.*, cn.name FROM chat_stats cs
                       LEFT JOIN chat_names cn ON cs.chat_id = cn.chat_id
                       ORDER BY cs.uploaded DESC LIMIT 10"""
                )
                chat_all_rows = await rows(
                    """SELECT cs.*, cn.name FROM chat_stats cs
                       LEFT JOIN chat_names cn ON cs.chat_id = cn.chat_id
                       ORDER BY cs.uploaded DESC"""
                )
                chat_overview_rows = await rows(
                    """SELECT cs.chat_id, cn.name, cs.total, cs.uploaded, cs.errors,
                              cs.compressed, cs.uploaded_bytes, cs.total_bytes
                       FROM chat_stats cs LEFT JOIN chat_names cn ON cs.chat_id = cn.chat_id"""
                )
                name_rows = await rows("SELECT chat_id, name FROM chat_names")
                topic_rows = await rows(
                    """SELECT t.chat_id, t.topic_id, t.topic_name, t.is_selected,
                              COUNT(f.message_id) AS total,
                              SUM(CASE WHEN f.state = ? THEN 1 ELSE 0 END) AS uploaded,
                              SUM(CASE WHEN f.state = ? THEN 1 ELSE 0 END) AS new,
                              SUM(CASE WHEN f.state = ? THEN 1 ELSE 0 END) AS unloaded,
                              SUM(CASE WHEN f.state = ? THEN 1 ELSE 0 END) AS errors,
                              SUM(CASE WHEN f.state = ? THEN 1 ELSE 0 END) AS selected,
                              SUM(CASE WHEN f.state = ? THEN 1 ELSE 0 END) AS skipped
                       FROM topics t LEFT JOIN files f
                         ON f.chat_id = t.chat_id AND f.topic_id = t.topic_id
                       GROUP BY t.chat_id, t.topic_id, t.topic_name, t.is_selected
                       ORDER BY t.chat_id, t.topic_name""",
                    (STATE_UPLOADED, STATE_NEW, STATE_UNLOADED, STATE_ERROR, STATE_SELECTED, STATE_SKIPPED)
                )
                app_rows = await rows(
                    "SELECT key, value FROM app_state "
                    "WHERE key IN ('selected_snapshot', 'session_stats', 'start_time')"
                )
                app_state = {}
                for item in app_rows:
                    try:
                        app_state[item['key']] = json.loads(item['value'])
                    except (TypeError, ValueError):
                        app_state[item['key']] = None
                setting_rows = await rows(
                    "SELECT key, value FROM settings "
                    "WHERE key IN ('chat_ids', 'windows', 'auto_backup_enabled')"
                )
                settings = {}
                for item in setting_rows:
                    try:
                        settings[item['key']] = json.loads(item['value'])
                    except (TypeError, ValueError):
                        settings[item['key']] = None
                await db.commit()
            except BaseException:
                await db.rollback()
                raise

        raw_ids = settings.get('chat_ids')
        chat_ids, seen_ids = [], set()
        if isinstance(raw_ids, list):
            for value in raw_ids:
                try:
                    chat_id = int(value)
                except (TypeError, ValueError, OverflowError):
                    continue
                if chat_id not in seen_ids:
                    seen_ids.add(chat_id)
                    chat_ids.append(chat_id)
        names = {int(item['chat_id']): item['name'] for item in name_rows if item['name']}
        first_topic_names, topics_status = {}, {}
        for item in topic_rows:
            chat_id = int(item['chat_id'])
            if chat_id not in seen_ids:
                continue
            first_topic_names.setdefault(chat_id, item['topic_name'])
            total, uploaded, skipped = item['total'] or 0, item['uploaded'] or 0, item['skipped'] or 0
            if not total:
                continue
            topics_status.setdefault(str(chat_id), []).append({
                'topic_id': item['topic_id'], 'topic_name': item['topic_name'],
                'total': total, 'uploaded': uploaded, 'new': item['new'] or 0,
                'unloaded': item['unloaded'] or 0, 'errors': item['errors'] or 0,
                'selected': item['selected'] or 0, 'pending': total - uploaded - skipped,
                'is_selected': item['is_selected'], 'is_fully_uploaded': uploaded == total,
            })
        chat_names = {
            str(chat_id): names.get(chat_id) or first_topic_names.get(chat_id) or f"Chat {chat_id}"
            for chat_id in chat_ids
        }
        windows = settings.get('windows')
        if not isinstance(windows, list):
            windows = []
        auto_enabled = bool(settings.get('auto_backup_enabled', False))
        active_files, downloading, compressing, uploading = [], [], [], []
        web_active = []
        for item in active_items:
            worker_type = item.get('worker_type', '')
            active = {
                'filename': item['filename'], 'message_id': item['message_id'],
                'chat_id': item['chat_id'], 'stage': worker_type,
                'size': item.get('file_size', 0), 'topic_id': item.get('topic_id'),
                'progress': item.get('progress'), 'speed': item.get('speed'),
                'eta': item.get('eta'), 'downloaded': item.get('downloaded'),
                'uploaded': item.get('uploaded'), 'total_size': item.get('total_size'),
            }
            active_files.append(active)
            web_active.append({
                key: item.get(key) for key in
                ('filename', 'file_size', 'worker_type', 'progress', 'speed', 'eta')
            })
            if worker_type == 'download':
                downloading.append(active)
            elif worker_type in ('compress_photo', 'compress_video'):
                compressing.append(active)
            elif worker_type == 'upload':
                uploading.append(active)
        pending_by_stage = {
            'check': queue_counts.get(STATUS_PENDING_CHECK, 0),
            'download': queue_counts.get(STATUS_PENDING_DOWNLOAD, 0),
            'compress': queue_counts.get(STATUS_PENDING_COMPRESS, 0),
            'upload': queue_counts.get(STATUS_PENDING_UPLOAD, 0),
        }
        chat_summary = {}
        for chat_id in chat_ids:
            key = str(chat_id)
            topics = topics_status.get(key, [])
            stats = chat_stats.get(key, {})
            chat_summary[key] = {
                'selected': sum(t['selected'] for t in topics),
                'new': sum(t['new'] for t in topics),
                'unloaded': sum(t['unloaded'] for t in topics if not t['is_fully_uploaded']),
                'errors': sum(t['errors'] for t in topics),
                'pending': sum(t['pending'] for t in topics),
                'compressed': stats.get('compressed', 0),
                'saved_bytes': stats.get('saved_bytes', 0),
            }
        compress_speed = max(
            (item.get('speed') or 0 for item in active_items
             if item.get('worker_type') in ('compress_photo', 'compress_video')),
            default=0
        )
        session = app_state.get('session_stats')
        if not isinstance(session, dict):
            session = {}
        all_stats = {
            'total_files': total_files,
            'uploaded': file_counts.get(STATE_UPLOADED, 0),
            'new_files': file_counts.get(STATE_NEW, 0),
            'error_files': file_counts.get(STATE_ERROR, 0),
            'selected_files': file_counts.get(STATE_SELECTED, 0),
            'skipped_files': file_counts.get(STATE_SKIPPED, 0),
            'unloaded_files': file_counts.get(STATE_UNLOADED, 0),
        }
        paused = False
        if _is_main_process_alive() and active_items:
            heartbeat = max(
                (item.get('qp_updated_at') or item.get('ap_updated_at') or item.get('updated_at') or 0
                 for item in active_items), default=0
            )
            paused = bool(heartbeat and now - heartbeat > 300)
        compress_stage = stage_stats.get('compress', {})
        web = {
            'file_counts': {
                'total': all_stats['total_files'], 'uploaded': all_stats['uploaded'],
                'new_files': all_stats['new_files'], 'errors': all_stats['error_files'],
                'selected': all_stats['selected_files'], 'skipped': all_stats['skipped_files'],
                'unloaded': all_stats['unloaded_files'],
            },
            'active': web_active, 'scan_progress': scan_progress,
            'file_err_count': error_counts['files'] if error_counts else 0,
            'sys_err_count': error_counts['system'] if error_counts else 0,
            'chat_stats': [dict(item) for item in chat_top_rows],
            'chat_stats_all': [dict(item) for item in chat_all_rows],
            'chat_overview': [dict(item) for item in chat_overview_rows],
            'compressed_count': compress_stage.get('processed', 0),
            'saved_bytes': compress_stage.get('saved_bytes', 0),
        }
        return {
            'running': False, 'paused': paused,
            'start_time': app_state.get('start_time', now),
            'summary': {
                'total_files': total_files, 'uploaded': session.get('uploaded', 0),
                'downloaded': session.get('downloaded', 0), 'compressed': session.get('compressed', 0),
                'checked': session.get('checked', 0), 'skipped': session.get('skipped', 0),
                'total_uploaded': all_stats['uploaded'], 'total_skipped': all_stats['skipped_files'],
                'total_compressed': compress_stage.get('processed', 0),
                'saved_bytes': compress_stage.get('saved_bytes', 0),
                'file_errors': web['file_err_count'], 'system_errors': web['sys_err_count'],
                'new_files': all_stats['new_files'], 'unloaded_files': all_stats['unloaded_files'],
                'error_files': all_stats['error_files'],
                'uploaded_bytes': sum(item.get('uploaded_bytes', 0) for item in chat_stats.values()),
                'pending': pending, 'pending_by_stage': pending_by_stage,
                'queue_counts': queue_counts,
                'selected_snapshot': app_state.get('selected_snapshot') or 0,
                'compress_speed': compress_speed,
            },
            'chat_stats': chat_stats, 'stage_stats': stage_stats,
            'topics_status': topics_status, 'chat_names': chat_names,
            'chat_ids': chat_ids, 'windows': windows, 'auto_enabled': auto_enabled,
            'active_files': active_files, 'downloading': downloading,
            'compressing': compressing, 'uploading': uploading,
            'chat_summary': chat_summary, 'timestamp': now, 'web': web,
        }

    async def generate_bot_status(self) -> dict:
        """Compatibility alias for the shared bot/web status snapshot."""
        return await self.generate_status_snapshot()

    async def has_selected_with_pending(self, chat_ids: Optional[List[int]] = None) -> bool:
        """Проверяет, есть ли выбранные файлы для обработки."""
        if chat_ids:
            placeholders: str = ','.join('?' * len(chat_ids))
            cursor: aiosqlite.Cursor = await self.execute(f"""SELECT COUNT(*) FROM files f JOIN topics t ON f.chat_id = t.chat_id AND f.topic_id = t.topic_id WHERE t.is_selected = 1 AND f.state NOT IN (?, ?) AND f.chat_id IN ({placeholders})""", (STATE_UPLOADED, STATE_SKIPPED, *chat_ids))
        else:
            cursor = await self.execute("""SELECT COUNT(*) FROM files f JOIN topics t ON f.chat_id = t.chat_id AND f.topic_id = t.topic_id WHERE t.is_selected = 1 AND f.state NOT IN (?, ?)""", (STATE_UPLOADED, STATE_SKIPPED))
        row: aiosqlite.Row = await cursor.fetchone()
        return (row[0] or 0) > 0
    
    async def get_retry_items(self) -> List[dict]:
        """Возвращает просроченные повторы и атомарно снимает их расписание."""
        async def op(db_conn):
            cursor = await db_conn.execute(
                "SELECT key FROM queue_retry WHERE retry_at <= ?", (time.time(),)
            )
            keys = [row['key'] for row in await cursor.fetchall()]
            if keys:
                await db_conn.executemany(
                    "DELETE FROM queue_retry WHERE key = ?", [(key,) for key in keys]
                )
            return keys

        keys = await self._with_transaction(op)
        items = []
        for key in keys:
            item = await self.get_queue_item(key)
            if item:
                items.append(item)
        return items
    
    async def mark_file_failed(self, chat_id: int, message_id: int, error: str, max_attempts: int = 3) -> bool:
        """Атомарно увеличивает счётчик ошибок файла."""
        async def op(db_conn):
            cursor = await db_conn.execute(
                "SELECT attempts FROM files WHERE chat_id = ? AND message_id = ?",
                (chat_id, message_id)
            )
            row = await cursor.fetchone()
            if not row:
                return False
            attempts = (row['attempts'] or 0) + 1
            if attempts >= max_attempts:
                await db_conn.execute(
                    "UPDATE files SET state = ?, attempts = ?, last_error = ? "
                    "WHERE chat_id = ? AND message_id = ?",
                    (STATE_ERROR, attempts, error[:200], chat_id, message_id)
                )
            else:
                await db_conn.execute(
                    "UPDATE files SET attempts = ?, last_error = ? "
                    "WHERE chat_id = ? AND message_id = ?",
                    (attempts, error[:200], chat_id, message_id)
                )
            return True
        return await self._with_transaction(op)
    
    async def get_selected_topics(self, chat_id: int) -> List[int]:
        """Возвращает ID выбранных тем."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT topic_id FROM topics WHERE chat_id = ? AND is_selected = 1", (chat_id,))
        return [r['topic_id'] for r in await cursor.fetchall()]
    
    async def get_progress(self, key: str) -> Optional[dict]:
        """Возвращает прогресс элемента."""
        cursor: aiosqlite.Cursor = await self.execute("SELECT * FROM active_progress WHERE key = ?", (key,))
        row: Optional[aiosqlite.Row] = await cursor.fetchone()
        return dict(row) if row else None


_db_manager: Optional[DatabaseManager] = None
_db_lock: asyncio.Lock = asyncio.Lock()
_db_initialized: bool = False


async def get_db() -> DatabaseManager:
    """Возвращает глобальный экземпляр DatabaseManager."""
    global _db_manager, _db_initialized
    if _db_manager is not None and _db_initialized:
        return _db_manager
    async with _db_lock:
        if _db_manager is None:
            _db_manager = DatabaseManager()
        if not _db_initialized:
            await _db_manager.init()
            _db_initialized = True
            logger.info("🆕 Создан глобальный экземпляр DatabaseManager")
        return _db_manager


get_settings = get_db

__all__ = ['DatabaseManager', 'get_db', 'get_settings', 'STATE_NEW', 'STATE_SELECTED', 'STATE_UPLOADED', 'STATE_SKIPPED', 'STATE_ERROR', 'STATE_UNLOADED', 'STATUS_PENDING_CHECK', 'STATUS_PENDING_DOWNLOAD', 'STATUS_PENDING_COMPRESS', 'STATUS_PENDING_UPLOAD', 'STATUS_COMPLETED', 'STATUS_FAILED', 'fmt_size', 'build_local_path', 'build_compressed_path', 'calculate_md5', 'is_valid_image', 'is_valid_video']