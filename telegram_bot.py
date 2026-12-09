#!/usr/bin/env python3
"""
Telegram Bot для управления Backup
ВЕРСИЯ 0.19.0 — СЕССИОННЫЕ СЧЁТЧИКИ, РАЗДЕЛЕНИЕ МЕНЮ, AIOLIMITER, ФИКСЫ ОТОБРАЖЕНИЯ
"""

__version__ = "0.20.0"

import os
import sys
import asyncio
import signal
import time
import logging
import logging.handlers
import psutil
import hashlib
import re
import secrets
from html import escape as html_escape
from pathlib import Path
from typing import Optional, Dict, List, Tuple, Any, Set, Callable
from datetime import datetime
from dataclasses import dataclass, field

from telegram import (
    BotCommand,
    MenuButtonCommands,
    Update,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
)
from telegram.error import BadRequest, NetworkError, RetryAfter, TimedOut
from telegram.ext import (
    Application,
    CommandHandler,
    CallbackQueryHandler,
    MessageHandler,
    filters,
    ContextTypes
)

from aiolimiter import AsyncLimiter
from dotenv import load_dotenv

from helpers import (
    acquire_instance_lock, find_owned_script_process, get_owned_main_identity,
    is_main_running, release_instance_lock, signal_owned_main, read_log_page,
    REPORT_CHAT_STATE_KEY,
    parse_report_chat_input,
    parse_report_chat_setup_token,
)
from application_service import ApplicationService

PROJECT_DIR = Path(__file__).resolve().parent
MAIN_SCRIPT = PROJECT_DIR / "main.py"

# Load the project environment before database.py resolves the shared DB path.
load_dotenv(Path(__file__).resolve().with_name(".env"))

from database import (
    DatabaseManager, get_db,
    STATE_NEW, STATE_SELECTED, STATE_UPLOADED, STATE_SKIPPED, STATE_ERROR, STATE_UNLOADED,
    STATUS_PENDING_CHECK, STATUS_PENDING_DOWNLOAD, STATUS_PENDING_COMPRESS,
    STATUS_PENDING_UPLOAD, STATUS_COMPLETED, STATUS_FAILED,
    fmt_size
)

sys.path.insert(0, str(Path(__file__).parent))

BOT_TOKEN: str = os.getenv("BOT_TOKEN", "")
ALLOWED_USERS: List[int] = [int(uid.strip()) for uid in os.getenv("ALLOWED_USERS", "").split(",") if uid.strip()]

if not ALLOWED_USERS or not BOT_TOKEN:
    print("❌ Ошибка: ALLOWED_USERS или BOT_TOKEN не заданы")
    sys.exit(1)

PID_FILE: str = os.getenv("TG2YA_PID_FILE", str(Path(__file__).resolve().with_name("backup.pid")))
LOCK_FILE: str = os.getenv("TG2YA_LOCK_FILE", str(Path(__file__).resolve().with_name("backup.lock")))
BOT_LOCK_FILE: str = str(Path(__file__).resolve().with_name("telegram_bot.lock"))

os.makedirs("logs", exist_ok=True)
file_handler: logging.handlers.RotatingFileHandler = logging.handlers.RotatingFileHandler(
    "logs/bot.log", maxBytes=20*1024*1024, backupCount=3, encoding='utf-8'
)
file_handler.setLevel(logging.INFO)
console_handler: logging.StreamHandler = logging.StreamHandler(sys.stdout)
console_handler.setLevel(logging.INFO)
formatter: logging.Formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
file_handler.setFormatter(formatter)
console_handler.setFormatter(formatter)
root_logger = logging.getLogger()
root_logger.setLevel(logging.INFO)
root_logger.addHandler(file_handler)
root_logger.addHandler(console_handler)

for noisy in ("yadisk", "asyncio", "urllib3", "httpcore", "httpx", "aiosqlite"):
    logging.getLogger(noisy).setLevel(logging.ERROR)

logging.getLogger("telegram").setLevel(logging.WARNING)
logging.getLogger("telegram.ext.Application").setLevel(logging.WARNING)
logging.getLogger("telegram.ext.ExtBot").setLevel(logging.WARNING)

class CancelledErrorFilter(logging.Filter):
    """Фильтр для подавления логов CancelledError."""
    def filter(self, record: logging.LogRecord) -> bool:
        msg: str = record.getMessage()
        if "CancelledError" in msg or "cancelled" in msg.lower():
            return False
        if "Fetching updates was aborted" in msg:
            return False
        return True

logging.getLogger("telegram.ext.Application").addFilter(CancelledErrorFilter())
logging.getLogger("telegram.ext.Application").setLevel(logging.ERROR)


logger = logging.getLogger(__name__)
logger.info(f"📋 Разрешённые пользователи: {ALLOWED_USERS}")

# =============================================================================
# ЛИМИТЕРЫ API TELEGRAM (aiolimiter)
# =============================================================================
API_USER_RATE: int = 18
API_WATCHER_RATE: int = 12
_user_limiter = AsyncLimiter(max_rate=API_USER_RATE, time_period=60)
_watcher_limiter = AsyncLimiter(max_rate=API_WATCHER_RATE, time_period=60)


class C:
    """Константы бота."""
    ITEMS_PER_PAGE: int = 10
    MAX_MSG_LEN: int = 4000
    PROGRESS_BAR_WIDTH: int = 13
    UPDATE_INTERVAL: float = 4.0
    LOG_LINES_PER_PAGE: int = 25
    MAX_ACTIVE_FILES_TOTAL: int = 10
    MAX_HISTORY_ITEMS: int = 10
    MAX_QUEUE_ITEMS: int = 20
    FILE_EMOJI: Dict[str, str] = {'photo': '📸', 'video': '🎬', 'audio': '🎵', 'document': '📄', 'archive': '🗜️', 'other': '📎'}

TYPE_NAMES: Dict[str, str] = {'all': 'Все', 'photo': 'Фото', 'video': 'Видео', 'audio': 'Аудио', 'document': 'Документы', 'archive': 'Архивы'}
STATUS_NAMES: Dict[str, str] = {'all': 'Все', 'uploaded': 'Скачано', 'unuploaded': 'Не скачано', 'new': 'Новые', 'skipped': 'Пропущено', 'error': 'Ошибки'}

BOT_STATUS_CACHE_TTL: float = 4.0


async def get_application_service(db: DatabaseManager | None = None) -> ApplicationService:
    """Build the shared service around this bot process's DatabaseManager."""
    return ApplicationService(
        db or await get_db(),
        LOCK_FILE,
        is_backup_running,
        download_base_dir=PROJECT_DIR,
    )


async def get_cached_bot_status(db: DatabaseManager) -> dict:
    """Возвращает кэшированный статус для бота."""
    return await _bot_state.get_cached_status(db)


def invalidate_bot_status_cache() -> None:
    """Инвалидирует кэш статуса бота и сбрасывает таймер watcher."""
    _bot_state.invalidate_status_cache()


def is_backup_running() -> bool:
    """Проверяет lock процесса и его PID, не доверяя одному PID-файлу."""
    return is_main_running(PID_FILE, LOCK_FILE, Path(__file__).with_name("main.py"))

async def get_heartbeat_age(db: DatabaseManager) -> float:
    """Возвращает возраст последнего heartbeat через DatabaseManager."""
    return await _bot_state.get_heartbeat_age(db)


@dataclass
class BotState:
    """Состояние бота."""
    _msg: Dict[int, int] = field(default_factory=dict)
    _menu: Dict[int, str] = field(default_factory=dict)
    _files_state: Dict[str, dict] = field(default_factory=dict)
    _watcher_tasks: Dict[str, asyncio.Task] = field(default_factory=dict)
    _background_tasks: Set[asyncio.Task] = field(default_factory=set)
    _edit_in_progress: Dict[int, bool] = field(default_factory=dict)
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    
    async def is_editing(self, uid: int) -> bool:
        async with self._lock:
            return self._edit_in_progress.get(uid, False)
    
    async def set_editing(self, uid: int, value: bool) -> None:
        async with self._lock:
            self._edit_in_progress[uid] = value
    
    async def get_msg(self, uid: int) -> Optional[int]:
        """Возвращает ID сообщения для пользователя."""
        async with self._lock:
            return self._msg.get(uid)
    
    async def set_msg(self, uid: int, msg_id: int) -> None:
        """Сохраняет ID сообщения для пользователя."""
        async with self._lock:
            self._msg[uid] = msg_id
    
    async def pop_msg(self, uid: int) -> Optional[int]:
        """Удаляет и возвращает ID сообщения."""
        async with self._lock:
            return self._msg.pop(uid, None)
    
    async def get_menu(self, uid: int) -> Optional[str]:
        """Возвращает текущее меню пользователя."""
        async with self._lock:
            return self._menu.get(uid)
    
    async def set_menu(self, uid: int, menu: str) -> None:
        """Сохраняет текущее меню пользователя."""
        async with self._lock:
            self._menu[uid] = menu
    
    async def get_files_state(self, key: str) -> dict:
        """Возвращает состояние файлового меню."""
        async with self._lock:
            return self._files_state.get(key, {}).copy()
    
    async def set_files_state(self, key: str, state: dict) -> None:
        """Сохраняет состояние файлового меню."""
        async with self._lock:
            self._files_state[key] = state
    
    async def get_watcher_task(self, key: str) -> Optional[asyncio.Task]:
        """Возвращает задачу watcher."""
        async with self._lock:
            return self._watcher_tasks.get(key)
    
    async def set_watcher_task(self, key: str, task: asyncio.Task) -> None:
        """Сохраняет задачу watcher."""
        async with self._lock:
            self._watcher_tasks[key] = task
    
    async def cancel_watcher_task(self, key: str) -> bool:
        """Отменяет watcher и дожидается его завершения."""
        async with self._lock:
            task: Optional[asyncio.Task] = self._watcher_tasks.pop(key, None)
        if task is None or task.done():
            return False
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return True
    
    async def clear_watcher_tasks(self) -> None:
        """Отменяет все watcher-задачи и дожидается их завершения."""
        async with self._lock:
            tasks = list(self._watcher_tasks.values())
            self._watcher_tasks.clear()
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def create_background_task(self, coroutine, *, name: Optional[str] = None) -> asyncio.Task:
        """Создаёт и учитывает фоновую задачу до завершения или shutdown."""
        task = asyncio.create_task(coroutine, name=name)
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)
        return task

    async def clear_background_tasks(self) -> None:
        """Отменяет все фоновые задачи и дожидается их завершения."""
        tasks = list(self._background_tasks)
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
    
    # Кэш статуса бота
    _status_cache: Optional[dict] = None
    _status_cache_time: float = 0
    
    def invalidate_status_cache(self) -> None:
        """Инвалидирует кэш статуса."""
        self._status_cache = None
        self._status_cache_time = 0
    
    async def get_cached_status(self, db: DatabaseManager) -> dict:
        """Возвращает кэшированный статус для бота."""
        now: float = time.time()
        if self._status_cache is not None and now - self._status_cache_time < BOT_STATUS_CACHE_TTL:
            return self._status_cache
        self._status_cache = await db.generate_status_snapshot()
        self._status_cache_time = now
        return self._status_cache
    
    # Кэш heartbeat age
    _cached_age: float = 0
    _cached_age_time: float = 0
    _last_user_action: float = time.time()
    
    async def get_heartbeat_age(self, db: DatabaseManager) -> float:
        """Возвращает возраст последнего heartbeat (кэш 2 секунды)."""
        now = time.time()
        if now - self._cached_age_time < 2.0:
            return self._cached_age
        self._cached_age_time = now
        try:
            self._cached_age = min(await db.get_heartbeat_age(), 999)
        except Exception:
            self._cached_age = 0
        return self._cached_age


_bot_state: BotState = BotState()


class FloodControl:
    """Общий Bot API cooldown с восстановлением после перезапуска."""
    STATE_KEY = "bot_api_retry_after_until"

    def __init__(self) -> None:
        self._wait_until: float = 0
        self._lock: asyncio.Lock = asyncio.Lock()
        self._loaded: bool = False

    async def _restore(self) -> None:
        """Восстанавливает отдельный Bot API cooldown из SQLite."""
        if self._loaded:
            return
        async with self._lock:
            if self._loaded:
                return
            try:
                db = await get_db()
                saved_until = await db.get_app_state(self.STATE_KEY, 0)
                self._wait_until = max(0.0, float(saved_until or 0))
                self._loaded = True
            except Exception as error:
                # Retry restoration on the next API call; do not mark a failed
                # database read as a successfully restored cooldown.
                logger.warning("Не удалось восстановить Bot API FloodWait: %s", error)

    async def wait(self) -> None:
        """Ожидает завершения всего серверного RetryAfter без удержания lock."""
        await self._restore()
        while True:
            async with self._lock:
                remaining = self._wait_until - time.time()
            if remaining <= 0:
                return
            await asyncio.sleep(remaining)

    async def handle_retry_after(self, e: RetryAfter) -> None:
        """Сохраняет полный RetryAfter; timedelta и числовые значения поддерживаются."""
        await self._restore()
        raw_wait = e.retry_after
        wait_seconds = (
            raw_wait.total_seconds()
            if hasattr(raw_wait, "total_seconds")
            else float(raw_wait)
        )
        deadline = time.time() + max(0.0, wait_seconds) + 1
        async with self._lock:
            self._wait_until = max(self._wait_until, deadline)
            self._loaded = True
            deadline = self._wait_until
            # Keep persistence inside the same critical section. Otherwise two
            # concurrent RetryAfter handlers can finish their SQLite writes out
            # of order and persist an older deadline over the newer cooldown.
            try:
                db = await get_db()
                await db.set_app_state(self.STATE_KEY, deadline)
            except Exception as error:
                # In-memory protection remains active if SQLite is temporarily unavailable.
                logger.error("Не удалось сохранить Bot API RetryAfter: %s", error)
        logger.warning(f"🌊 RetryAfter: ждём {wait_seconds:.1f}с")


_flood: FloodControl = FloodControl()


async def _telegram_request(bot: Any, uid: int, action: str, text: str, msg_id: Optional[int],
                            kb: Optional[InlineKeyboardMarkup], parse_mode: str, timeout: float,
                            is_user_action: bool = False) -> Optional[int]:
    """Выполняет Bot API запрос с лимитами и полноценной обработкой RetryAfter."""
    limiter = _user_limiter if is_user_action else _watcher_limiter
    attempt = 0
    while attempt < 3:
        try:
            # Consume a rate-limit token only after the global cooldown.
            # Otherwise queued requests could all wake and burst after RetryAfter.
            await _flood.wait()
            await limiter.acquire()
            # A different in-flight request may have received RetryAfter while
            # this request was waiting for its local limiter token.
            await _flood.wait()

            if action == 'send':
                msg: Any = await asyncio.wait_for(
                    bot.send_message(chat_id=uid, text=text, reply_markup=kb, parse_mode=parse_mode),
                    timeout=timeout)
                return msg.message_id

            await asyncio.wait_for(
                bot.edit_message_text(chat_id=uid, message_id=msg_id, text=text,
                                      reply_markup=kb, parse_mode=parse_mode),
                timeout=timeout)
            return msg_id

        except asyncio.TimeoutError:
            # A timed-out send may already have reached Telegram. Retrying it can
            # create duplicate messages, so preserve the no-retry rule for sends.
            if action == 'send':
                logger.warning("Telegram send timed out; not retrying to avoid duplicate messages")
                return 0
            attempt += 1
            if attempt < 3:
                await asyncio.sleep(2 ** (attempt - 1))
            else:
                # The edit may have succeeded even if its response was lost.
                return msg_id or 0

        except RetryAfter as e:
            # Telegram rejected the request with 429, so retrying after the
            # requested delay cannot duplicate a successfully accepted send.
            await _flood.handle_retry_after(e)
            await _flood.wait()
            continue

        except BadRequest as e:
            if "Message is not modified" in str(e):
                return msg_id if action == 'edit' else 0
            if action == 'edit' and "message to edit not found" in str(e).lower():
                await _bot_state.pop_msg(uid)
                new_msg_id = await _telegram_request(
                    bot, uid, 'send', text, None, kb, parse_mode, timeout, is_user_action
                )
                if new_msg_id:
                    await _bot_state.set_msg(uid, new_msg_id)
                return new_msg_id
            logger.error(f"❌ BadRequest: {str(e)[:100]}")
            return 0

        except (TimedOut, NetworkError) as e:
            # BadRequest also derives from NetworkError in supported PTB
            # versions, so its specific handling must run first.
            # Do not retry uncertain sends; edits are idempotent.
            if action == 'send':
                logger.warning(
                    "Telegram send failed with an uncertain network result; "
                    "not retrying to avoid duplicate messages: %s", e
                )
                return 0
            attempt += 1
            if attempt < 3:
                await asyncio.sleep(2 ** (attempt - 1))
            else:
                return msg_id or 0

        except asyncio.CancelledError:
            raise
        except Exception as e:
            attempt += 1
            if attempt < 3:
                await asyncio.sleep(2 ** (attempt - 1))
            else:
                logger.error(f"❌ Ошибка: {e}")
    return 0


async def _telegram_api_call(method: Callable, *args, **kwargs) -> Any:
    """Выполняет вспомогательный Bot API вызов с общим RetryAfter cooldown."""
    while True:
        await _flood.wait()
        try:
            return await method(*args, **kwargs)
        except RetryAfter as e:
            await _flood.handle_retry_after(e)
        except asyncio.CancelledError:
            raise


async def safe_callback_answer(callback: Any, text: Optional[str] = None,
                               show_alert: bool = False) -> None:
    """Отвечает на callback без ожидания истечения срока callback query."""
    await _flood._restore()
    if _flood._wait_until > time.time():
        logger.debug("Пропускаю callback answer: действует Bot API RetryAfter")
        return
    try:
        await callback.answer(text, show_alert=show_alert)
    except RetryAfter as e:
        await _flood.handle_retry_after(e)
        logger.warning("Telegram ограничил callback answer; cooldown сохранён")
    except BadRequest as e:
        logger.debug("Callback answer отклонён Telegram: %s", e)
    except asyncio.CancelledError:
        raise
    except Exception as e:
        logger.debug("Не удалось ответить на callback: %s", e)


async def safe_edit_or_send(bot: Any, uid: int, edit_id: Optional[int], text: str,
                            kb: Optional[InlineKeyboardMarkup] = None, parse_mode: str = 'HTML',
                            is_user_action: bool = False) -> Optional[int]:
    """Безопасно редактирует или отправляет новое сообщение."""
    if edit_id:
        result: Optional[int] = await _telegram_request(bot, uid, 'edit', text, edit_id, kb, parse_mode, 10.0, is_user_action)
        if result:
            return result
    result = await _telegram_request(bot, uid, 'send', text, None, kb, parse_mode, 10.0, is_user_action)
    if result:
        await _bot_state.set_msg(uid, result)
    return result


async def safe_edit(bot: Any, uid: int, msg_id: int, text: str, kb: Optional[InlineKeyboardMarkup] = None,
                    is_user_action: bool = False) -> bool:
    """Безопасно редактирует сообщение."""
    return bool(await _telegram_request(bot, uid, 'edit', text, msg_id, kb, 'HTML', 10.0, is_user_action))


async def send_temp_message(bot: Any, uid: int, text: str, delay: int = 3, kb: Optional[InlineKeyboardMarkup] = None) -> None:
    """Отправляет временное сообщение."""
    msg_id: Optional[int] = await _telegram_request(bot, uid, 'send', text, None, kb, 'HTML', 10.0, is_user_action=True)
    if msg_id:
        _bot_state.create_background_task(_delete_later(bot, uid, msg_id, delay), name=f"delete-temp-{uid}-{msg_id}")


async def _delete_later(bot: Any, uid: int, msg_id: int, delay: int) -> None:
    """Удаляет сообщение через задержку."""
    await asyncio.sleep(delay)
    try:
        await _telegram_api_call(bot.delete_message, chat_id=uid, message_id=msg_id)
    except Exception:
        pass


class Keyboard:
    """Фабрика клавиатур."""
    
    @staticmethod
    def _btn(text: str, callback: str) -> InlineKeyboardButton:
        """Создаёт кнопку."""
        return InlineKeyboardButton(text, callback_data=callback)
    
    @staticmethod
    def main(running: bool) -> InlineKeyboardMarkup:
        """Главное меню."""
        return InlineKeyboardMarkup([[
            Keyboard._btn("⏹️ Остановить" if running else "▶️ Запустить",
                          "backup_stop" if running else "backup_start")
        ], [
            Keyboard._btn("📊 Статистика", "stats")
        ], [
            Keyboard._btn("⚙️ Настройки", "settings")
        ]])
    
    @staticmethod
    def stats() -> InlineKeyboardMarkup:
        """Меню статистики."""
        return InlineKeyboardMarkup([
            [Keyboard._btn("📋 Лог", "logs"), Keyboard._btn("📋 Очередь", "queue")],
            [Keyboard._btn("⚠️ Ошибки", "errors_view"), Keyboard._btn("◀️ Назад", "main")]
        ])
    
    @staticmethod
    def settings() -> InlineKeyboardMarkup:
        """Меню настроек."""
        return InlineKeyboardMarkup([
            [Keyboard._btn("📁 Управление чатами", "chats")],
            [Keyboard._btn("🕐 Окна работы", "windows")],
            [Keyboard._btn("📨 Чат для отчётов", "report_chat")],
            [Keyboard._btn("🛠️ Админ-панель", "admin")],
            [Keyboard._btn("◀️ Назад", "main")]
        ])

    @staticmethod
    def report_chat(chat_id: Optional[int]) -> InlineKeyboardMarkup:
        """Кнопки настройки отдельного чата отчётов."""
        buttons = [[Keyboard._btn("✏️ Изменить чат", "set_report_chat")]]
        if chat_id is not None:
            buttons.append([Keyboard._btn("🗑️ Отключить отчёты", "clear_report_chat")])
        buttons.append([Keyboard._btn("◀️ Назад", "settings")])
        return InlineKeyboardMarkup(buttons)
    
    @staticmethod
    def back(callback: str) -> InlineKeyboardMarkup:
        """Кнопка назад."""
        return InlineKeyboardMarkup([[Keyboard._btn("◀️ Назад", callback)]])
    
    @staticmethod
    def admin() -> InlineKeyboardMarkup:
        """Админ-панель."""
        return InlineKeyboardMarkup([
            [Keyboard._btn("💀 Завершить main.py", "force_kill")],
            [Keyboard._btn("🗑️ Очистить очередь", "clear_queue")],
            [Keyboard._btn("🧹 Очистить temp", "cleanup_temp")],
            [Keyboard._btn("🔄 Сбросить статистику", "reset_all_stats")],
            [Keyboard._btn("◀️ Назад", "settings")]
        ])
    
    @staticmethod
    def errors() -> InlineKeyboardMarkup:
        """Меню ошибок."""
        return InlineKeyboardMarkup([
            [Keyboard._btn("🗑️ Очистить ошибки", "errors_clear")],
            [Keyboard._btn("◀️ Назад", "main")]
        ])
    
    @staticmethod
    def windows(windows: List[Dict[str, str]], auto: bool) -> InlineKeyboardMarkup:
        """Меню окон работы."""
        buttons: List[List[InlineKeyboardButton]] = [[Keyboard._btn("➕ Добавить окно", "add_window")]]
        if windows:
            buttons.append([Keyboard._btn("❌ Удалить окно", "remove_window")])
            buttons.append([Keyboard._btn("🗑️ Очистить все окна", "clear_windows")])
            buttons.append([Keyboard._btn(f"🔄 Автозапуск: {'✅' if auto else '❌'}", "toggle_auto")])
        buttons.append([Keyboard._btn("◀️ Назад", "settings")])
        return InlineKeyboardMarkup(buttons)
    
    @staticmethod
    def logs(page: int, total_pages: int) -> InlineKeyboardMarkup:
        """Меню логов."""
        btns: List[InlineKeyboardButton] = [Keyboard._btn("🔄 Обновить", "logs_refresh")]
        if page < total_pages - 1:
            btns.append(Keyboard._btn("◀️ Старые", f"logs_page:{page+1}"))
        if page > 0:
            btns.append(Keyboard._btn("▶️ Новые", f"logs_page:{page-1}"))
        kb_rows: List[List[InlineKeyboardButton]] = [btns] if btns else []
        kb_rows.append([Keyboard._btn("◀️ Назад в меню", "main")])
        return InlineKeyboardMarkup(kb_rows)
    
    @staticmethod
    def topics_with_checkboxes(chat_id: int, topics: List[dict], page: int, total_pages: int) -> InlineKeyboardMarkup:
        """Меню тем с чекбоксами."""
        kb: List[List[InlineKeyboardButton]] = []
        for t in topics:
            emoji: str = "✅" if t.get('is_full') else ("🔘" if t.get('is_partial') else "⬜")
            kb.append([Keyboard._btn(f"{emoji} 📂 {t['name']} ({t.get('selected', 0)}/{t.get('total', 0)})",
                                     f"topic_menu:{chat_id}:{t['id']}")])
        nav: List[InlineKeyboardButton] = []
        if total_pages > 1:
            if page > 0:
                nav.append(Keyboard._btn(f"◀️ Стр. {page}/{total_pages}", f"topics_page:{chat_id}:{page-1}"))
            if page < total_pages - 1:
                nav.append(Keyboard._btn(f"▶️ Стр. {page+2}/{total_pages}", f"topics_page:{chat_id}:{page+1}"))
        if nav:
            kb.append(nav)
        kb.append([Keyboard._btn("✅ Выбрать все темы", f"topics_select_all:{chat_id}"),
                   Keyboard._btn("⬜ Снять все", f"topics_select_none:{chat_id}")])
        kb.append([Keyboard._btn("◀️ Назад", f"chat_manage:{chat_id}")])
        return InlineKeyboardMarkup(kb)
    
    @staticmethod
    def files_with_filters(chat_id: int, topic_id: str, files: List[dict], selected_ids: Set[int],
                           page: int, total_pages: int, type_filter: str, status_filter: str,
                           sort_by: str, sort_order: str) -> InlineKeyboardMarkup:
        """Меню файлов с фильтрами."""
        kb: List[List[InlineKeyboardButton]] = []
        
        type_btns: List[InlineKeyboardButton] = []
        for ft, emoji in [('all', '📋'), ('photo', '📸'), ('video', '🎬'), ('audio', '🎵'), ('document', '📄'), ('archive', '🗜️')]:
            prefix: str = "✅" if type_filter == ft else ""
            type_btns.append(Keyboard._btn(f"{prefix}{emoji}", f"fyt:{chat_id}:{topic_id}:{ft}"))
        kb.append(type_btns)
        
        status_btns: List[InlineKeyboardButton] = []
        for sf, emoji in [('all', '📋'), ('unuploaded', '⬜'), ('uploaded', '📥'), ('new', '🆕'), ('skipped', '⏭️'), ('error', '❌')]:
            prefix = "✅" if status_filter == sf else ""
            status_btns.append(Keyboard._btn(f"{prefix}{emoji}", f"fys:{chat_id}:{topic_id}:{sf}"))
        kb.append(status_btns)
        
        sort_btns: List[InlineKeyboardButton] = []
        for field, label in [('date', '📅 Дата'), ('name', '🔤 Имя'), ('size', '📦 Размер')]:
            order_text: str = "▲" if sort_by == field and sort_order == 'asc' else "▼"
            new_order: str = 'asc' if sort_by != field or sort_order == 'desc' else 'desc'
            sort_btns.append(Keyboard._btn(f"{label} {order_text}", 
                                           f"fso:{chat_id}:{topic_id}:{field}:{new_order}"))
        kb.append(sort_btns)
        
        per_page: int = 10
        start: int = page * per_page
        for f in files[start:start + per_page]:
            is_selected: bool = f['message_id'] in selected_ids
            file_type: str = f.get('file_type', f.get('type', 'other'))
            type_emoji: str = C.FILE_EMOJI.get(file_type, '📎')
            state: int = f.get('state', STATE_UNLOADED)
            if is_selected:
                status_emoji = '☑️'
            elif state == STATE_UPLOADED:
                status_emoji = '✅'
            elif state == STATE_NEW:
                status_emoji = '🆕'
            elif state == STATE_ERROR:
                status_emoji = '❌'
            elif state == STATE_SKIPPED:
                status_emoji = '⏭️'
            else:
                status_emoji = '⬜'
            filename: str = f['filename'][:35] if 'filename' in f else 'unknown'
            size: int = f.get('size', f.get('file_size', 0))
            btn_text: str = f"{status_emoji} {type_emoji} {filename} ({fmt_size(size)})"
            kb.append([Keyboard._btn(btn_text, f"ft:{chat_id}:{topic_id}:{f['message_id']}")])
        
        nav = []
        if total_pages > 1:
            if page > 0:
                nav.append(Keyboard._btn(f"◀️ Стр. {page}/{total_pages}", 
                                         f"fpg:{chat_id}:{topic_id}:{page-1}"))
            if page < total_pages - 1:
                nav.append(Keyboard._btn(f"Стр. {page+2}/{total_pages} ▶️", 
                                         f"fpg:{chat_id}:{topic_id}:{page+1}"))
        if nav:
            kb.append(nav)
        
        kb.append([Keyboard._btn("✅ Выбрать всё", f"fsa:{chat_id}:{topic_id}"),
                   Keyboard._btn("⬜ Снять всё", f"fsn:{chat_id}:{topic_id}")])
        kb.append([Keyboard._btn("🆕 Выбрать новые", f"fsw:{chat_id}:{topic_id}"),
                   Keyboard._btn("⬜ Нескачанные", f"fsu:{chat_id}:{topic_id}")])
        
        if any(f.get('state') == STATE_ERROR for f in files):
            kb.append([Keyboard._btn("🔄 Сбросить ошибки", f"fre:{chat_id}:{topic_id}")])
        
        kb.append([Keyboard._btn(f"💾 Сохранить ({len(selected_ids)}/{len(files)})", f"files_save:{chat_id}:{topic_id}"),
                   Keyboard._btn("◀️ Назад", f"files_topics:{chat_id}")])
        
        return InlineKeyboardMarkup(kb)


def fmt_bar(p: Optional[float]) -> str:
    """Форматирует прогресс-бар."""
    if p is None:
        p = 0.0
    try:
        p = float(p)
    except (ValueError, TypeError):
        p = 0.0
    p = max(0.0, min(100.0, p))
    width: int = C.PROGRESS_BAR_WIDTH
    filled: int = int(width * p / 100.0)
    filled = max(0, min(width, filled))
    empty: int = width - filled
    bar: str = '▰' * filled + '▱' * empty
    return f"[{bar}] {p:.0f}%"


_animation_counter: int = 0
_compress_speed_cache: Dict[str, Tuple[float, Optional[float]]] = {}


def get_animated_header() -> str:
    """Меняет иконку при каждом вызове (индикатор жизни сервера)."""
    global _animation_counter
    _animation_counter += 1
    return "🟢" if _animation_counter % 2 == 0 else "⚪"


def _fmt_active_line(op_type, item, context):
    lines = []
    filename = item.get('filename', 'unknown')[:40]
    size = item.get('size', 0)
    size_str = f"({fmt_size(size)})" if size else ""
    show_progress = size > 10 * 1024 * 1024
    progress = item.get('progress')
    if progress is not None:
        try:
            progress = float(progress)
            progress = max(0.0, min(100.0, progress))
        except (ValueError, TypeError):
            progress = 0.0
    else:
        progress = 0.0
    if op_type == 'download':
        lines.append(f"📥 {filename}  {size_str}")
        if context == 'main' and progress > 0 and show_progress:
            lines.append(f"   {fmt_bar(progress)}")
        elif context == 'stats' and progress > 0:
            lines[-1] += f" {progress:.0f}%"
    elif op_type == 'compress':
        speed = item.get('speed', 0)
        eta = item.get('eta')
        cache_key = f"compress_speed_{item.get('filename', '')}"
        if (speed or 0) > 0:
            _compress_speed_cache[cache_key] = (speed, eta)
        elif cache_key in _compress_speed_cache:
            speed, eta = _compress_speed_cache[cache_key]
        lines.append(f"🗜️ {filename}  {size_str}")
        fake_100 = (progress is not None and progress >= 99.9 and (speed or 0) == 0)
        if context == 'main' and progress > 0 and show_progress and not fake_100:
            lines.append(f"   {fmt_bar(progress)}")
            if (speed or 0) > 0:
                info = f"   x{speed:.1f}"
                if eta:
                    info += f" | ETA {int(eta)}s"
                lines.append(info)
        elif context == 'stats':
            if progress > 0:
                lines[-1] += f" {progress:.0f}%"
            if (speed or 0) > 0:
                info = f"   x{speed:.1f}"
                if eta:
                    info += f" | ETA {int(eta)}s"
                lines.append(info)
    elif op_type == 'upload':
        lines.append(f"📤 {filename}  {size_str}")
        if context == 'main' and progress > 0 and show_progress:
            lines.append(f"   {fmt_bar(progress)}")
        elif context == 'stats' and progress > 0:
            lines[-1] += f" {progress:.0f}%"
    return lines

def format_active_files(status: dict, context: str = 'main', max_items: Optional[int] = None) -> List[str]:
    """Форматирует список активных файлов."""
    if max_items is None:
        max_items = C.MAX_ACTIVE_FILES_TOTAL
    
    lines: List[str] = []
    downloading: List[dict] = status.get('downloading', [])
    compressing: List[dict] = status.get('compressing', [])
    uploading: List[dict] = status.get('uploading', [])
    
    total: int = len(downloading) + len(compressing) + len(uploading)
    if total == 0:
        return []
    
    shown_download: List[dict] = []
    shown_compress: List[dict] = []
    shown_upload: List[dict] = []
    remaining: int = max_items
    
    if downloading:
        take: int = min(len(downloading), max(1, remaining // 3))
        shown_download = downloading[:take]
        remaining -= len(shown_download)
    if compressing:
        take = min(len(compressing), max(1, remaining // 2 if uploading else remaining))
        shown_compress = compressing[:take]
        remaining -= len(shown_compress)
    if uploading:
        take = min(len(uploading), remaining)
        shown_upload = uploading[:take]
        remaining -= len(shown_upload)
    
    if remaining > 0:
        all_remaining: List[Tuple[str, dict]] = []
        if len(downloading) > len(shown_download):
            all_remaining.extend([('download', item) for item in downloading[len(shown_download):]])
        if len(compressing) > len(shown_compress):
            all_remaining.extend([('compress', item) for item in compressing[len(shown_compress):]])
        if len(uploading) > len(shown_upload):
            all_remaining.extend([('upload', item) for item in uploading[len(shown_upload):]])
        
        for op_type, item in all_remaining[:remaining]:
            if op_type == 'download':
                shown_download.append(item)
            elif op_type == 'compress':
                shown_compress.append(item)
            else:
                shown_upload.append(item)
    
    all_shown: List[Tuple[str, dict]] = []
    all_shown.extend([('download', item) for item in shown_download])
    all_shown.extend([('compress', item) for item in shown_compress])
    all_shown.extend([('upload', item) for item in shown_upload])
    
    hidden_download: int = len(downloading) - len(shown_download)
    hidden_compress: int = len(compressing) - len(shown_compress)
    hidden_upload: int = len(uploading) - len(shown_upload)
    
    for op_type, item in all_shown:
        lines.extend(_fmt_active_line(op_type, item, context))
    
    total_hidden: int = hidden_download + hidden_compress + hidden_upload
    if total_hidden > 0:
        lines.append(f"\n📋 И ещё {total_hidden} активных файлов...")
        if hidden_download:
            lines.append(f"   📥 скачивание: {hidden_download}")
        if hidden_compress:
            lines.append(f"   🗜️ сжатие: {hidden_compress}")
        if hidden_upload:
            lines.append(f"   📤 загрузка: {hidden_upload}")
    
    return lines



def _format_scan_progress(scan_progress: dict, chat_names: dict) -> str:
    """Форматирует прогресс сканирования для отображения в меню."""
    active_scans = {k: v for k, v in scan_progress.items() if not v.get("completed", True)}
    if not active_scans:
        return ""
    
    lines = ["\n🔄 <b>Идёт сканирование:</b>"]
    for cid, data in scan_progress.items():
        display_name = chat_names.get(cid, data.get("chat_name", f"Чат {cid}"))
        pct = data.get("percent", 0)
        topic = data.get("current_topic", "")
        files = data.get("files_found", 0)
        if data.get("completed"):
            lines.append(f"  ✅ {display_name}")
            lines.append(f"     {'▰' * C.PROGRESS_BAR_WIDTH} 100%")
            lines.append(f"     📊 {files} файлов")
        else:
            bar = "▰" * int(C.PROGRESS_BAR_WIDTH * pct / 100) + "▱" * (C.PROGRESS_BAR_WIDTH - int(C.PROGRESS_BAR_WIDTH * pct / 100))
            lines.append(f"  📁 {display_name}")
            lines.append(f"     {bar} {pct:.0f}%")
            if topic and topic != "None":
                lines.append(f"     📂 {topic[:35]}")
            lines.append(f"     📊 {files} файлов")
    return "\n".join(lines)


def _format_scan_progress_single(chat_scan: dict, chat_name: str) -> str:
    """Форматирует прогресс сканирования одного чата."""
    if not chat_scan or chat_scan.get("completed", True):
        return ""
    
    pct = chat_scan.get("percent", 0)
    bar = "▰" * int(C.PROGRESS_BAR_WIDTH * pct / 100) + "▱" * (C.PROGRESS_BAR_WIDTH - int(C.PROGRESS_BAR_WIDTH * pct / 100))
    topic = chat_scan.get("current_topic", "")
    files_found = chat_scan.get("files_found", 0)
    
    text = f"\n🔄 <b>Идёт сканирование...</b>\n{bar} {pct:.0f}%"
    if topic and topic != "None":
        text += f"\n📂 {topic[:40]}"
    if files_found > 0:
        text += f"\n📊 Найдено: {files_found} файлов"
    return text

async def _format_main(db: DatabaseManager) -> str:
    """Форматирует главное меню — только сессионные данные."""
    status: dict = await get_cached_bot_status(db)
    is_running: bool = is_backup_running()
    age: float = await get_heartbeat_age(db) if is_running else 0

    age_str = f" {age:.1f}s" if is_running and age > 0 else ""
    lines = [
        f"⚡ Telegram Backup {get_animated_header()}{age_str}",
        "⏸️ На паузе" if status.get('paused') else ("🟢 Активен" if is_running else "⚪ Не активен"),
        ""
    ]
    active_lines: List[str] = format_active_files(status, 'main')
    if active_lines:
        lines.extend(active_lines)
        lines.append("")

    summary: dict = status['summary']

    lines.append(f"📄 Очередь: {summary.get('pending', 0)} / {summary.get('selected_snapshot', 0)}")
    line: str = f"📤 Загружено: {summary.get('uploaded', 0)}"
    if summary.get('skipped', 0) > 0:
        line += f"  ⏭️ Было: {summary.get('skipped', 0)}"
    lines.append(line)

    file_errors: int = summary.get('file_errors') or 0
    system_errors: int = summary.get('system_errors') or 0
    if file_errors > 0 or system_errors > 0:
        lines.append(f"❌ Ошибок: 📄{file_errors} / ⚙️{system_errors}")

    pending_by_stage = summary.get('pending_by_stage', {})
    if pending_by_stage:
        parts = []
        if pending_by_stage.get('check'):
            parts.append(f"🔍{pending_by_stage['check']}")
        if pending_by_stage.get('download'):
            parts.append(f"📥{pending_by_stage['download']}")
        if pending_by_stage.get('compress'):
            parts.append(f"🗜️{pending_by_stage['compress']}")
        if pending_by_stage.get('upload'):
            parts.append(f"📤{pending_by_stage['upload']}")
        if parts:
            lines.append(f"⏳ {' '.join(parts)}")

    # Если очередь пуста и main.py работает — проверим, не идёт ли сканирование
    if summary.get("pending", 0) == 0 and is_backup_running():
        scan_progress = await db.get_scan_progress()
        chat_names = {str(cid): await db.get_chat_name(cid) for cid in scan_progress}
        scan_text = _format_scan_progress(scan_progress, chat_names)
        if scan_text:
            lines.append(scan_text)
    return "\n".join(lines)[:C.MAX_MSG_LEN]


async def _format_stats(db: DatabaseManager) -> str:
    """Форматирует детальную статистику — общие данные за всё время."""
    status: dict = await get_cached_bot_status(db)
    summary: dict = status['summary']

    lines: List[str] = [f"📊 ДЕТАЛЬНАЯ СТАТИСТИКА {get_animated_header()}\n"]

    lines.append(f"📄 Очередь: {summary.get('pending', 0)} / {summary.get('selected_snapshot', 0)}")
    line: str = f"✅ Всего: {summary.get('total_uploaded', 0)}"
    if summary.get('total_skipped', 0) > 0:
        line += f"  ⏭️ Было: {summary.get('total_skipped', 0)}"
    lines.append(line)

    total_bytes: int = sum(s.get('total_bytes', 0) for s in status.get('chat_stats', {}).values())
    uploaded_bytes: int = summary.get('uploaded_bytes', 0)
    lines.append(f"💾 {fmt_size(uploaded_bytes)} / {fmt_size(total_bytes)}")

    total_compressed = summary.get('total_compressed', 0)
    saved_bytes = summary.get('saved_bytes', 0)
    if total_compressed > 0:
        lines.append(f"🗜️ Сжато: {total_compressed} / -{fmt_size(saved_bytes)}")

    pending_by_stage = summary.get('pending_by_stage', {})
    if pending_by_stage:
        parts = []
        if pending_by_stage.get('check'):
            parts.append(f"🔍{pending_by_stage['check']}")
        if pending_by_stage.get('download'):
            parts.append(f"📥{pending_by_stage['download']}")
        if pending_by_stage.get('compress'):
            parts.append(f"🗜️{pending_by_stage['compress']}")
        if pending_by_stage.get('upload'):
            parts.append(f"📤{pending_by_stage['upload']}")
        if parts:
            lines.append(f"⏳ {' '.join(parts)}")

    active_lines = format_active_files(status, 'stats')
    if active_lines:
        lines.append("\n⚡ АКТИВНЫЕ ФАЙЛЫ")
        lines.extend(active_lines)

    history: List[dict] = await db.get_history(30)
    if history:
        lines.append("\n📋 ПОСЛЕДНИЕ ОПЕРАЦИИ")
        grouped: Dict[str, Dict[str, List[dict]]] = {}
        icons: Dict[str, str] = {'uploaded': '✅', 'downloaded': '📥', 'compressed': '🗜️', 'skipped': '⏭️', 'queued': '⏳', 'error': '❌'}

        for entry in history:
            chat: str = entry.get('chat_name', 'Неизвестный чат')
            topic: str = entry.get('topic_name', 'Общая тема')
            grouped.setdefault(chat, {}).setdefault(topic, []).append(entry)

        shown: int = 0
        for chat, topics in grouped.items():
            if shown >= C.MAX_HISTORY_ITEMS:
                break
            lines.append(f"📁 {chat}")
            shown += 1
            for topic, entries in topics.items():
                if shown >= C.MAX_HISTORY_ITEMS:
                    break
                if topic != "Общая тема":
                    lines.append(f"   📂 {topic}")
                    shown += 1
                take: int = min(len(entries), max(1, (C.MAX_HISTORY_ITEMS - shown) // max(1, len(topics))))
                for entry in entries[:take]:
                    if shown >= C.MAX_HISTORY_ITEMS:
                        break
                    icon: str = icons.get(entry.get('status', ''), '📎')
                    filename: str = entry.get('filename', 'unknown')[:35]
                    size: int = entry.get('size', 0)
                    compressed: int = entry.get('compressed_size', 0)
                    if entry.get('status') == 'compressed' and compressed > 0:
                        size_str = f" {fmt_size(size)} → {fmt_size(compressed)}"
                    elif size > 0:
                        size_str = f" ({fmt_size(size)})"
                    else:
                        size_str = ""
                    lines.append(f"      {icon} {filename}{size_str}")
                    shown += 1
                if len(entries) > take and shown < C.MAX_HISTORY_ITEMS:
                    lines.append(f"      ... и ещё {len(entries) - take}")
                    shown += 1
            if shown < C.MAX_HISTORY_ITEMS:
                lines.append("")
                shown += 1

    return "\n".join(lines)[:C.MAX_MSG_LEN]
async def format_main_menu(db: DatabaseManager) -> str:
    """Форматирует главное меню."""
    return await _format_main(db)


async def format_stats_menu(db: DatabaseManager) -> str:
    """Форматирует меню статистики."""
    return await _format_stats(db)


async def watch_menu(uid: int, bot: Any, menu_name: str, format_func: Callable, kb_func: Callable) -> None:
    """Наблюдает за меню и обновляет при изменениях."""
    last_hash: Optional[str] = None
    errors: int = 0
    first_update: bool = True
    try:
        logger.info(f"🔄 Автообновление меню запущено для {uid}")
        while True:
            if first_update:
                await asyncio.sleep(1.0)
                first_update = False
            else:
                if time.time() - _bot_state._last_user_action > 1800:
                    logger.info(f"💤 Автообновление меню остановлено для {uid}")
                    break
                await asyncio.sleep(C.UPDATE_INTERVAL)
            current_menu = await _bot_state.get_menu(uid)
            if current_menu != menu_name or current_menu == '':
                break
            if errors >= 5:
                logger.warning(f"⚠️ Watcher для {uid} остановлен после {errors} ошибок")
                break
            try:
                if await _bot_state.is_editing(uid):
                    continue
                    
                text: str = await format_func()
                text_hash: str = hashlib.md5(text.encode()).hexdigest()
                if text_hash != last_hash:
                    last_hash = text_hash
                    msg_id: Optional[int] = await _bot_state.get_msg(uid)
                    if msg_id:
                        kb: InlineKeyboardMarkup = kb_func()
                        await _bot_state.set_editing(uid, True)
                        try:
                            await safe_edit(bot, uid, msg_id, text, kb, is_user_action=False)
                            errors = 0
                        finally:
                            await _bot_state.set_editing(uid, False)
            except RetryAfter as e:
                wait = min(e.retry_after + 5, 120)
                logger.warning(f"🌊 Watcher flood: ждём {wait}с")
                await asyncio.sleep(wait)
                errors = 0
            except Exception:
                errors += 1
                await asyncio.sleep(min(errors * 5, 30))
    except asyncio.CancelledError:
        pass


async def watch_scan_menu(
    uid: int, bot: Any, menu_name: str, render_func: Callable[[], Any]
) -> None:
    """Обновляет открытое меню чатов, пока выполняется сканирование."""
    last_state: Optional[Tuple[str, str]] = None
    errors = 0
    try:
        logger.info("🔄 Автообновление меню сканирования запущено для %s", uid)
        while True:
            await asyncio.sleep(C.UPDATE_INTERVAL)
            if await _bot_state.get_menu(uid) != menu_name:
                return
            if not is_backup_running():
                break
            if await _bot_state.is_editing(uid):
                continue
            try:
                text, kb = await render_func()
                state = (text, repr(kb.inline_keyboard if kb else None))
                if state == last_state:
                    continue
                last_state = state
                if await _bot_state.get_menu(uid) != menu_name:
                    return
                msg_id = await _bot_state.get_msg(uid)
                if msg_id:
                    await _bot_state.set_editing(uid, True)
                    try:
                        await safe_edit(bot, uid, msg_id, text, kb, is_user_action=False)
                        errors = 0
                    finally:
                        await _bot_state.set_editing(uid, False)
            except Exception:
                errors += 1
                logger.exception("Ошибка автообновления меню сканирования для %s", uid)
                if errors >= 5:
                    break
                await asyncio.sleep(min(errors * 5, 30))

        # Refresh once after the scan exits so the progress indicator and
        # scan-only buttons are replaced with the final menu state.
        if await _bot_state.get_menu(uid) == menu_name:
            text, kb = await render_func()
            state = (text, repr(kb.inline_keyboard if kb else None))
            if state != last_state and await _bot_state.get_menu(uid) == menu_name:
                msg_id = await _bot_state.get_msg(uid)
                if msg_id:
                    await _bot_state.set_editing(uid, True)
                    try:
                        await safe_edit(bot, uid, msg_id, text, kb, is_user_action=False)
                    finally:
                        await _bot_state.set_editing(uid, False)
    except asyncio.CancelledError:
        pass
    except Exception:
        logger.exception("Ошибка финального обновления меню сканирования для %s", uid)


class MenuRenderer:
    """Универсальный рендерер меню."""
    
    def __init__(self, bot: Any, uid: int) -> None:
        """Инициализирует рендерер."""
        self.bot: Any = bot
        self.uid: int = uid
        self._watcher_task: Optional[asyncio.Task] = None
    
    async def _stop_watcher(self) -> None:
        """Останавливает предыдущий watcher этого пользователя."""
        await _bot_state.cancel_watcher_task(f"menu_{self.uid}")
        if self._watcher_task and not self._watcher_task.done():
            self._watcher_task.cancel()
            await asyncio.gather(self._watcher_task, return_exceptions=True)
        self._watcher_task = None
        await _bot_state.set_menu(self.uid, '')
    
    async def render(self, menu_type: str, edit_id: Optional[int] = None, **kwargs) -> Optional[int]:
        """Рендерит меню указанного типа."""
        await self._stop_watcher()
        await _bot_state.set_menu(self.uid, menu_type)
        
        handlers: Dict[str, Callable] = {
            'main': self._render_main,
            'stats': self._render_stats,
            'queue': self._render_queue,
            'errors': self._render_errors,
            'logs': self._render_logs,
            'settings': self._render_settings,
            'report_chat': self._render_report_chat,
            'admin': self._render_admin,
            'windows': self._render_windows,
            'chats': self._render_chats,
            'chat_manage': self._render_chat_manage,
            'files_topics': self._render_files_topics,
            'files': self._render_files,
        }
        
        handler: Optional[Callable] = handlers.get(menu_type)
        if not handler:
            return None
        
        text, kb = await handler(**kwargs)
        msg_id: Optional[int] = await safe_edit_or_send(self.bot, self.uid, edit_id, text, kb, is_user_action=True)
        
        if msg_id and menu_type in ('main', 'stats'):
            db: DatabaseManager = await get_db()
            format_func: Callable = format_main_menu if menu_type == 'main' else format_stats_menu
            kb_func: Callable = lambda: Keyboard.main(is_backup_running()) if menu_type == 'main' else Keyboard.stats()
            self._watcher_task = asyncio.create_task(
                watch_menu(
                    self.uid, self.bot, menu_type,
                    lambda: format_func(db), kb_func
                ),
                name=f"menu-watcher-{self.uid}",
            )
            await _bot_state.set_watcher_task(f"menu_{self.uid}", self._watcher_task)
        elif msg_id and menu_type in ('chats', 'chat_manage') and is_backup_running():
            self._watcher_task = asyncio.create_task(
                watch_scan_menu(
                    self.uid, self.bot, menu_type, lambda: handler(**kwargs)
                ),
                name=f"scan-menu-watcher-{self.uid}",
            )
            await _bot_state.set_watcher_task(f"menu_{self.uid}", self._watcher_task)

        return msg_id
    
    async def _render_main(self, **kwargs) -> Tuple[str, InlineKeyboardMarkup]:
        """Рендерит главное меню."""
        db: DatabaseManager = await get_db()
        return await format_main_menu(db), Keyboard.main(is_backup_running())
    
    async def _render_stats(self, **kwargs) -> Tuple[str, InlineKeyboardMarkup]:
        """Рендерит меню статистики."""
        db: DatabaseManager = await get_db()
        return await format_stats_menu(db), Keyboard.stats()
    
    async def _render_queue(self, **kwargs) -> Tuple[str, InlineKeyboardMarkup]:
        """Рендерит меню очереди."""
        db: DatabaseManager = await get_db()
        status: dict = await get_cached_bot_status(db)
        items: List[dict] = await db.get_queue_items(limit=100)
        chat_names: Dict[str, str] = status.get('chat_names', {})
        
        if not items:
            return "📋 ОЧЕРЕДЬ ПУСТА", Keyboard.back("stats")
        
        grouped: Dict[str, Dict[str, List[dict]]] = {}
        icons: Dict[str, str] = {'pending_check': '🔍', 'pending_download': '📥', 'pending_compress': '🎬', 'pending_upload': '📤'}
        for item in items:
            chat: str = chat_names.get(str(item['chat_id']), f"Chat {item['chat_id']}")
            topic: str = "Общая тема"
            if item.get('topic_id'):
                tid = item['topic_id']
                topic_name = await db.get_topic_name(item['chat_id'], tid)
                topic = topic_name or f"Тема {tid}"
            grouped.setdefault(chat, {}).setdefault(topic, []).append(item)
        
        lines: List[str] = ["📋 ОЧЕРЕДЬ ФАЙЛОВ"]
        shown: int = 0
        for chat, topics in grouped.items():
            if shown >= C.MAX_QUEUE_ITEMS:
                break
            lines.append(f"📁 {chat}")
            shown += 1
            for topic, files in topics.items():
                if shown >= C.MAX_QUEUE_ITEMS:
                    break
                if topic != "Общая тема":
                    lines.append(f"   📂 {topic}")
                    shown += 1
                take: int = min(len(files), max(1, (C.MAX_QUEUE_ITEMS - shown) // max(1, len(topics))))
                for f in files[:take]:
                    if shown >= C.MAX_QUEUE_ITEMS:
                        break
                    icon: str = icons.get(f.get('status', ''), '⏳')
                    size: str = f" ({fmt_size(f.get('file_size', 0))})" if f.get('file_size') else ""
                    lines.append(f"      {icon} {f['filename'][:45]}{size}")
                    shown += 1
                if len(files) > take and shown < C.MAX_QUEUE_ITEMS:
                    lines.append(f"      ... и ещё {len(files) - take}")
                    shown += 1
            if shown < C.MAX_QUEUE_ITEMS:
                lines.append("")
                shown += 1
        
        lines.append(f"📊 Всего в очереди: {status['summary'].get('pending', 0)} файлов")
        return "\n".join(lines)[:C.MAX_MSG_LEN], Keyboard.back("stats")
    
    async def _render_errors(self, **kwargs) -> Tuple[str, InlineKeyboardMarkup]:
        """Рендерит меню ошибок."""
        db: DatabaseManager = await get_db()
        file_errs: List[dict] = await db.get_file_errors(50)
        sys_errs: List[dict] = await db.get_system_errors(50)
        all_errors: List[dict] = [{'type': 'file', **dict(e)} for e in file_errs] + [{'type': 'system', **dict(e)} for e in sys_errs]
        
        file_errs: List[dict] = [e for e in all_errors if e.get('type') == 'file']
        sys_errs: List[dict] = [e for e in all_errors if e.get('type') == 'system']
        
        if not file_errs and not sys_errs:
            return "⚠️ Нет сохранённых ошибок", Keyboard.errors()
        
        lines: List[str] = ["⚠️ ПОСЛЕДНИЕ ОШИБКИ\n"]
        for err in file_errs[:20]:
            ts: str = datetime.fromtimestamp(err.get('timestamp', time.time())).strftime('%H:%M:%S')
            lines.append(f"📄 [{ts}] {err.get('chat_name', '')} / {err.get('topic_name', '')}")
            lines.append(f"   {err.get('filename', '')[:40]}")
            lines.append(f"   ❌ {err.get('error', '')[:100]}")
            lines.append("")
        for err in sys_errs[:10]:
            ts = datetime.fromtimestamp(err.get('timestamp', time.time())).strftime('%H:%M:%S')
            lines.append(f"⚙️ [{ts}] {err.get('component', '')}")
            lines.append(f"   ❌ {err.get('error', '')[:100]}")
            lines.append("")
        return "\n".join(lines)[:C.MAX_MSG_LEN], Keyboard.errors()
    
    async def _render_logs(self, page: int = 1, **kwargs) -> Tuple[str, InlineKeyboardMarkup]:
        """Рендерит меню логов."""
        log_file: Path = Path("logs/backup.log")
        try:
            all_lines, total_pages = read_log_page(
                log_file, page, C.LOG_LINES_PER_PAGE
            )
            if not all_lines:
                raise FileNotFoundError("Файл пуст или не найден")
            page = max(1, min(page, total_pages))
            lines: List[str] = [f"📋 ЛОГ (стр. {page}/{total_pages})\n", "```"]
            lines.extend([
                line.strip()[:147] + "..." if len(line.strip()) > 150 else line.strip()
                for line in all_lines
            ])
            lines.append("```")
            text: str = "\n".join(lines)[:C.MAX_MSG_LEN]
            kb: InlineKeyboardMarkup = Keyboard.logs(page, total_pages)
        except (OSError, ValueError):
            text = "📋 Лог пуст или файл не найден"
            kb = Keyboard.back("main")
        return text, kb

    async def _render_settings(self, **kwargs) -> Tuple[str, InlineKeyboardMarkup]:
        """Рендерит меню настроек."""
        return "⚙️ <b>НАСТРОЙКИ</b>\nВыберите раздел:", Keyboard.settings()

    async def _render_report_chat(self, **kwargs) -> Tuple[str, InlineKeyboardMarkup]:
        """Показывает отдельный адресат автоматических отчётов."""
        db: DatabaseManager = await get_db()
        chat_id = await db.get_app_state(REPORT_CHAT_STATE_KEY)
        destination = "не задан"
        if chat_id is not None:
            destination = f"<code>{chat_id}</code>"
            try:
                report_chat = await _telegram_api_call(self.bot.get_chat, int(chat_id))
                chat_title = getattr(report_chat, "title", None)
                if chat_title:
                    destination = (
                        f"<b>{html_escape(chat_title)}</b>\n"
                        f"<code>{chat_id}</code>"
                    )
            except Exception as error:
                logger.debug("Не удалось получить название чата отчётов %s: %s", chat_id, error)
        text = (
            "📨 <b>ЧАТ ДЛЯ ОТЧЁТОВ</b>\n"
            f"Текущий адресат: {destination}\n\n"
            "Автоматические отчёты отправляются только сюда. "
            "В личном диалоге остаётся интерфейс управления.\n"
            "Можно вставить числовой ID или ссылку Telegram Web с ID."
        )
        return text, Keyboard.report_chat(int(chat_id) if chat_id is not None else None)
    
    async def _render_admin(self, **kwargs) -> Tuple[str, InlineKeyboardMarkup]:
        """Рендерит админ-панель."""
        return "🛠️ <b>АДМИН-ПАНЕЛЬ</b>\n⚠️ Осторожно!", Keyboard.admin()
    
    async def _render_windows(self, **kwargs) -> Tuple[str, InlineKeyboardMarkup]:
        """Рендерит меню окон работы."""
        db: DatabaseManager = await get_db()
        status: dict = await get_cached_bot_status(db)
        windows = _visible_schedule_windows(status.get('windows', []))
        auto: bool = status.get('auto_enabled', False)
        
        lines: List[str] = ["🕐 ОКНА РАБОТЫ\n"]
        if windows:
            lines.append(f"🤖 Автозапуск: {'✅ Вкл' if auto else '❌ Выкл'}\n")
            lines.append("📋 Окна:")
            lines.extend([f"   • {w['start']} – {w['end']}" for w in windows])
        else:
            lines.append("❌ Окна не заданы")
            lines.append("Добавьте окно, чтобы настроить автозапуск")
        return "\n".join(lines), Keyboard.windows(windows, auto)
    
    async def _render_chats(self, **kwargs) -> Tuple[str, InlineKeyboardMarkup]:
        """Рендерит меню управления чатами."""
        db: DatabaseManager = await get_db()
        status: dict = await get_cached_bot_status(db)
        chat_ids: List[int] = status.get('chat_ids', [])
        chat_stats: Dict[str, dict] = status.get('chat_stats', {})
        chat_names: Dict[str, str] = status.get('chat_names', {})
        chat_summary: Dict[str, dict] = status.get('chat_summary', {})
        
        seen: Set[int] = set()
        chat_ids = [x for x in chat_ids if not (x in seen or seen.add(x))]
        
        if not chat_ids:
            kb: InlineKeyboardMarkup = InlineKeyboardMarkup([[Keyboard._btn("➕ Добавить чат", "add_chat")],
                                       [Keyboard._btn("◀️ Назад", "settings")]])
            return "📁 УПРАВЛЕНИЕ ЧАТАМИ\n\n❌ Нет добавленных чатов", kb
        
        lines: List[str] = ["📁 <b>УПРАВЛЕНИЕ ЧАТАМИ</b>"]
        for cid in chat_ids:
            cid_str: str = str(cid)
            name: str = chat_names.get(cid_str, f"Chat {cid}")
            stats: dict = chat_stats.get(cid_str, {})
            summary: dict = chat_summary.get(cid_str, {})
            
            total: int = stats.get('total', 0)
            uploaded: int = stats.get('uploaded', 0)
            skipped: int = stats.get('skipped', 0)
            errors: int = stats.get('errors', 0)
            total_bytes: int = stats.get('total_bytes', 0)
            uploaded_bytes: int = stats.get('uploaded_bytes', 0)
            
            selected: int = summary.get('selected', 0)
            new_count: int = summary.get('new', 0)
            unloaded: int = summary.get('unloaded', 0)
            compressed: int = summary.get('total_compressed', 0)
            saved_bytes: int = summary.get('saved_bytes', 0)
            
            line: str = f"\n📁 <b>{name}</b>\n📤 {uploaded}/{total}"
            if skipped > 0:
                line += f" ⏭️{skipped}"
            if selected > 0:
                line += f" ☑️{selected}"
            if new_count > 0:
                line += f" 🆕{new_count}"
            if unloaded > 0:
                line += f" ⬜{unloaded}"
            if errors > 0:
                line += f" ❌{errors}"
            line += f"\n💾 {fmt_size(uploaded_bytes)}/{fmt_size(total_bytes)}"
            if compressed > 0:
                line += f" 🗜️{compressed}/{fmt_size(saved_bytes)}"
            lines.append(line)
        
        if is_backup_running():
            scan_progress = await db.get_scan_progress()
            scan_text = _format_scan_progress(scan_progress, chat_names)
            if scan_text:
                lines.append(scan_text)
        
        kb = [[Keyboard._btn(f"📁 {chat_names.get(str(cid), f'Chat {cid}')}", f"chat_manage:{cid}")] 
              for cid in chat_ids]
        if not is_backup_running():
            kb.append([Keyboard._btn("🔄 Обновить кэш", "refresh_all_cache")])
        kb.append([Keyboard._btn("➕ Добавить чат", "add_chat")])
        kb.append([Keyboard._btn("◀️ Назад", "settings")])
        return "\n".join(lines), InlineKeyboardMarkup(kb)
    
    async def _render_chat_manage(self, chat_id: int, **kwargs) -> Tuple[str, InlineKeyboardMarkup]:
        """Рендерит меню управления конкретным чатом."""
        db: DatabaseManager = await get_db()
        status: dict = await get_cached_bot_status(db)
        chat_stats: Dict[str, dict] = status.get('chat_stats', {})
        chat_names: Dict[str, str] = status.get('chat_names', {})
        chat_summary: Dict[str, dict] = status.get('chat_summary', {})
        
        cid_str: str = str(chat_id)
        name: str = chat_names.get(cid_str, f"Chat {chat_id}")
        stats: dict = chat_stats.get(cid_str, {})
        summary: dict = chat_summary.get(cid_str, {})
        
        total: int = stats.get('total', 0)
        uploaded: int = stats.get('uploaded', 0)
        skipped: int = stats.get('skipped', 0)
        errors: int = stats.get('errors', 0)
        total_bytes: int = stats.get('total_bytes', 0)
        uploaded_bytes: int = stats.get('uploaded_bytes', 0)
        
        selected: int = summary.get('selected', 0)
        new_count: int = summary.get('new', 0)
        unloaded: int = summary.get('unloaded', 0)
        total_pending: int = summary.get('pending', 0)
        compressed: int = summary.get('total_compressed', 0)
        saved_bytes: int = summary.get('saved_bytes', 0)
        
        text: str = f"📁 <b>{name}</b>\n\n"
        text += f"✅ Готово: {uploaded} из {total}\n"
        if total_pending > 0:
            text += f"⏳ Осталось загрузить: {total_pending}\n"
        text += f"💾 Загружено: {fmt_size(uploaded_bytes)} из {fmt_size(total_bytes)}\n"
        if skipped > 0:
            text += f"⏭️ Пропущено: {skipped}\n"
        if compressed > 0:
            text += f"🗜️ Сжато: {compressed} | 💾-{fmt_size(saved_bytes)}\n"
        if selected > 0:
            text += f"☑️ Выбрано для загрузки: {selected}\n"
        if new_count > 0:
            text += f"🆕 Новых файлов: {new_count}\n"
        if unloaded > 0:
            text += f"⬜ Не скачано: {unloaded}\n"
        if errors > 0:
            text += f"❌ Ошибок: {errors}\n"
        
        if is_backup_running():
            scan_progress = await db.get_scan_progress()
            chat_scan = scan_progress.get(str(chat_id), {})
            scan_text = _format_scan_progress_single(chat_scan, name)
            if scan_text:
                text += scan_text
        
        kb: List[List[InlineKeyboardButton]] = []
        if total > 0:
            kb.append([Keyboard._btn("📁 Управление файлами", f"files_topics:{chat_id}")])
        if errors > 0:
            kb.append([Keyboard._btn("❌ Сбросить ошибки", f"reset_errors:{chat_id}")])
        if not is_backup_running():
            kb.append([Keyboard._btn("🔄 Обновить кэш", f"refresh_cache:{chat_id}")])
        if not is_backup_running():
            kb.append([Keyboard._btn("❌ Удалить чат", f"remove_chat:{chat_id}")])
        kb.append([Keyboard._btn("◀️ Назад", "chats")])
        return text.rstrip(), InlineKeyboardMarkup(kb)
    
    async def _render_files_topics(self, chat_id: int, page: int = 0, **kwargs) -> Tuple[str, InlineKeyboardMarkup]:
        """Рендерит список тем с файлами."""
        db: DatabaseManager = await get_db()
        status: dict = await get_cached_bot_status(db)
        chat_names: Dict[str, str] = status.get('chat_names', {})
        topics_status: Dict[str, List[dict]] = status.get('topics_status', {})
        
        name: str = chat_names.get(str(chat_id), f"Chat {chat_id}")
        topics_list: List[dict] = topics_status.get(str(chat_id), [])
        
        if not topics_list:
            if is_backup_running():
                kb: InlineKeyboardMarkup = InlineKeyboardMarkup([[Keyboard._btn("◀️ Назад", f"chat_manage:{chat_id}")]])
            else:
                kb: InlineKeyboardMarkup = InlineKeyboardMarkup([[Keyboard._btn("🔄 Обновить кэш", f"refresh_cache:{chat_id}"),
                                                Keyboard._btn("◀️ Назад", f"chat_manage:{chat_id}")]])
            return f"📁 {name}\n\n✅ Нет тем с нескачанными файлами", kb
        
        total_selected: int = sum(t['selected'] for t in topics_list)
        total_pending: int = sum(t['pending'] for t in topics_list)
        
        formatted_topics: List[dict] = []
        for t in topics_list:
            formatted_topics.append({
                'id': str(t['topic_id']),
                'name': t['topic_name'],
                'total': t['total'],
                'selected': t['selected'],
                'is_full': t['is_selected'],
                'is_partial': not t['is_selected'] and t['selected'] > 0
            })
        
        per_page: int = 10
        total_pages: int = (len(formatted_topics) + per_page - 1) // per_page
        current: List[dict] = formatted_topics[page * per_page:(page + 1) * per_page]
        
        lines: List[str] = [
            f"📁 <b>{name}</b>",
            f"📌 Выбрано: {total_selected} файлов",
            f"⏳ Осталось загрузить: {total_pending}",
            ""
        ]
        return "\n".join(lines), Keyboard.topics_with_checkboxes(chat_id, current, page, total_pages)
    
    async def _render_files(self, chat_id: int, topic_id: str, page: int = 0,
                            type_filter: str = 'all', status_filter: str = 'all',
                            sort_by: str = 'date', sort_order: str = 'desc', **kwargs) -> Tuple[str, InlineKeyboardMarkup]:
        """Рендерит список файлов в теме."""
        db: DatabaseManager = await get_db()
        status: dict = await get_cached_bot_status(db)
        chat_names: Dict[str, str] = status.get('chat_names', {})
        
        name: str = chat_names.get(str(chat_id), f"Chat {chat_id}")
        topics: List[dict] = await db.get_topics(chat_id)
        
        tid: int = int(topic_id) if topic_id != "0" else 0
        topic_name: str = "Общая тема"
        is_selected: bool = False
        for t in topics:
            if t['topic_id'] == tid:
                topic_name = t['topic_name']
                is_selected = t['is_selected']
                break
        
        state_key: str = f"{self.uid}_{chat_id}_{topic_id}"
        await _bot_state.set_files_state(state_key, {
            'page': page, 'type_filter': type_filter, 'status_filter': status_filter,
            'sort_by': sort_by, 'sort_order': sort_order
        })
        
        files: List[dict] = await db.get_files(chat_id, tid)
        if not files:
            kb: InlineKeyboardMarkup = InlineKeyboardMarkup([[Keyboard._btn("◀️ Назад", f"files_topics:{chat_id}")]])
            return f"📁 {name}\n📂 {topic_name}\n📭 В теме нет файлов", kb
        
        filtered: List[dict] = files
        if type_filter != 'all':
            filtered = [f for f in filtered if f.get('file_type', f.get('type')) == type_filter]
        if status_filter == 'uploaded':
            filtered = [f for f in filtered if f['state'] == STATE_UPLOADED]
        elif status_filter == 'unuploaded':
            filtered = [f for f in filtered if f['state'] in (STATE_UNLOADED, STATE_NEW, STATE_ERROR)]
        elif status_filter == 'new':
            filtered = [f for f in filtered if f['state'] == STATE_NEW]
        elif status_filter == 'skipped':
            filtered = [f for f in filtered if f['state'] == STATE_SKIPPED]
        elif status_filter == 'error':
            filtered = [f for f in filtered if f['state'] == STATE_ERROR]
        
        reverse: bool = sort_order == 'desc'
        if sort_by == 'date':
            filtered.sort(key=lambda x: x.get('timestamp', 0), reverse=reverse)
        elif sort_by == 'name':
            filtered.sort(key=lambda x: x.get('filename', '').lower(), reverse=reverse)
        elif sort_by == 'size':
            filtered.sort(key=lambda x: x.get('size', 0), reverse=reverse)
        
        uploaded_count: int = sum(1 for f in files if f['state'] == STATE_UPLOADED)
        new_count: int = sum(1 for f in files if f['state'] == STATE_NEW)
        unloaded_count: int = sum(1 for f in files if f['state'] == STATE_UNLOADED)
        error_count: int = sum(1 for f in files if f['state'] == STATE_ERROR)
        
        selected_ids: Set[int] = {f['message_id'] for f in files if f['state'] == STATE_SELECTED}
        total_pages: int = (len(filtered) + C.ITEMS_PER_PAGE - 1) // C.ITEMS_PER_PAGE
        
        lines: List[str] = [
            f"📁 {name}", f"📂 {topic_name}",
            f"📊 Всего: {len(files)} | ✅ Всего: {uploaded_count}",
            f"⬜ Не скачано: {unloaded_count} | 🆕 Новых: {new_count}",
        ]
        if error_count > 0:
            lines.append(f"❌ Ошибок: {error_count}")
        lines.append(f"🔍 Тип: {TYPE_NAMES.get(type_filter, type_filter)} | Статус: {STATUS_NAMES.get(status_filter, status_filter)}")
        lines.append("")
        
        return "\n".join(lines), Keyboard.files_with_filters(
            chat_id, topic_id, filtered, selected_ids,
            page, total_pages, type_filter, status_filter, sort_by, sort_order
        )


async def _show_files_with_state(uid: int, bot: Any, chat_id: int, topic_id: str, page: int,
                                  type_filter: str, status_filter: str, edit_id: int) -> None:
    """Показывает файлы с сохранённым состоянием."""
    state: dict = await _bot_state.get_files_state(f"{uid}_{chat_id}_{topic_id}")
    sort_by: str = state.get('sort_by', 'date')
    sort_order: str = state.get('sort_order', 'desc')
    await show_files(uid, bot, chat_id, topic_id, page, type_filter, status_filter, sort_by, sort_order, edit_id)


async def show_main(uid: int, bot: Any, edit_id: Optional[int] = None) -> None:
    """Показывает главное меню."""
    await MenuRenderer(bot, uid).render('main', edit_id)


async def show_stats(uid: int, bot: Any, edit_id: Optional[int] = None) -> None:
    """Показывает статистику."""
    await MenuRenderer(bot, uid).render('stats', edit_id)


async def show_queue(uid: int, bot: Any, edit_id: Optional[int] = None) -> None:
    """Показывает очередь."""
    await MenuRenderer(bot, uid).render('queue', edit_id)


async def show_errors(uid: int, bot: Any, edit_id: Optional[int] = None) -> None:
    """Показывает ошибки."""
    await MenuRenderer(bot, uid).render('errors', edit_id)


async def show_logs(uid: int, bot: Any, page: int = 1, edit_id: Optional[int] = None) -> None:
    """Показывает логи."""
    renderer: MenuRenderer = MenuRenderer(bot, uid)
    text, kb = await renderer._render_logs(page=page)
    msg_id: Optional[int] = await safe_edit_or_send(bot, uid, edit_id, text, kb, parse_mode='Markdown', is_user_action=True)
    if msg_id:
        await _bot_state.set_menu(uid, 'logs')


async def show_settings(uid: int, bot: Any, edit_id: Optional[int] = None) -> None:
    """Показывает настройки."""
    await MenuRenderer(bot, uid).render('settings', edit_id)


async def show_report_chat(uid: int, bot: Any, edit_id: Optional[int] = None) -> None:
    """Показывает настройки адресата отчётов."""
    await MenuRenderer(bot, uid).render('report_chat', edit_id)


async def show_admin(uid: int, bot: Any, edit_id: Optional[int] = None) -> None:
    """Показывает админ-панель."""
    await MenuRenderer(bot, uid).render('admin', edit_id)


async def show_windows(uid: int, bot: Any, edit_id: Optional[int] = None) -> None:
    """Показывает окна работы."""
    await MenuRenderer(bot, uid).render('windows', edit_id)


async def show_chats(uid: int, bot: Any, edit_id: Optional[int] = None) -> None:
    """Показывает управление чатами."""
    await MenuRenderer(bot, uid).render('chats', edit_id)


async def show_chat_manage(uid: int, bot: Any, chat_id: int, edit_id: Optional[int] = None) -> None:
    """Показывает управление конкретным чатом."""
    await MenuRenderer(bot, uid).render('chat_manage', edit_id, chat_id=chat_id)


async def show_files_topics(uid: int, bot: Any, chat_id: int, edit_id: Optional[int] = None, page: int = 0) -> None:
    """Показывает темы с файлами."""
    state_key: str = f"files_topics_{uid}_{chat_id}"
    await _bot_state.set_files_state(state_key, {'page': page})
    await MenuRenderer(bot, uid).render('files_topics', edit_id, chat_id=chat_id, page=page)


async def show_files(uid: int, bot: Any, chat_id: int, topic_id: str, page: int = 0,
                     type_filter: str = 'all', status_filter: str = 'all',
                     sort_by: str = 'date', sort_order: str = 'desc', edit_id: Optional[int] = None) -> None:
    """Показывает файлы в теме."""
    await MenuRenderer(bot, uid).render('files', edit_id,
                                        chat_id=chat_id, topic_id=topic_id, page=page,
                                        type_filter=type_filter, status_filter=status_filter,
                                        sort_by=sort_by, sort_order=sort_order)


async def handle_backup_start(uid: int, bot: Any, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Запускает процесс бэкапа через общий прикладной сервис."""
    global _launched_this_window, _launched_identity, _manual_stop_suppressed
    service = await get_application_service()
    result = await service.start_backup([sys.executable, str(MAIN_SCRIPT)], PROJECT_DIR)
    if not result.ok:
        message = "⚠️ Бэкап уже запущен" if result.code == "running" else "❌ Не удалось запустить бэкап"
        await send_temp_message(bot, uid, message)
        return
    _launched_identity = None  # ручной процесс не должен останавливаться планировщиком
    _manual_stop_suppressed = False
    _schedule_exit_time.clear()
    _launched_this_window = True  # не перезапускать вручную запущенный бэкап в этом окне
    await asyncio.sleep(2)
    invalidate_bot_status_cache()
    await send_temp_message(bot, uid, "🚀 Запущен процесс бэкапа")
    await show_main(uid, bot, edit_id)


async def handle_backup_stop(uid: int, bot: Any, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Останавливает бэкап через общий сервис."""
    global _launched_identity, _manual_stop_suppressed
    try:
        service = await get_application_service()
        result = await service.request_stop_backup(PID_FILE, MAIN_SCRIPT)
        if not result.ok:
            await send_temp_message(bot, uid, "⚠️ Не найден принадлежащий этому проекту процесс main.py")
            return
        _manual_stop_suppressed = True
        _launched_identity = None
        await send_temp_message(bot, uid, "🛑 Отправлен сигнал остановки")
        _bot_state.create_background_task(
            _wait_for_shutdown(uid, bot, edit_id),
            name=f"backup-shutdown-{uid}",
        )
    except Exception as error:
        await send_temp_message(bot, uid, f"❌ Ошибка: {error}")

async def _wait_for_shutdown(uid: int, bot: Any, edit_id: Optional[int] = None) -> None:
    """Ожидает завершения процесса бэкапа."""
    for _ in range(30):
        await asyncio.sleep(1)
        if not is_backup_running():
            invalidate_bot_status_cache()
            await show_main(uid, bot, edit_id)
            return
    await send_temp_message(bot, uid, "⚠️ Процесс не завершился за 30 секунд")


async def handle_force_kill(uid: int, bot: Any, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Принудительно завершает процесс."""
    if not is_backup_running():
        await send_temp_message(bot, uid, "⚠️ Процесс main.py не запущен")
        return
    kb: InlineKeyboardMarkup = InlineKeyboardMarkup([
        [Keyboard._btn("✅ ДА, ЗАВЕРШИТЬ", "force_kill_confirm")],
        [Keyboard._btn("❌ НЕТ, НАЗАД", "admin")]
    ])
    await safe_edit_or_send(bot, uid, edit_id, "⚠️ ПРИНУДИТЕЛЬНОЕ ЗАВЕРШЕНИЕ\n\nЭто может привести к потере данных!\nПродолжить?", kb, is_user_action=True)


async def handle_force_kill_confirm(uid: int, bot: Any, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Подтверждает безопасное принудительное завершение проверенного main.py."""
    global _launched_identity, _manual_stop_suppressed
    service = await get_application_service()
    requested = await service.request_stop_backup(PID_FILE, MAIN_SCRIPT)
    if not requested.ok:
        await send_temp_message(bot, uid, "⚠️ Процесс main.py уже завершён или не принадлежит проекту")
        await show_main(uid, bot, edit_id)
        return

    _manual_stop_suppressed = True
    _launched_identity = None
    await send_temp_message(bot, uid, "🛑 Отправлен SIGTERM, ожидаю завершения")
    result = await service.finish_force_stop(PID_FILE, MAIN_SCRIPT, requested.value)
    if result.code == "killed":
        await send_temp_message(bot, uid, "💀 SIGKILL отправлен проверенному процессу")
    else:
        await send_temp_message(bot, uid, "✅ Процесс завершён штатно")
    invalidate_bot_status_cache()
    await show_main(uid, bot, edit_id)

async def handle_clear_queue(uid: int, bot: Any, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Запрашивает подтверждение перед очисткой всей очереди."""
    kb = InlineKeyboardMarkup([
        [Keyboard._btn("✅ ДА, ОЧИСТИТЬ", "clear_queue_confirm")],
        [Keyboard._btn("❌ НЕТ, НАЗАД", "admin")],
    ])
    await safe_edit_or_send(
        bot, uid, edit_id,
        "⚠️ Очистить всю очередь?\n\nБудут удалены все записи задач и данные об их обработке. Продолжить?",
        kb, is_user_action=True
    )


async def handle_clear_queue_confirm(uid: int, bot: Any, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Очищает очередь только после явного подтверждения."""
    service = await get_application_service()
    result = await service.clear_queue()
    if not result.ok:
        message = "⚠️ Сначала остановите backup" if result.code == "running" else "⚠️ Процесс запускается. Очистка отменена"
        await send_temp_message(bot, uid, message)
        return
    invalidate_bot_status_cache()
    await safe_edit_or_send(bot, uid, edit_id, "✅ Очередь очищена", Keyboard.back("admin"), is_user_action=True)

async def handle_cleanup_temp(uid: int, bot: Any, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Очищает временные файлы с защитой путей активной очереди."""
    service = await get_application_service()
    result = await service.cleanup_temporary_files()
    if not result.ok:
        message = "⚠️ Очистка доступна только при остановленном backup/scan" if result.code in {"busy", "running"} else "⚠️ Не удалось проверить очередь; очистка отменена"
        await send_temp_message(bot, uid, message)
        return
    await safe_edit_or_send(
        bot, uid, edit_id,
        f"🧹 Удалено {result.value} временных файлов",
        Keyboard.back("admin"), is_user_action=True
    )

async def handle_errors_clear(uid: int, bot: Any, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Очищает ошибки только при остановленном backup/scan."""
    service = await get_application_service()
    result = await service.clear_errors()
    if not result.ok:
        message = "⚠️ Сначала остановите backup или текущее сканирование" if result.code == "running" else "⚠️ Процесс запускается. Очистка отменена"
        await send_temp_message(bot, uid, message)
        return
    invalidate_bot_status_cache()
    await send_temp_message(bot, uid, "✅ Ошибки очищены")
    await show_stats(uid, bot, edit_id)

async def handle_refresh_cache(uid: int, bot: Any, chat_id: int, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Обновляет кэш чата через общий сервис."""
    service = await get_application_service()
    result = await service.start_full_scan(
        [sys.executable, str(MAIN_SCRIPT)], PROJECT_DIR, chat_id
    )
    if not result.ok:
        message = "⚠️ Сначала остановите backup или текущее сканирование" if result.code == "running" else "❌ Не удалось подготовить сканирование: ошибка базы данных"
        await send_temp_message(bot, uid, message)
        return
    await asyncio.sleep(1)
    await show_chat_manage(uid, bot, chat_id, edit_id)


async def handle_refresh_all_cache(uid: int, bot: Any, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Обновляет кэш всех чатов через общий сервис."""
    service = await get_application_service()
    result = await service.start_full_scan(
        [sys.executable, str(MAIN_SCRIPT)], PROJECT_DIR
    )
    if not result.ok:
        message = "⚠️ Сначала остановите backup или текущее сканирование" if result.code == "running" else "❌ Не удалось подготовить сканирование: ошибка базы данных"
        await send_temp_message(bot, uid, message)
        return
    await asyncio.sleep(1)
    await show_chats(uid, bot, edit_id)

async def handle_remove_chat(uid: int, bot: Any, chat_id: int, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Запрашивает подтверждение перед удалением чата и его данных."""
    kb = InlineKeyboardMarkup([
        [Keyboard._btn("✅ ДА, УДАЛИТЬ", f"remove_chat_confirm:{chat_id}")],
        [Keyboard._btn("❌ НЕТ, НАЗАД", f"chat_manage:{chat_id}")],
    ])
    await safe_edit_or_send(
        bot, uid, edit_id,
        f"⚠️ Удалить чат {chat_id} полностью?\n\nИстория, очередь и статистика этого чата будут удалены. Файлы на Яндекс.Диске и в папке загрузок останутся.",
        kb, is_user_action=True
    )


async def handle_remove_chat_confirm(uid: int, bot: Any, chat_id: int, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Удаляет чат только после явного подтверждения."""
    service = await get_application_service()
    result = await service.delete_chat(chat_id)
    if not result.ok:
        message = "⚠️ Сначала остановите backup" if result.code == "running" else "⚠️ Процесс запускается. Удаление отменено"
        await send_temp_message(bot, uid, message)
        return
    invalidate_bot_status_cache()
    await send_temp_message(bot, uid, "✅ Чат полностью удалён")
    await show_chats(uid, bot, edit_id)

async def handle_reset_errors(uid: int, bot: Any, chat_id: int, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Сбрасывает ошибки чата только при остановленном backup/scan."""
    service = await get_application_service()
    result = await service.reset_chat_errors(chat_id)
    if not result.ok:
        message = "⚠️ Сначала остановите backup или текущее сканирование" if result.code == "running" else "⚠️ Процесс запускается. Сброс отменён"
        await send_temp_message(bot, uid, message)
        return
    count = result.value
    invalidate_bot_status_cache()
    if count > 0:
        await send_temp_message(bot, uid, f"✅ Сброшено {count} ошибок")
    else:
        await send_temp_message(bot, uid, "✅ Нет ошибок для сброса")
    await show_chat_manage(uid, bot, chat_id, edit_id)


async def handle_reset_all_stats(uid: int, bot: Any, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Сбрасывает всю статистику."""
    if is_backup_running():
        await send_temp_message(bot, uid, "⚠️ Сначала остановите backup")
        return
    kb: InlineKeyboardMarkup = InlineKeyboardMarkup([
        [Keyboard._btn("✅ ДА, СБРОСИТЬ", "reset_all_stats_confirm")],
        [Keyboard._btn("❌ НЕТ, НАЗАД", "admin")]
    ])
    await safe_edit_or_send(bot, uid, edit_id, 
        "⚠️ СБРОС ВСЕЙ СТАТИСТИКИ\n\nБудут удалены:\n• Все чаты из списка\n• Вся история операций\n• Статистика сжатия и загрузки\n• Кэш файлов\n\nПродолжить?", kb, is_user_action=True)


async def handle_reset_all_stats_confirm(uid: int, bot: Any, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Подтверждает сброс статистики через общий прикладной сервис."""
    service = await get_application_service()
    result = await service.reset_all_stats()
    if not result.ok:
        message = "⚠️ Процесс запущен. Сброс отменён" if result.code == "running" else "⚠️ Процесс запускается. Сброс отменён"
        await send_temp_message(bot, uid, message)
        return
    invalidate_bot_status_cache()
    await send_temp_message(bot, uid, "✅ Вся статистика сброшена")
    await show_main(uid, bot, edit_id)

async def handle_topic_select(uid: int, bot: Any, chat_id: int, topic_id: Optional[str] = None, action: str = 'toggle',
                              edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Выбирает/снимает выбор с темы."""
    db: DatabaseManager = await get_db()
    state_key: str = f"files_topics_{uid}_{chat_id}"
    state: dict = await _bot_state.get_files_state(state_key)
    current_page: int = state.get('page', 0)
    
    if topic_id:
        tid: int = int(topic_id) if topic_id != "0" else 0
        if action == 'select':
            await db.select_topic(chat_id, tid)
            msg: str = "✅ Тема выбрана"
        elif action == 'deselect':
            await db.deselect_topic(chat_id, tid)
            msg = "⬜ Выбор снят"
        else:
            if await db.is_topic_selected(chat_id, tid):
                await db.deselect_topic(chat_id, tid)
                msg = "⬜ Выбор снят"
            else:
                await db.select_topic(chat_id, tid)
                msg = "✅ Тема выбрана"
        if callback:
            await safe_callback_answer(callback, msg, show_alert=False)
    else:
        await db.set_all_topics_selected(chat_id, selected=(action == 'select'))
        msg = "✅ Выбраны все темы" if action == 'select' else "⬜ Выбор снят со всех тем"
        if callback:
            await safe_callback_answer(callback, msg, show_alert=False)
    
    invalidate_bot_status_cache()
    await show_files_topics(uid, bot, chat_id, edit_id, page=current_page)


async def handle_topic_menu(uid: int, bot: Any, chat_id: int, topic_id: str, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Показывает меню темы."""
    db: DatabaseManager = await get_db()
    status: dict = await get_cached_bot_status(db)
    chat_names: Dict[str, str] = status.get('chat_names', {})
    topics_status: Dict[str, List[dict]] = status.get('topics_status', {})
    
    name: str = chat_names.get(str(chat_id), f"Chat {chat_id}")
    topics_list: List[dict] = topics_status.get(str(chat_id), [])
    
    topic_name: str = "Тема"
    is_selected: bool = False
    tid_int: int = int(topic_id)
    
    for t in topics_list:
        if t['topic_id'] == tid_int:
            topic_name = t['topic_name']
            is_selected = t['is_selected']
            break
    
    if topic_name == "Тема":
        topics_from_db = await db.get_topics(chat_id)
        for t in topics_from_db:
            if t['topic_id'] == tid_int:
                topic_name = t['topic_name']
                is_selected = t['is_selected']
                break
    
    kb: InlineKeyboardMarkup = InlineKeyboardMarkup([
        [Keyboard._btn("📂 Открыть файлы", f"files:{chat_id}:{topic_id}")],
        [Keyboard._btn("➕ Добавить всё" if not is_selected else "✅ Уже выбрана",
                       f"topic_select_all:{chat_id}:{topic_id}" if not is_selected else "noop")],
        [Keyboard._btn("⬜ Снять выбор" if is_selected else "❌ Не выбрана",
                       f"topic_select_none:{chat_id}:{topic_id}" if is_selected else "noop")],
        [Keyboard._btn("◀️ Назад", f"files_topics:{chat_id}")]
    ])
    await safe_edit_or_send(bot, uid, edit_id, f"📁 {name} / {topic_name}\n\nВыберите действие:", kb, is_user_action=True)


async def handle_files_select(uid: int, bot: Any, chat_id: int, topic_id: str, select_type: str,
                              type_filter: str, status_filter: str, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Выбирает файлы по критерию."""
    db: DatabaseManager = await get_db()
    tid: int = int(topic_id) if topic_id != "0" else 0
    state: dict = await _bot_state.get_files_state(f"{uid}_{chat_id}_{topic_id}")
    current_page: int = state.get('page', 0)
    sort_by: str = state.get('sort_by', 'date')
    sort_order: str = state.get('sort_order', 'desc')
    
    if select_type == 'all':
        count = await db.select_all_files(chat_id, tid)
        msg = f"✅ Выбрано {count} файлов"
    elif select_type == 'none':
        count = await db.deselect_all_files(chat_id, tid)
        msg = f"⬜ Выбор снят ({count} файлов)"
    elif select_type == 'unuploaded':
        count = await db.select_unuploaded_files(chat_id, tid)
        msg = f"✅ Выбрано {count} нескачанных файлов"
    elif select_type == 'new':
        count = await db.select_new_files(chat_id, tid)
        msg = f"🆕 Выбрано {count} новых файлов"
    else:
        return
    
    invalidate_bot_status_cache()
    await send_temp_message(bot, uid, msg)
    await show_files(uid, bot, chat_id, topic_id, current_page, type_filter, status_filter, sort_by, sort_order, edit_id)


async def handle_files_compact(uid: int, bot: Any, action: str, chat_id: int, topic_id: str,
                              value: Optional[str] = None, extra: Optional[str] = None,
                              edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Обрабатывает короткие callbacks, восстанавливая текущие фильтры из состояния."""
    state = await _bot_state.get_files_state(f"{uid}_{chat_id}_{topic_id}")
    type_filter = state.get('type_filter', 'all')
    status_filter = state.get('status_filter', 'all')
    sort_by = state.get('sort_by', 'date')
    sort_order = state.get('sort_order', 'desc')
    page = state.get('page', 0)
    if action == 'type':
        await show_files(uid, bot, chat_id, topic_id, 0, value or 'all', status_filter, sort_by, sort_order, edit_id)
    elif action == 'status':
        await show_files(uid, bot, chat_id, topic_id, 0, type_filter, value or 'all', sort_by, sort_order, edit_id)
    elif action == 'sort':
        await show_files(uid, bot, chat_id, topic_id, 0, type_filter, status_filter, value or 'date', extra or 'desc', edit_id)
    elif action == 'page':
        await show_files(uid, bot, chat_id, topic_id, int(value or 0), type_filter, status_filter, sort_by, sort_order, edit_id)
    elif action in ('select_all', 'select_none', 'select_new', 'select_unuploaded'):
        select_type = {'select_all': 'all', 'select_none': 'none', 'select_new': 'new', 'select_unuploaded': 'unuploaded'}[action]
        await handle_files_select(uid, bot, chat_id, topic_id, select_type, type_filter, status_filter, edit_id, callback)
    elif action == 'reset_errors':
        await handle_files_reset_errors(uid, bot, chat_id, topic_id, type_filter, status_filter, edit_id, callback)
async def handle_file_toggle_compact(uid: int, bot: Any, chat_id: int, topic_id: str,
                                     file_id: int, edit_id: Optional[int] = None,
                                     callback: Optional[Any] = None) -> None:
    """Восстанавливает фильтры из состояния для короткого callback."""
    state = await _bot_state.get_files_state(f"{uid}_{chat_id}_{topic_id}")
    await handle_file_toggle(
        uid, bot, chat_id, topic_id, file_id,
        state.get('type_filter', 'all'), state.get('status_filter', 'all'),
        state.get('page', 0), edit_id, callback
    )
async def handle_file_toggle(uid: int, bot: Any, chat_id: int, topic_id: str, file_id: int,
                             type_filter: str, status_filter: str, page: int, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Переключает выбор файла; загруженные и пропущенные можно поставить на повтор."""
    db: DatabaseManager = await get_db()
    tid: int = int(topic_id) if topic_id != "0" else 0
    await db.toggle_file_selected(chat_id, tid, file_id)
    invalidate_bot_status_cache()
    state: dict = await _bot_state.get_files_state(f"{uid}_{chat_id}_{topic_id}")
    sort_by: str = state.get('sort_by', 'date')
    sort_order: str = state.get('sort_order', 'desc')
    await show_files(uid, bot, chat_id, topic_id, page, type_filter, status_filter, sort_by, sort_order, edit_id)


async def handle_files_save(uid: int, bot: Any, chat_id: int, topic_id: str, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Сохраняет выбор файлов."""
    await send_temp_message(bot, uid, "✅ Выбор сохранён")
    invalidate_bot_status_cache()
    await show_files_topics(uid, bot, chat_id, edit_id, page=0)


async def handle_files_reset_errors(uid: int, bot: Any, chat_id: int, topic_id: str,
                                    type_filter: str, status_filter: str, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Сбрасывает ошибки файлов."""
    tid: int = int(topic_id) if topic_id != "0" else 0
    state: dict = await _bot_state.get_files_state(f"{uid}_{chat_id}_{topic_id}")
    current_page: int = state.get('page', 0)
    sort_by: str = state.get('sort_by', 'date')
    sort_order: str = state.get('sort_order', 'desc')
    service = await get_application_service()
    result = await service.reset_topic_errors(chat_id, tid)
    if not result.ok:
        message = "⚠️ Сначала остановите backup или текущее сканирование" if result.code == "running" else "⚠️ Процесс запускается. Сброс отменён"
        await send_temp_message(bot, uid, message)
        return
    count = result.value
    invalidate_bot_status_cache()
    await send_temp_message(bot, uid, f"✅ Сброшено {count} ошибок")
    await show_files(uid, bot, chat_id, topic_id, current_page, type_filter, status_filter, sort_by, sort_order, edit_id)


async def handle_set_report_chat(uid: int, bot: Any, context: ContextTypes.DEFAULT_TYPE, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Начинает ввод адресата автоматических отчётов."""
    context.user_data['state'] = 'set_report_chat'
    context.user_data['current_edit_id'] = edit_id
    await safe_edit_or_send(
        bot, uid, edit_id,
        "📨 <b>ЧАТ ДЛЯ ОТЧЁТОВ</b>\n"
        "Отправьте числовой ID или ссылку Telegram Web вида "
        "https://web.telegram.org/a/#-1001234567890.\n"
        "Для группы выполните /setreportchat в ней. Для канала отправьте "
        "/setreportchat боту в личку и опубликуйте выданную команду в канале.",
        Keyboard.back("report_chat"), is_user_action=True
    )


async def handle_report_chat_input(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Сохраняет ID отдельного чата отчётов."""
    uid = update.effective_user.id
    text = update.effective_message.text.strip()
    try:
        await _telegram_api_call(update.effective_message.delete)
    except Exception:
        pass
    chat_id = parse_report_chat_input(text)
    if chat_id is None:
        context.user_data.pop('state', None)
        await send_temp_message(
            context.bot, uid,
            "❌ Не удалось извлечь ID. Для ссылки t.me/+... отправьте /setreportchat в нужной группе."
        )
        await show_report_chat(uid, context.bot, context.user_data.get('current_edit_id'))
        return
    try:
        await context.bot.send_message(
            chat_id=chat_id,
            text=(
                "✅ Проверка связи: этот чат выбран для автоматических отчётов. "
                "Уведомления о сканировании, завершении очереди и ошибках будут приходить сюда."
            ),
        )
    except Exception:
        logger.exception("Failed to verify Telegram report chat %s", chat_id)
        context.user_data.pop('state', None)
        await send_temp_message(
            context.bot, uid,
            "❌ Не удалось отправить проверочное сообщение. Чат не сохранён. "
            "Проверьте, что бот добавлен в чат и имеет право отправлять сообщения."
        )
        await show_report_chat(uid, context.bot, context.user_data.get('current_edit_id'))
        return

    db: DatabaseManager = await get_db()
    await db.set_app_state(REPORT_CHAT_STATE_KEY, chat_id)
    context.user_data.pop('state', None)
    await send_temp_message(context.bot, uid, f"✅ Чат для отчётов установлен: {chat_id}")
    await show_report_chat(uid, context.bot, context.user_data.get('current_edit_id'))


async def handle_clear_report_chat(uid: int, bot: Any, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Отключает автоматические отчёты."""
    db: DatabaseManager = await get_db()
    await db.set_app_state(REPORT_CHAT_STATE_KEY, None)
    await send_temp_message(bot, uid, "✅ Автоматические отчёты отключены")
    await show_report_chat(uid, bot, edit_id)


async def handle_add_chat(uid: int, bot: Any, context: ContextTypes.DEFAULT_TYPE, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Начинает добавление чата."""
    context.user_data['state'] = 'add_chat'
    context.user_data['current_edit_id'] = edit_id
    await safe_edit_or_send(bot, uid, edit_id, "➕ <b>ДОБАВЛЕНИЕ ЧАТА</b>\nОтправьте ID чата или публичную ссылку https://t.me/username:", Keyboard.back("chats"), is_user_action=True)


def _visible_schedule_windows(value: Any) -> List[Dict[str, Any]]:
    """Возвращает корректно отображаемые окна с исходными индексами в настройке."""
    if not isinstance(value, list):
        return []
    visible: List[Dict[str, Any]] = []
    for index, window in enumerate(value):
        if not isinstance(window, dict):
            continue
        start = window.get('start')
        end = window.get('end')
        if isinstance(start, str) and isinstance(end, str):
            visible.append({'index': index, 'start': start, 'end': end})
    return visible


def _parse_window_time_input(value: str) -> Optional[str]:
    """Принимает время в формате 9, 9:30 или 9.30."""
    match = re.fullmatch(r"([0-9]{1,2})(?:(:|[.])([0-9]{2}))?", value.strip())
    if match is None:
        return None
    hour = int(match.group(1))
    minute = int(match.group(3) or 0)
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        return None
    return f"{hour:02d}:{minute:02d}"


async def handle_add_chat_input(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Проверяет членство Telegram-аккаунта и добавляет чат."""
    uid: int = update.effective_user.id
    if uid not in ALLOWED_USERS:
        return
    text: str = update.message.text.strip()
    try:
        await _telegram_api_call(update.message.delete)
    except Exception:
        pass

    service = await get_application_service()
    result = await service.resolve_and_add_chat(text)
    if not result.ok:
        messages = {
            "invalid_input": "❌ Введите ID чата или публичную ссылку https://t.me/username. Пригласительные ссылки не поддерживаются",
            "running": "⚠️ Сначала дождитесь завершения backup или сканирования",
            "busy": "⚠️ Процесс запускается. Добавление чата отменено",
            "credentials_missing": "❌ Не настроены API_ID/API_HASH Telegram",
            "session_missing": "❌ Не найдена существующая пользовательская Telegram-сессия",
            "not_member": "❌ Аккаунт Telegram не состоит в этом чате",
            "telegram_or_database_error": "❌ Не удалось проверить чат или сохранить его",
            "telegram_timeout": "⏱️ Telegram не ответил за 35 секунд. Попробуйте ещё раз позже",
        }
        await send_temp_message(bot=context.bot, uid=uid, text=messages.get(result.code, "❌ Не удалось добавить чат"))
        await show_chats(uid, context.bot, context.user_data.get('current_edit_id'))
        return

    chat_id = int(result.value)
    if chat_id > 0:
        await send_temp_message(context.bot, uid, "⚠️ ID чата обычно начинается с -100", 4)
    invalidate_bot_status_cache()
    context.user_data.pop('state', None)
    await send_temp_message(context.bot, uid, f"✅ Чат {chat_id} добавлен")
    await show_chats(uid, context.bot, context.user_data.get('current_edit_id'))


async def handle_add_window(uid: int, bot: Any, context: ContextTypes.DEFAULT_TYPE, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Начинает добавление окна работы."""
    context.user_data['state'] = 'add_window'
    context.user_data['current_edit_id'] = edit_id
    await safe_edit_or_send(bot, uid, edit_id, "➕ <b>ДОБАВЛЕНИЕ ОКНА</b>\nОтправьте время начала (9, 9:30, 9.30):", Keyboard.back("windows"), is_user_action=True)


async def handle_add_window_input(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Обрабатывает ввод начала окна."""
    uid: int = update.effective_user.id
    if uid not in ALLOWED_USERS:
        return
    text: str = update.message.text.strip()
    try:
        await _telegram_api_call(update.message.delete)
    except Exception:
        pass
    start = _parse_window_time_input(text)
    if start is None:
        await send_temp_message(context.bot, uid, "❌ Неверный формат времени. Используйте 9, 9:30 или 9.30")
        await show_windows(uid, context.bot, context.user_data.get('current_edit_id'))
        return
    context.user_data['window_start'] = start
    context.user_data['state'] = 'add_window_end'
    await send_temp_message(context.bot, uid, f"✅ Начало: {start}\nТеперь введите конец")
    await safe_edit_or_send(context.bot, uid, context.user_data.get('current_edit_id'),
                            "➕ <b>ДОБАВЛЕНИЕ ОКНА</b>\nВведите время окончания:", Keyboard.back("windows"), is_user_action=True)


async def handle_add_window_end(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Обрабатывает ввод конца окна."""
    uid: int = update.effective_user.id
    if uid not in ALLOWED_USERS:
        return
    text: str = update.message.text.strip()
    try:
        await _telegram_api_call(update.message.delete)
    except Exception:
        pass
    end = _parse_window_time_input(text)
    if end is None:
        await send_temp_message(context.bot, uid, "❌ Неверный формат времени. Используйте 9, 9:30 или 9.30")
        await show_windows(uid, context.bot, context.user_data.get('current_edit_id'))
        return
    start: Optional[str] = context.user_data.get('window_start')
    if not start:
        await send_temp_message(context.bot, uid, "❌ Ошибка: не найдено время начала")
        await show_windows(uid, context.bot, context.user_data.get('current_edit_id'))
        return
    db: DatabaseManager = await get_db()
    success: bool = await db.add_window(start, end)
    invalidate_bot_status_cache()
    await send_temp_message(context.bot, uid, f"{'✅' if success else '❌'} Окно {start}–{end}")
    context.user_data.pop('state', None)
    context.user_data.pop('window_start', None)
    await show_windows(uid, context.bot, context.user_data.get('current_edit_id'))


async def handle_remove_window(uid: int, bot: Any, context: ContextTypes.DEFAULT_TYPE, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Показывает список окон для удаления."""
    db: DatabaseManager = await get_db()
    status: dict = await get_cached_bot_status(db)
    windows = _visible_schedule_windows(status.get('windows', []))
    if not windows:
        await send_temp_message(bot, uid, "❌ Нет окон для удаления")
        return
    kb: List[List[InlineKeyboardButton]] = [
        [Keyboard._btn(f"❌ {w['start']} – {w['end']}", f"remove_window_idx:{w['index']}")]
        for w in windows
    ]
    kb.append([Keyboard._btn("◀️ Назад", "windows")])
    await safe_edit_or_send(bot, uid, edit_id, "🕐 ВЫБЕРИТЕ ОКНО ДЛЯ УДАЛЕНИЯ\n", InlineKeyboardMarkup(kb), is_user_action=True)


async def handle_remove_window_idx(uid: int, bot: Any, idx: int, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Удаляет окно по индексу."""
    db: DatabaseManager = await get_db()
    await db.remove_window(idx)
    invalidate_bot_status_cache()
    await send_temp_message(bot, uid, "✅ Окно удалено")
    await show_windows(uid, bot, edit_id)


async def handle_clear_windows(uid: int, bot: Any, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Очищает все окна."""
    db: DatabaseManager = await get_db()
    await db.clear_windows()
    invalidate_bot_status_cache()
    await send_temp_message(bot, uid, "🗑️ Все окна очищены")
    await show_windows(uid, bot, edit_id)


async def handle_toggle_auto(uid: int, bot: Any, edit_id: Optional[int] = None, callback: Optional[Any] = None) -> None:
    """Переключает автозапуск."""
    db: DatabaseManager = await get_db()
    status: dict = await get_cached_bot_status(db)
    windows = _visible_schedule_windows(status.get('windows', []))
    if not windows:
        await send_temp_message(bot, uid, "⚠️ Сначала добавьте окна работы")
        await show_windows(uid, bot, edit_id)
        return
    current: bool = status.get('auto_enabled', False)
    await db.set_auto_enabled(not current)
    invalidate_bot_status_cache()
    await send_temp_message(bot, uid, f"🔄 Автозапуск: {'включён' if not current else 'выключён'}")
    await show_windows(uid, bot, edit_id)


class CallbackRouter:
    """Роутер callback-запросов."""
    
    def __init__(self) -> None:
        """Инициализирует роутер."""
        self.routes: Dict[str, Callable] = {}
        self._register()
    
    def _register(self) -> None:
        """Регистрирует обработчики."""
        async def noop(*args: Any) -> None:
            return None

        self.routes.update({
            "main": lambda c, b, u, a, e, ctx: show_main(u, b, e),
            "stats": lambda c, b, u, a, e, ctx: show_stats(u, b, e),
            "settings": lambda c, b, u, a, e, ctx: show_settings(u, b, e),
            "report_chat": lambda c, b, u, a, e, ctx: show_report_chat(u, b, e),
            "set_report_chat": lambda c, b, u, a, e, ctx: handle_set_report_chat(u, b, ctx, e, c),
            "clear_report_chat": lambda c, b, u, a, e, ctx: handle_clear_report_chat(u, b, e, c),
            "chats": lambda c, b, u, a, e, ctx: show_chats(u, b, e),
            "windows": lambda c, b, u, a, e, ctx: show_windows(u, b, e),
            "admin": lambda c, b, u, a, e, ctx: show_admin(u, b, e),
            "queue": lambda c, b, u, a, e, ctx: show_queue(u, b, e),
            "errors_view": lambda c, b, u, a, e, ctx: show_errors(u, b, e),
            "logs": lambda c, b, u, a, e, ctx: show_logs(u, b, 1, e),
            "logs_refresh": lambda c, b, u, a, e, ctx: show_logs(u, b, 1, e),
            "logs_page": lambda c, b, u, a, e, ctx: show_logs(u, b, int(a[0]), e),
            "noop": noop,
            "backup_start": lambda c, b, u, a, e, ctx: handle_backup_start(u, b, e, c),
            "backup_stop": lambda c, b, u, a, e, ctx: handle_backup_stop(u, b, e, c),
            "force_kill": lambda c, b, u, a, e, ctx: handle_force_kill(u, b, e, c),
            "force_kill_confirm": lambda c, b, u, a, e, ctx: handle_force_kill_confirm(u, b, e, c),
            "clear_queue": lambda c, b, u, a, e, ctx: handle_clear_queue(u, b, e, c),
            "clear_queue_confirm": lambda c, b, u, a, e, ctx: handle_clear_queue_confirm(u, b, e, c),
            "cleanup_temp": lambda c, b, u, a, e, ctx: handle_cleanup_temp(u, b, e, c),
            "errors_clear": lambda c, b, u, a, e, ctx: handle_errors_clear(u, b, e, c),
            "refresh_all_cache": lambda c, b, u, a, e, ctx: handle_refresh_all_cache(u, b, e, c),
            "toggle_auto": lambda c, b, u, a, e, ctx: handle_toggle_auto(u, b, e, c),
            "clear_windows": lambda c, b, u, a, e, ctx: handle_clear_windows(u, b, e, c),
            "add_window": lambda c, b, u, a, e, ctx: handle_add_window(u, b, ctx, e, c),
            "remove_window": lambda c, b, u, a, e, ctx: handle_remove_window(u, b, ctx, e, c),
            "add_chat": lambda c, b, u, a, e, ctx: handle_add_chat(u, b, ctx, e, c),
            "chat_manage": lambda c, b, u, a, e, ctx: show_chat_manage(u, b, int(a[0]), e),
            "remove_chat": lambda c, b, u, a, e, ctx: handle_remove_chat(u, b, int(a[0]), e, c),
            "remove_chat_confirm": lambda c, b, u, a, e, ctx: handle_remove_chat_confirm(u, b, int(a[0]), e, c),
            "reset_errors": lambda c, b, u, a, e, ctx: handle_reset_errors(u, b, int(a[0]), e, c),
            "refresh_cache": lambda c, b, u, a, e, ctx: handle_refresh_cache(u, b, int(a[0]), e, c),
            "remove_window_idx": lambda c, b, u, a, e, ctx: handle_remove_window_idx(u, b, int(a[0]), e, c),
            "reset_all_stats": lambda c, b, u, a, e, ctx: handle_reset_all_stats(u, b, e, c),
            "reset_all_stats_confirm": lambda c, b, u, a, e, ctx: handle_reset_all_stats_confirm(u, b, e, c),
            "files_topics": lambda c, b, u, a, e, ctx: show_files_topics(u, b, int(a[0]), e),
            "topic_menu": lambda c, b, u, a, e, ctx: handle_topic_menu(u, b, int(a[0]), a[1], e, c),
            "topic_select_all": lambda c, b, u, a, e, ctx: handle_topic_select(u, b, int(a[0]), a[1], 'select', e, c),
            "topic_select_none": lambda c, b, u, a, e, ctx: handle_topic_select(u, b, int(a[0]), a[1], 'deselect', e, c),
            "topics_select_all": lambda c, b, u, a, e, ctx: handle_topic_select(u, b, int(a[0]), None, 'select', e, c),
            "topics_select_none": lambda c, b, u, a, e, ctx: handle_topic_select(u, b, int(a[0]), None, 'deselect', e, c),
            "topics_page": lambda c, b, u, a, e, ctx: show_files_topics(u, b, int(a[0]), e, int(a[1])),
            "files": lambda c, b, u, a, e, ctx: show_files(u, b, int(a[0]), a[1], 0, 'all', 'all', 'date', 'desc', e),
            "files_save": lambda c, b, u, a, e, ctx: handle_files_save(u, b, int(a[0]), a[1], e, c),
            "files_type_filter": lambda c, b, u, a, e, ctx: _show_files_with_state(u, b, int(a[0]), a[1], 0, a[2], a[3], e),
            "files_status_filter": lambda c, b, u, a, e, ctx: _show_files_with_state(u, b, int(a[0]), a[1], 0, a[2], a[3], e),
            "files_select_all": lambda c, b, u, a, e, ctx: handle_files_select(u, b, int(a[0]), a[1], 'all', a[2], a[3], e, c),
            "files_select_none": lambda c, b, u, a, e, ctx: handle_files_select(u, b, int(a[0]), a[1], 'none', a[2], a[3], e, c),
            "files_select_unuploaded": lambda c, b, u, a, e, ctx: handle_files_select(u, b, int(a[0]), a[1], 'unuploaded', a[2], a[3], e, c),
            "files_select_new": lambda c, b, u, a, e, ctx: handle_files_select(u, b, int(a[0]), a[1], 'new', a[2], a[3], e, c),
            "files_reset_errors": lambda c, b, u, a, e, ctx: handle_files_reset_errors(u, b, int(a[0]), a[1], a[2], a[3], e, c),
            "files_sort": lambda c, b, u, a, e, ctx: show_files(u, b, int(a[0]), a[1], 0, a[4], a[5], a[2], a[3], e),
            "files_page": lambda c, b, u, a, e, ctx: show_files(u, b, int(a[0]), a[1], int(a[2]), a[3], a[4], a[5], a[6], e),
            "file_toggle": lambda c, b, u, a, e, ctx: handle_file_toggle(u, b, int(a[0]), a[1], int(a[2]), a[3], a[4], int(a[5]), e, c),
            "ft": lambda c, b, u, a, e, ctx: handle_file_toggle_compact(u, b, int(a[0]), a[1], int(a[2]), e, c),
            "fyt": lambda c, b, u, a, e, ctx: handle_files_compact(u, b, 'type', int(a[0]), a[1], a[2], None, e, c),
            "fys": lambda c, b, u, a, e, ctx: handle_files_compact(u, b, 'status', int(a[0]), a[1], a[2], None, e, c),
            "fso": lambda c, b, u, a, e, ctx: handle_files_compact(u, b, 'sort', int(a[0]), a[1], a[2], a[3], e, c),
            "fpg": lambda c, b, u, a, e, ctx: handle_files_compact(u, b, 'page', int(a[0]), a[1], a[2], None, e, c),
            "fsa": lambda c, b, u, a, e, ctx: handle_files_compact(u, b, 'select_all', int(a[0]), a[1], None, None, e, c),
            "fsn": lambda c, b, u, a, e, ctx: handle_files_compact(u, b, 'select_none', int(a[0]), a[1], None, None, e, c),
            "fsw": lambda c, b, u, a, e, ctx: handle_files_compact(u, b, 'select_new', int(a[0]), a[1], None, None, e, c),
            "fsu": lambda c, b, u, a, e, ctx: handle_files_compact(u, b, 'select_unuploaded', int(a[0]), a[1], None, None, e, c),
            "fre": lambda c, b, u, a, e, ctx: handle_files_compact(u, b, 'reset_errors', int(a[0]), a[1], None, None, e, c),
        })
    
    async def handle(self, callback: Any, bot: Any, uid: int, data: str, edit_id: int, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Обрабатывает callback."""
        parts: List[str] = data.split(":")
        cmd: str = parts[0]
        args: List[str] = parts[1:] if len(parts) > 1 else []
        handler: Optional[Callable] = self.routes.get(cmd)
        if handler:
            try:
                await handler(callback, bot, uid, args, edit_id, context)
            except Exception as e:
                logger.error(f"❌ Ошибка в обработчике {cmd}: {e}", exc_info=True)
                await safe_edit_or_send(bot, uid, edit_id, "⚠️ Ошибка", Keyboard.back("main"), is_user_action=True)
        else:
            logger.warning(f"⚠️ Неизвестная команда: {cmd}")
            await safe_edit_or_send(bot, uid, edit_id, "⚠️ Неизвестная команда", Keyboard.back("main"), is_user_action=True)


_schedule_exit_time: Dict[int, float] = {}
_launched_this_window: bool = False
_launched_identity: Optional[Tuple[int, float]] = None
_manual_stop_suppressed: bool = False
_shutdown: asyncio.Event = asyncio.Event()


async def schedule_manager(app: Application) -> None:
    """Менеджер расписания — ТОЛЬКО запуск/остановка main.py, без API запросов."""
    global _launched_this_window, _launched_identity, _manual_stop_suppressed
    check_interval: int = 60
    empty_windows_notice_key = "auto_backup_empty_windows_notice_v1"
    empty_windows_notice_checked = False
    while not _shutdown.is_set():
        try:
            db: DatabaseManager = await get_db()
            auto: bool = await db.is_auto_enabled()
            if auto and not empty_windows_notice_checked:
                if await db.get_app_state(empty_windows_notice_key, False) is True:
                    empty_windows_notice_checked = True
                else:
                    configured_windows = await db.get_windows()
                    if len(configured_windows) == 0:
                        await db.set_app_state(empty_windows_notice_key, True)
                        logger.warning(
                            "Автозапуск включён, но временные окна не настроены. "
                            "Добавьте хотя бы одно окно в настройках расписания."
                        )
                    empty_windows_notice_checked = True
            if not auto:
                _manual_stop_suppressed = False
                await asyncio.sleep(check_interval)
                continue
            # Keep schedule decisions centralized in the database policy.
            should_run: bool = await db.should_run_now()
            
            if should_run:
                if (
                    not _manual_stop_suppressed
                    and not is_backup_running()
                    and not _launched_this_window
                ):
                    logger.info("🕐 Автозапуск бэкапа по расписанию")
                    service = await get_application_service(db)
                    result = await service.start_backup(
                        [sys.executable, str(MAIN_SCRIPT)], PROJECT_DIR
                    )
                    if result.ok:
                        try:
                            _launched_identity = (
                                result.value, psutil.Process(result.value).create_time()
                            )
                        except (psutil.Error, OSError):
                            _launched_identity = None
                        invalidate_bot_status_cache()
                        _launched_this_window = True
                        _schedule_exit_time.clear()
                    else:
                        logger.warning("Не удалось запустить бэкап по расписанию: %s", result.code)
            else:
                _manual_stop_suppressed = False
                was_launched = _launched_this_window
                _launched_this_window = False
                if was_launched:
                    logger.info("🕐 Остановка бэкапа (выход из окна)")
                    script = Path(__file__).with_name("main.py")
                    identity = _launched_identity
                    _launched_identity = None
                    if identity and signal_owned_main(
                        PID_FILE, script, signal.SIGTERM, expected_identity=identity
                    ):
                        # Give the worker time to finish its current queue item
                        # and run the complete shutdown sequence. Only escalate
                        # if the same process identity is still registered.
                        graceful_deadline = time.monotonic() + 300
                        while time.monotonic() < graceful_deadline:
                            if get_owned_main_identity(PID_FILE, script) != identity:
                                break
                            await asyncio.sleep(1)
                        else:
                            if get_owned_main_identity(PID_FILE, script) == identity:
                                logger.warning(
                                    "Бэкап не завершился за 5 минут; отправляю SIGKILL"
                                )
                                signal_owned_main(
                                    PID_FILE, script, signal.SIGKILL,
                                    expected_identity=identity
                                )
                        invalidate_bot_status_cache()
            await asyncio.sleep(check_interval)
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error(f"❌ Ошибка в планировщике: {e}")
            # Avoid a tight retry/logging loop while SQLite or another
            # scheduler dependency is unavailable.
            await asyncio.sleep(check_interval)


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Обработчик /start."""
    user = update.effective_user
    if user is None or user.id not in ALLOWED_USERS:
        return

    _cancel_pending_text_input(context.user_data)
    try:
        await _bot_state.cancel_watcher_task(f"menu_{user.id}")
        await _bot_state.pop_msg(user.id)
        await show_main(user.id, context.bot)
    except RetryAfter as e:
        await _flood.handle_retry_after(e)
        logger.warning(
            "Команда /start ограничена Telegram RetryAfter на %sс; "
            "пауза сохранена для следующих Bot API запросов",
            e.retry_after
        )


REPORT_CHAT_SETUP_STATE_KEY = "telegram_report_chat_setup"
REPORT_CHAT_SETUP_TTL = 600


async def set_report_chat_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Starts channel binding in private chat or binds a group directly."""
    user = update.effective_user
    chat = update.effective_chat
    message = update.effective_message
    if user is None or user.id not in ALLOWED_USERS or chat is None or message is None:
        return

    if chat.type == "private":
        token = secrets.token_urlsafe(12)
        db: DatabaseManager = await get_db()
        await db.set_app_state(
            REPORT_CHAT_SETUP_STATE_KEY,
            {"token": token, "user_id": user.id, "expires_at": time.time() + REPORT_CHAT_SETUP_TTL},
        )
        await message.reply_text(
            "Для привязки канала опубликуйте в нём эту команду в течение 10 минут:\n"
            f"/setreportchat {token}\n\n"
            "Бот должен быть администратором канала и иметь право публиковать сообщения. "
            "После проверки связи канал станет адресатом автоматических отчётов."
        )
        return

    if chat.type not in ("group", "supergroup"):
        await message.reply_text(
            "Для группы выполните команду в самой группе. Для канала сначала отправьте "
            "/setreportchat в личный диалог с ботом."
        )
        return

    try:
        await context.bot.send_message(
            chat_id=chat.id,
            text=(
                "✅ Проверка связи: этот чат выбран для автоматических отчётов. "
                "Уведомления о сканировании, завершении очереди и ошибках будут приходить сюда."
            ),
        )
    except Exception:
        logger.exception("Failed to verify Telegram report chat %s", chat.id)
        await message.reply_text(
            "❌ Не удалось отправить проверочное сообщение. Чат не сохранён. "
            "Проверьте права бота на отправку сообщений."
        )
        return

    db: DatabaseManager = await get_db()
    await db.set_app_state(REPORT_CHAT_STATE_KEY, chat.id)


async def set_report_chat_channel_command(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    """Completes a one-time, privately authorized channel binding."""
    message = update.channel_post
    if message is None or message.chat.type != "channel" or not message.text:
        return
    token = parse_report_chat_setup_token(message.text)
    if token is None:
        return

    db: DatabaseManager = await get_db()
    pending = await db.get_app_state(REPORT_CHAT_SETUP_STATE_KEY)
    if not isinstance(pending, dict):
        return
    try:
        pending_user_id = int(pending.get("user_id"))
        expires_at = float(pending.get("expires_at"))
    except (TypeError, ValueError):
        await db.set_app_state(REPORT_CHAT_SETUP_STATE_KEY, None)
        return
    if pending_user_id not in ALLOWED_USERS or expires_at <= time.time():
        await db.set_app_state(REPORT_CHAT_SETUP_STATE_KEY, None)
        return
    if not secrets.compare_digest(str(pending.get("token", "")), token):
        return

    try:
        await context.bot.send_message(
            chat_id=message.chat_id,
            text=(
                "✅ Проверка связи: этот канал выбран для автоматических отчётов. "
                "Уведомления о сканировании, завершении очереди и ошибках будут приходить сюда."
            ),
        )
    except Exception:
        logger.exception("Failed to verify Telegram report channel %s", message.chat_id)
        return

    await db.set_app_state(REPORT_CHAT_STATE_KEY, message.chat_id)
    await db.set_app_state(REPORT_CHAT_SETUP_STATE_KEY, None)


async def handle_text_input(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Обработчик текстовых сообщений."""
    user = update.effective_user
    message = update.effective_message
    if user is None or message is None or user.id not in ALLOWED_USERS:
        return

    state: Optional[str] = context.user_data.get('state')
    if state == 'set_report_chat':
        await handle_report_chat_input(update, context)
    elif state == 'add_chat':
        await handle_add_chat_input(update, context)
    elif state in ('add_window', 'add_window_end'):
        if state == 'add_window':
            await handle_add_window_input(update, context)
        else:
            await handle_add_window_end(update, context)
    else:
        await show_main(user.id, context.bot)


def _cancel_pending_text_input(user_data: dict) -> bool:
    """Отменяет незавершённый ввод при переходе по кнопкам панели."""
    pending = user_data.get('state') in ('add_chat', 'add_window', 'add_window_end', 'set_report_chat')
    if pending:
        user_data.pop('state', None)
        user_data.pop('window_start', None)
        user_data.pop('current_edit_id', None)
    return pending


async def callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Обработчик callback-запросов."""
    q = update.callback_query
    if q is None:
        return

    uid = q.from_user.id
    if uid not in ALLOWED_USERS:
        await safe_callback_answer(q, "⛔ Доступ запрещён", show_alert=True)
        return

    # Inline-mode callbacks do not contain a normal chat message. This bot's
    # navigation is intentionally limited to its private control-panel messages.
    if q.message is None:
        await safe_callback_answer(
            q, "Эта кнопка доступна в личной панели управления бота.", show_alert=True
        )
        return

    # Any panel button leaves the text-entry flow (including its Back button).
    _cancel_pending_text_input(context.user_data)

    logger.info(f"📱 [{uid}] Кнопка: {q.data}")
    edit_id = q.message.message_id
    await _bot_state.set_msg(uid, edit_id)
    _bot_state._last_user_action = time.time()

    try:
        await safe_callback_answer(q)
    except BadRequest as e:
        if "message not found" in str(e).lower():
            await _bot_state.cancel_watcher_task(f"menu_{uid}")
            await show_main(uid, context.bot)
            return
        raise

    router = context.bot_data.get('callback_router')
    if router is None:
        router = context.bot_data['callback_router'] = CallbackRouter()
    await router.handle(q, context.bot, uid, q.data or "", edit_id, context)


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Центральная обработка ошибок PTB."""
    error = context.error
    if error is None or isinstance(error, asyncio.CancelledError):
        return

    if isinstance(error, RetryAfter):
        await _flood.handle_retry_after(error)
        logger.warning("Telegram flood control: пауза сохранена на %sс", error.retry_after)
        return

    if "Unauthorized" in str(error) or "invalid token" in str(error).lower():
        logger.critical("🔴 Ошибка авторизации бота: проверьте BOT_TOKEN")
        _shutdown.set()
        context.application.stop_running()
        return

    logger.error("❌ Ошибка Telegram update: %s", error, exc_info=error)


async def post_init(app: Application) -> None:
    """Настраивает нативное меню Telegram и запускает фоновые задачи."""
    _shutdown.clear()
    app.bot_data['callback_router'] = CallbackRouter()

    # Telegram clients render this command menu themselves.
    try:
        await _telegram_api_call(
            app.bot.set_my_commands,
            [BotCommand("start", "Открыть панель управления")]
        )
        await _telegram_api_call(
            app.bot.set_chat_menu_button, menu_button=MenuButtonCommands()
        )
    except Exception:
        logger.exception("Не удалось настроить меню команд Telegram")

    # Keep the long-running scheduler outside Application.create_task():
    # Application.stop() waits for tracked tasks before post_shutdown is called.
    app.bot_data['schedule_task'] = asyncio.create_task(
        schedule_manager(app),
        name="backup-schedule-manager",
    )


async def post_shutdown(app: Application) -> None:
    """Завершает фоновые задачи после штатной остановки PTB."""
    _shutdown.set()
    scheduler = app.bot_data.pop('schedule_task', None)
    if scheduler is not None and not scheduler.done():
        scheduler.cancel()
        try:
            await asyncio.wait_for(scheduler, timeout=3.0)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass
    await _bot_state.clear_watcher_tasks()
    await _bot_state.clear_background_tasks()


def main() -> None:
    """Точка входа; блокирует параллельный запуск второго Telegram polling."""
    existing_bot_pid = find_owned_script_process(__file__, exclude_pid=os.getpid())
    if existing_bot_pid is not None:
        logger.warning("Другой экземпляр Telegram-бота уже работает (PID %s)", existing_bot_pid)
        return
    bot_lock_fd = acquire_instance_lock(BOT_LOCK_FILE)
    if bot_lock_fd is None:
        logger.warning("Другой экземпляр Telegram-бота уже запущен")
        return
    try:
        logger.info("🔌 Подключение к Telegram API...")
        app = (
            Application.builder()
            .token(BOT_TOKEN)
            .post_init(post_init)
            .post_shutdown(post_shutdown)
            .build()
        )
        app.add_handler(CommandHandler("start", start))
        app.add_handler(
            MessageHandler(
                filters.UpdateType.CHANNEL_POST & filters.COMMAND,
                set_report_chat_channel_command,
            )
        )
        app.add_handler(CommandHandler("setreportchat", set_report_chat_command))
        app.add_handler(CallbackQueryHandler(callback))
        app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text_input))
        app.add_error_handler(error_handler)

        logger.info("🚀 Бот запущен v%s", __version__)
        logger.info("✅ Бот готов к приёму команд")
        try:
            app.run_polling(
                poll_interval=1.0,
                timeout=30,
                bootstrap_retries=-1,
                allowed_updates=["message", "channel_post", "callback_query"],
                drop_pending_updates=False,
            )
        except KeyboardInterrupt:
            logger.info("👋 Прервано пользователем")
    finally:
        _shutdown.set()
        release_instance_lock(bot_lock_fd)
        logger.info("👋 Бот завершён")


if __name__ == "__main__":
    main()