#!/usr/bin/env python3
"""
Telegram MTProto Backup to Yandex Disk - ОРКЕСТРАТОР
ВЕРСИЯ 0.19.0 — СЕССИОННЫЕ СЧЁТЧИКИ, PAUSED ПО QP_UPDATED_AT
"""

__version__ = "0.19.0"

import os
import sys
import asyncio
import signal
import argparse
import logging
import logging.handlers
import random
import time
import psutil
import atexit
from pathlib import Path
from typing import Optional, Dict, List, Any, Set, Tuple
from dotenv import load_dotenv

# Load project configuration before resolving PID/lock paths below.
load_dotenv(Path(__file__).resolve().with_name('.env'))

# ========== НАСТРОЙКА ЛОГИРОВАНИЯ ==========
PROJECT_DIR = Path(__file__).resolve().parent


def resolve_log_file() -> Path:
    """Resolves the shared main/web log path against the project directory."""
    configured = Path(
        os.getenv("TG2YA_LOG_FILE", str(PROJECT_DIR / "logs" / "backup.log"))
    ).expanduser()
    return configured if configured.is_absolute() else PROJECT_DIR / configured


LOG_FILE = resolve_log_file()
LOG_FILE.parent.mkdir(parents=True, exist_ok=True)

file_handler: logging.handlers.RotatingFileHandler = logging.handlers.RotatingFileHandler(
    str(LOG_FILE), maxBytes=20*1024*1024, backupCount=3, encoding='utf-8')
file_handler.setLevel(logging.INFO)
console_handler: logging.StreamHandler = logging.StreamHandler(sys.stdout)
console_handler.setLevel(logging.INFO)
formatter: logging.Formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
file_handler.setFormatter(formatter)
console_handler.setFormatter(formatter)

root_logger: logging.Logger = logging.getLogger()
root_logger.setLevel(logging.INFO)
root_logger.addHandler(file_handler)
root_logger.addHandler(console_handler)

for noisy in ("pyrogram", "yadisk", "asyncio", "urllib3", "httpcore", "httpx", "aiosqlite"):
    logging.getLogger(noisy).setLevel(logging.WARNING)

logging.getLogger("telegram_client").setLevel(logging.INFO)
logging.getLogger("queue_system").setLevel(logging.INFO)
logging.getLogger("compress").setLevel(logging.INFO)

logger: logging.Logger = logging.getLogger(__name__)

from database import get_db, DatabaseManager
from queue_system import QueueSystem
from telegram_client import TelegramDownloader
from yandex_uploader import YandexUploader
from compressor import Compressor
from telegram_notifications import TelegramNotifier

PID_FILE: str = os.getenv("TG2YA_PID_FILE", str(Path(__file__).resolve().with_name("backup.pid")))
LOCK_FILE: str = os.getenv("TG2YA_LOCK_FILE", str(Path(__file__).resolve().with_name("backup.lock")))
_instance_lock_fd: Optional[int] = None


def is_process_healthy(pid: int) -> bool:
    """Проверяет существование процесса, не используя mtime SQLite как heartbeat."""
    try:
        process = psutil.Process(pid)
        if not process.is_running() or process.status() == psutil.STATUS_ZOMBIE:
            return False

        # PID мог быть повторно использован другим процессом. В таком случае
        # PID-файл устарел, но чужой процесс трогать нельзя.
        expected_script = Path(__file__).resolve()
        try:
            process_cwd = Path(process.cwd())
            for argument in process.cmdline():
                if Path(argument).name != "main.py":
                    continue
                candidate = Path(argument)
                if not candidate.is_absolute():
                    candidate = process_cwd / candidate
                if candidate.resolve() == expected_script:
                    return True
            return False
        except psutil.AccessDenied:
            # При недостатке прав безопаснее считать процесс активным,
            # чем случайно удалить его PID или послать ему сигнал.
            return True
    except (psutil.NoSuchProcess, ProcessLookupError):
        return False
    except psutil.AccessDenied:
        return True


def write_pid() -> None:
    """Захватывает единый межпроцессный lock и атомарно регистрирует процесс."""
    global _instance_lock_fd
    if _instance_lock_fd is not None:
        return
    from process_control import acquire_instance_lock, get_owned_main_pid, write_pid_file

    lock_fd = acquire_instance_lock(LOCK_FILE)
    if lock_fd is None:
        raise RuntimeError("Другой процесс main.py или --scan-only уже выполняется")

    try:
        existing_pid = get_owned_main_pid(PID_FILE, __file__)
        if existing_pid is not None and existing_pid != os.getpid():
            raise RuntimeError(f"Обнаружен уже работающий main.py (PID {existing_pid})")
        write_pid_file(PID_FILE, os.getpid(), __file__)
        _instance_lock_fd = lock_fd
        logger.debug("📝 PID %s записан в %s", os.getpid(), PID_FILE)
    except BaseException:
        from process_control import release_instance_lock
        release_instance_lock(lock_fd)
        raise


def remove_pid() -> None:
    """Удаляет только собственную регистрацию и освобождает lock."""
    global _instance_lock_fd
    from process_control import remove_pid_file, release_instance_lock

    try:
        remove_pid_file(PID_FILE, os.getpid())
    finally:
        if _instance_lock_fd is not None:
            release_instance_lock(_instance_lock_fd)
            _instance_lock_fd = None

atexit.register(remove_pid)


class ExponentialBackoff:
    """Экспоненциальная задержка для повторных попыток."""

    def __init__(self, base_delay: float = 1.0, max_delay: float = 60.0, max_retries: int = 5) -> None:
        """Инициализирует backoff."""
        self.base_delay: float = base_delay
        self.max_delay: float = max_delay
        self.max_retries: int = max_retries
        self._attempt: int = 0

    def reset(self) -> None:
        """Сбрасывает счётчик попыток."""
        self._attempt = 0

    async def wait(self) -> bool:
        """Ожидает перед следующей попыткой."""
        if self._attempt >= self.max_retries:
            return False
        if self._attempt > 0:
            delay: float = min(self.base_delay * (2 ** (self._attempt - 1)), self.max_delay)
            await asyncio.sleep(delay * (0.5 + random.random()))
        self._attempt += 1
        return True



class ShutdownManager:
    """Управляет graceful shutdown."""

    def __init__(self) -> None:
        """Инициализирует менеджер."""
        self.shutdown: bool = False
        self._shutting_down: bool = False
        self._components: Dict[str, Any] = {}
        self._event: asyncio.Event = asyncio.Event()
        self._complete_event: asyncio.Event = asyncio.Event()
        self._shutdown_task: Optional[asyncio.Task] = None

    def set_components(self, **components: Any) -> None:
        """Устанавливает компоненты для остановки."""
        self._components = components

    async def request(self, reason: str = "") -> None:
        """Запрашивает завершение и присоединяется к единой задаче очистки."""
        if self._shutdown_task is not None:
            await asyncio.shield(self._shutdown_task)
            return

        self.shutdown = True
        logger.info(f"🛑 Запрошено завершение: {reason}")
        self._event.set()

        # A signal may arrive while startup is still constructing components.
        # Keep the request pending until main_async registers every component.
        if not self._components:
            logger.info("⏳ Остановка отложена до регистрации компонентов")
            return

        self._shutting_down = True
        self._shutdown_task = asyncio.create_task(
            self._run_shutdown(reason),
            name="tg2ya-graceful-shutdown",
        )
        # Shield the cleanup task: cancelling the signal-handler/requester
        # must not cancel resource cleanup halfway through.
        await asyncio.shield(self._shutdown_task)

    async def _run_shutdown(self, reason: str) -> None:
        """Останавливает все компоненты независимо от отмены вызывающей задачи."""
        shutdown_steps = (
            ('queue_system', 'stop'),
            ('comp', 'shutdown'),
            ('tg', 'disconnect'),
            ('ya', 'disconnect'),
            ('notifier', 'close'),
        )
        failures = []
        try:
            for component_name, method_name in shutdown_steps:
                component = self._components.get(component_name)
                if component is None:
                    continue
                try:
                    await getattr(component, method_name)()
                except Exception:
                    failures.append(component_name)
                    logger.exception(
                        "Ошибка при остановке компонента %s", component_name
                    )

            if failures:
                logger.error(
                    "⚠️ Завершение выполнено с ошибками компонентов: %s",
                    ", ".join(failures)
                )
            else:
                logger.info("✅ Все компоненты остановлены")
        finally:
            self._complete_event.set()

    def is_requested(self) -> bool:
        """Проверяет, запрошено ли завершение."""
        return self.shutdown


shutdown: ShutdownManager = ShutdownManager()


def signal_handler(sig: int, frame: Any) -> None:
    """Обработчик сигналов."""
    sig_name: str = signal.Signals(sig).name if hasattr(signal, 'Signals') else str(sig)
    logger.info(f"🛑 Получен сигнал {sig_name}")
    asyncio.create_task(shutdown.request(f"signal_{sig_name}"))


async def _init_components() -> Optional[Tuple[DatabaseManager, TelegramDownloader, YandexUploader, Compressor]]:
    """Инициализирует компоненты."""
    api_id: int = int(os.getenv("API_ID", 0))
    api_hash: str = os.getenv("API_HASH", "")
    ya_token: str = os.getenv("YA_DISK_TOKEN", "")
    session_string: str = os.getenv("STRING_SESSION", "")

    if not api_id or not api_hash:
        logger.error("❌ API_ID и API_HASH не загружены")
        return None
    if not ya_token:
        logger.error("❌ YA_DISK_TOKEN не задан")
        return None

    db: DatabaseManager = await get_db()
    try:
        download_dir: str = await db.get_download_dir()
        os.makedirs(download_dir, exist_ok=True)

        file_types: Dict[str, List[str]] = await db.get_file_types()

        tg: TelegramDownloader = TelegramDownloader({
            'api_id': api_id, 'api_hash': api_hash, 'session_string': session_string,
            'session_file': 'user_session', 'download_dir': download_dir,
            **await db.get_telegram_client_settings(), 'file_types': file_types})

        ya: YandexUploader = YandexUploader({'token': ya_token, **await db.get_upload_settings()})
        comp: Compressor = Compressor({**await db.get_compression_settings(), 'file_types': file_types})

        return db, tg, ya, comp
    except BaseException:
        try:
            await db.close()
        except Exception:
            logger.exception("Не удалось закрыть БД после ошибки инициализации компонентов")
        raise


async def _connect_services(tg: TelegramDownloader, ya: YandexUploader) -> bool:
    """Подключает сервисы и освобождает Telegram при отмене повторных попыток."""
    backoff: ExponentialBackoff = ExponentialBackoff(base_delay=2.0, max_delay=30.0, max_retries=5)
    try:
        while not await tg.connect():
            if not await backoff.wait():
                logger.error("❌ Не удалось подключиться к Telegram")
                return False

        backoff.reset()
        while not await ya.connect():
            if not await backoff.wait():
                logger.error("❌ Не удалось подключиться к Яндекс.Диску")
                await tg.disconnect()
                return False

        logger.info("✅ Все сервисы подключены")
        return True
    except asyncio.CancelledError:
        # YandexUploader.connect() cleans up its own partial session. Telegram
        # may already be connected if cancellation happens during Yandex retry
        # backoff, so close it before propagating cancellation.
        try:
            await tg.disconnect()
        except Exception:
            logger.exception("Не удалось отключить Telegram после отмены подключения сервисов")
        raise


async def main_async(scan_only: bool = False, full_scan: bool = False,
                     incremental: bool = False, chat_id: Optional[int] = None) -> int:
    """Главная асинхронная функция."""
    #signal.signal(signal.SIGCHLD, signal.SIG_IGN)  # ломает ffprobe
    logger.info(f"🚀 Запуск оркестратора v{__version__}")
    write_pid()

    loop: asyncio.AbstractEventLoop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda s=sig: signal_handler(s, None))

    try:
        components: Optional[Tuple] = await _init_components()
    except BaseException:
        remove_pid()
        raise
    if not components:
        remove_pid()
        return 1

    db, tg, ya, comp = components

    try:
        services_connected = await _connect_services(tg, ya)
    except BaseException:
        # Startup has not yet registered components with ShutdownManager.
        # Cancellation here must still release the database and process lock.
        try:
            await db.close()
        except Exception:
            logger.exception("Не удалось закрыть БД после отмены/ошибки подключения сервисов")
        finally:
            remove_pid()
        raise

    if not services_connected:
        try:
            await db.close()
        finally:
            remove_pid()
        return 1


    try:
        download_dir = await db.get_download_dir()
        notifier = TelegramNotifier()
        queue_system: QueueSystem = QueueSystem(
            tg, ya, comp, db, download_dir, notifier=notifier
        )
        queue_system.set_shutdown_manager(shutdown)
    except BaseException:
        # Services are already connected, but ShutdownManager has not yet
        # received them. Release every acquired resource before propagating.
        for component_name, component in (("Telegram", tg), ("Яндекс.Диск", ya)):
            try:
                await component.disconnect()
            except Exception:
                logger.exception("Не удалось отключить %s после ошибки подготовки очереди", component_name)
        try:
            await db.close()
        except Exception:
            logger.exception("Не удалось закрыть БД после ошибки подготовки очереди")
        finally:
            remove_pid()
        raise

    shutdown.set_components(
        queue_system=queue_system, tg=tg, ya=ya, comp=comp, notifier=notifier
    )

    if shutdown.is_requested():
        try:
            await shutdown.request("startup_interrupted")
        finally:
            # A second cancellation while joining signal-triggered shutdown
            # must not bypass database and process-lock cleanup.
            try:
                await db.checkpoint()
            except Exception:
                logger.debug("Не удалось выполнить checkpoint после прерывания запуска", exc_info=True)
            try:
                await db.close()
            finally:
                remove_pid()
        return 0

    if scan_only:
        mode: str = 'full' if full_scan else ('incremental' if incremental else 'full')
        try:
            await tg.scan_all_chats(db, full=(mode == 'full'), chat_id=chat_id)
            return 0
        finally:
            try:
                await shutdown.request("scan_complete_or_failed")
            finally:
                try:
                    await db.checkpoint()
                except Exception:
                    logger.debug("Не удалось выполнить checkpoint после scan-only", exc_info=True)
                try:
                    await db.close()
                finally:
                    remove_pid()


    try:
        await queue_system.process_selected_files()
    except asyncio.CancelledError:
        logger.info("👋 Получен сигнал остановки")
    except Exception as e:
        logger.error(f"❌ Критическая ошибка: {e}", exc_info=True)
        await db.record_system_error("critical", str(e))
        await notifier.send(
            "🚨 Критическая ошибка резервного копирования\n"
            f"{str(e)[:1000]}"
        )
    finally:
        try:
            # Always join an in-flight signal-triggered shutdown before closing
            # the database; checking only the requested flag can race cleanup.
            await shutdown.request("cleanup")
        finally:
            try:
                await db.checkpoint()
            except Exception:
                logger.debug("Не удалось выполнить checkpoint при завершении", exc_info=True)
            try:
                await db.close()
            finally:
                remove_pid()

    logger.info("🏁 Работа завершена")
    return 0


def main() -> int:
    """Точка входа."""
    env_path: Path = Path(__file__).parent / '.env'
    if env_path.exists():
        load_dotenv(env_path)
        logger.info(f"✅ Загружен .env из {env_path}")
    else:
        logger.error(f"❌ Файл .env не найден в {env_path}")
        return 1

    parser: argparse.ArgumentParser = argparse.ArgumentParser(description='Telegram Backup')
    parser.add_argument('--scan-only', action='store_true', help='Только сканирование')
    parser.add_argument('--full-scan', action='store_true', help='Полное сканирование')
    parser.add_argument('--incremental', action='store_true', help='Инкрементальное сканирование')
    parser.add_argument('--chat-id', type=int, help='ID чата для сканирования')
    args: argparse.Namespace = parser.parse_args()

    try:
        return asyncio.run(main_async(args.scan_only, args.full_scan, args.incremental, args.chat_id))
    except KeyboardInterrupt:
        logger.info("👋 Прервано пользователем")
        return 0
    except Exception as e:
        logger.error(f"❌ Необработанная ошибка: {e}", exc_info=True)
        return 1


if __name__ == "__main__":
    import warnings
    warnings.filterwarnings("ignore", message=".*Event loop is closed.*")
    # Глушим трейсбек из asyncio subprocess __del__ при выходе
    import sys as _sys
    _original_excepthook = _sys.excepthook
    def _quiet_excepthook(*args):
        pass
    _sys.excepthook = _quiet_excepthook
    sys.exit(main())
