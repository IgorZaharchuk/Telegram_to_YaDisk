"""Shared operational helpers used by the backup worker, bot, web service and installer.

Process ownership, temporary-file cleanup, log paging, Telegram reports and
safe .env updates live here to avoid scattering small production modules.
"""
from __future__ import annotations

__version__ = "0.21.0"

import asyncio
import errno
import fcntl
import json
import logging
import os
import re
import signal
import tempfile
import time
from pathlib import Path
from concurrent.futures import TimeoutError as FutureTimeoutError
import threading
from typing import Any, Iterable, Optional

import psutil
from telegram import Bot
from database import DatabaseManager


def get_telegram_session_dir(legacy_workdir: str | os.PathLike[str] | None = None) -> Path:
    """Return the private session directory and migrate a safe legacy session if present."""
    project_dir = Path(__file__).resolve().parent
    session_dir = project_dir / "sessions"
    if session_dir.is_symlink():
        raise RuntimeError("Telegram session directory must not be a symlink")
    session_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    if not session_dir.is_dir():
        raise RuntimeError("Telegram session path is not a directory")
    os.chmod(session_dir, 0o700)

    if legacy_workdir is not None:
        legacy_dir = Path(legacy_workdir).expanduser()
        if not legacy_dir.is_absolute():
            legacy_dir = project_dir / legacy_dir
        legacy_session = legacy_dir / "user_session.session"
        target_session = session_dir / "user_session.session"
        if (
            legacy_dir.resolve() != session_dir.resolve()
            and not target_session.exists()
            and legacy_session.is_file()
            and not legacy_session.is_symlink()
        ):
            sidecars = [
                Path(f"{legacy_session}-wal"),
                Path(f"{legacy_session}-shm"),
            ]
            if not any(path.exists() for path in sidecars):
                try:
                    os.replace(legacy_session, target_session)
                except OSError as error:
                    if error.errno != errno.EXDEV:
                        raise
                else:
                    os.chmod(target_session, 0o600)
                    return session_dir
            # Keep a legacy database with SQLite sidecars (or on another
            # filesystem) in place, but protect every session file explicitly.
            os.chmod(legacy_session, 0o600)
            for sidecar in sidecars:
                if sidecar.is_file() and not sidecar.is_symlink():
                    os.chmod(sidecar, 0o600)
            return legacy_dir

    return session_dir


def acquire_instance_lock(lock_path: str | os.PathLike[str]) -> Optional[int]:
    """Acquire an exclusive lifetime lock; return its fd or None if already held."""
    path = Path(lock_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    return fd


def release_instance_lock(fd: int) -> None:
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def is_instance_locked(lock_path: str | os.PathLike[str]) -> bool:
    path = Path(lock_path)
    try:
        fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    except OSError:
        return True
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        fcntl.flock(fd, fcntl.LOCK_UN)
        return False
    finally:
        os.close(fd)


def _read_record(pid_file: str | os.PathLike[str]) -> Optional[dict]:
    try:
        raw = Path(pid_file).read_text(encoding="utf-8").strip()
        try:
            record = json.loads(raw)
            if isinstance(record, dict):
                return record
            # Legacy versions stored only the PID as plain decimal text.
            # A numeric PID is valid JSON too, so handle it explicitly.
            if type(record) is int and record > 1:
                return {"pid": record, "script": None, "start_time": None}
            return None
        except json.JSONDecodeError:
            return {"pid": int(raw), "script": None, "start_time": None}
    except (OSError, ValueError, TypeError):
        return None


def write_pid_file(pid_file: str | os.PathLike[str], pid: int, script: str) -> None:
    process = psutil.Process(pid)
    record = {
        "pid": int(pid),
        "script": str(Path(script).resolve()),
        "start_time": process.create_time(),
    }
    path = Path(pid_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(record, stream)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    except BaseException:
        try:
            os.unlink(temporary)
        except OSError:
            pass
        raise


def _matches_main(pid: int, script: str, expected_start: Optional[float]) -> bool:
    try:
        process = psutil.Process(pid)
        if not process.is_running() or process.status() == psutil.STATUS_ZOMBIE:
            return False
        if expected_start is not None and abs(process.create_time() - float(expected_start)) > 0.02:
            return False
        expected = Path(script).resolve()
        cwd = Path(process.cwd())
        for argument in process.cmdline():
            candidate = Path(argument)
            if candidate.name != "main.py":
                continue
            if not candidate.is_absolute():
                candidate = cwd / candidate
            if candidate.resolve() == expected:
                return True
        return False
    except (psutil.NoSuchProcess, psutil.ZombieProcess, ProcessLookupError, OSError, RuntimeError, ValueError):
        return False
    except psutil.AccessDenied:
        return False


def find_owned_script_process(
    script: str | os.PathLike[str], exclude_pid: Optional[int] = None
) -> Optional[int]:
    """Find an existing process executing this exact script from its resolved path."""
    expected = Path(script).resolve()
    for process in psutil.process_iter(['pid', 'cmdline', 'cwd', 'status']):
        try:
            pid = int(process.info['pid'])
            if pid <= 1 or pid == exclude_pid or process.info.get('status') == psutil.STATUS_ZOMBIE:
                continue
            cwd = Path(process.info.get('cwd') or '/')
            for argument in process.info.get('cmdline') or ():
                candidate = Path(argument)
                if candidate.name != expected.name:
                    continue
                if not candidate.is_absolute():
                    candidate = cwd / candidate
                if candidate.resolve() == expected:
                    return pid
        except (psutil.NoSuchProcess, psutil.ZombieProcess, psutil.AccessDenied, OSError, RuntimeError, TypeError, ValueError):
            continue
    return None

def get_owned_main_identity(
    pid_file: str | os.PathLike[str], script: str
) -> Optional[tuple[int, float]]:
    """Return the validated PID and creation time for one owned main.py process."""
    record = _read_record(pid_file)
    if not record:
        return None
    try:
        pid = int(record["pid"])
    except (KeyError, TypeError, ValueError):
        return None
    if pid <= 1 or not _matches_main(pid, script, record.get("start_time")):
        return None
    recorded_script = record.get("script")
    if recorded_script and Path(recorded_script).resolve() != Path(script).resolve():
        return None
    try:
        return pid, psutil.Process(pid).create_time()
    except (psutil.NoSuchProcess, psutil.ZombieProcess, ProcessLookupError, OSError):
        return None


def get_owned_main_pid(pid_file: str | os.PathLike[str], script: str) -> Optional[int]:
    identity = get_owned_main_identity(pid_file, script)
    return identity[0] if identity else None


def is_main_running(
    pid_file: str | os.PathLike[str],
    lock_file: str | os.PathLike[str],
    script: str | os.PathLike[str],
) -> bool:
    """Check both the worker lifetime lock and its validated PID record."""
    return is_instance_locked(lock_file) or get_owned_main_pid(pid_file, str(script)) is not None


def signal_owned_main(
    pid_file: str | os.PathLike[str], script: str, sig: int,
    expected_identity: Optional[tuple[int, float]] = None,
) -> bool:
    record = _read_record(pid_file)
    if not record:
        return False
    try:
        pid = int(record["pid"])
    except (KeyError, TypeError, ValueError):
        return False
    if pid <= 1 or not _matches_main(pid, script, record.get("start_time")):
        return False
    if expected_identity is not None:
        expected_pid, expected_start = expected_identity
        if pid != expected_pid:
            return False
        try:
            current_start = psutil.Process(pid).create_time()
        except (psutil.NoSuchProcess, psutil.ZombieProcess, ProcessLookupError, OSError):
            return False
        if abs(current_start - float(expected_start)) > 0.02:
            return False

    # pidfd pins the process identity and avoids signalling a reused PID.
    pidfd_open = getattr(os, "pidfd_open", None)
    pidfd_send = getattr(signal, "pidfd_send_signal", None)
    if pidfd_open and pidfd_send:
        try:
            fd = pidfd_open(pid, 0)
            try:
                if not _matches_main(pid, script, record.get("start_time")):
                    return False
                pidfd_send(fd, sig)
                return True
            finally:
                os.close(fd)
        except (OSError, ProcessLookupError):
            return False

    try:
        process = psutil.Process(pid)
        if not _matches_main(pid, script, record.get("start_time")):
            return False
        process.send_signal(sig)
        return True
    except (psutil.NoSuchProcess, psutil.ZombieProcess, ProcessLookupError, OSError):
        return False


def remove_pid_file(pid_file: str | os.PathLike[str], pid: int) -> bool:
    record = _read_record(pid_file)
    if not record or record.get("pid") != pid:
        return False
    try:
        current_start = psutil.Process(pid).create_time()
        if record.get("start_time") is not None and abs(
            current_start - float(record["start_time"])
        ) > 0.02:
            return False
        Path(pid_file).unlink()
        return True
    except (OSError, psutil.Error, ValueError, TypeError):
        return False

def cleanup_temp_files(
    download_dir: str | os.PathLike[str],
    protected_paths: Iterable[str],
    min_temp_age_seconds: int = 3600,
    base_dir: str | os.PathLike[str] | None = None,
) -> int:
    base = Path(base_dir or Path.cwd()).resolve()
    root_path = Path(download_dir)
    if not root_path.is_absolute():
        if '..' in root_path.parts:
            raise ValueError("Relative download directory cannot escape the project")
        root_path = base / root_path
    root = root_path.resolve()
    # A configured download directory must never make cleanup traverse the
    # project tree (or the filesystem root) after a path typo.
    if root == base or root in base.parents:
        raise ValueError("Download directory cannot contain the project directory")
    if not root.is_dir():
        return 0

    protected = set()
    for raw in protected_paths:
        try:
            candidate = Path(raw)
            if not candidate.is_absolute():
                candidate = base / candidate
            protected.add(candidate.resolve(strict=False))
        except (OSError, RuntimeError, TypeError):
            continue

    cutoff = time.time() - max(0, min_temp_age_seconds)
    deleted = 0
    for current_root, dirs, filenames in os.walk(root, followlinks=False):
        dirs[:] = [name for name in dirs if not (Path(current_root) / name).is_symlink()]
        for filename in filenames:
            if not (filename.endswith((".tmp", ".part")) or ".compressed." in filename or "_compressed." in filename or ".converted." in filename):
                continue
            candidate = Path(current_root) / filename
            try:
                resolved = candidate.resolve(strict=False)
                if resolved != root and root not in resolved.parents:
                    continue
                if any(
                    resolved == item or item in resolved.parents or resolved in item.parents
                    for item in protected
                ):
                    continue
                if filename.endswith((".tmp", ".part")) and candidate.stat().st_mtime > cutoff:
                    continue
                candidate.unlink()
                deleted += 1
            except (OSError, RuntimeError):
                continue
    # Remove only empty nested directories, bottom-up. Never remove the download root.
    for current_root, dirs, _ in os.walk(root, topdown=False, followlinks=False):
        for dirname in dirs:
            directory = Path(current_root) / dirname
            if directory.is_symlink():
                continue
            try:
                directory.rmdir()
            except OSError:
                # Non-empty directories and concurrent filesystem changes are preserved.
                pass
    return deleted

def read_log_page(
    path: str | Path,
    page: int = 1,
    lines_per_page: int = 25,
) -> tuple[list[str], int]:
    """Return one page from the end of a log without loading the whole file.

    Page 1 is the newest page, matching the Telegram bot's existing UI.
    The file is scanned twice so memory use is limited to one page.
    """
    if lines_per_page <= 0:
        raise ValueError("lines_per_page must be positive")

    with Path(path).open("r", encoding="utf-8", errors="ignore") as stream:
        total_lines = sum(1 for _ in stream)

    if total_lines == 0:
        return [], 0

    total_pages = (total_lines + lines_per_page - 1) // lines_per_page
    page = max(1, min(page, total_pages))
    page_index = total_pages - page
    start = page_index * lines_per_page
    end = min(start + lines_per_page, total_lines)

    selected: list[str] = []
    with Path(path).open("r", encoding="utf-8", errors="ignore") as stream:
        for index, line in enumerate(stream):
            if index >= end:
                break
            if index >= start:
                selected.append(line)

    return selected, total_pages

logger = logging.getLogger(__name__)
REPORT_CHAT_STATE_KEY = "telegram_report_chat_id"

def parse_report_chat_setup_token(value: str) -> Optional[str]:
    """Extract the one-time token from a channel binding command."""
    parts = value.strip().split()
    if len(parts) != 2 or not re.fullmatch(
        r"/setreportchat(?:@[A-Za-z0-9_]+)?", parts[0], flags=re.IGNORECASE
    ):
        return None
    if not re.fullmatch(r"[A-Za-z0-9_-]{8,64}", parts[1]):
        return None
    return parts[1]


def parse_report_chat_input(value: str) -> Optional[int]:
    """Accept a numeric chat ID or Telegram Web URL with an ID fragment."""
    value = value.strip()
    if re.fullmatch(r"-?\d+", value):
        try:
            return int(value)
        except ValueError:
            return None
    match = re.fullmatch(
        r"https?://web\.telegram\.org/[^#]*#(-100\d+)",
        value,
        flags=re.IGNORECASE,
    )
    if match:
        try:
            return int(match.group(1))
        except ValueError:
            return None
    return None


class TelegramNotifier:
    """Sends lifecycle reports only to the separately configured report chat."""

    def __init__(self, db=None) -> None:
        self.db = db
        token = os.getenv("BOT_TOKEN", "").strip()
        self.bot: Optional[Bot] = Bot(token=token) if token else None
        self._initialized = False
        self._lock = asyncio.Lock()

    async def send(self, message: str) -> None:
        """Send a report to the configured destination, never to ALLOWED_USERS."""
        if self.bot is None or self.db is None:
            return
        async with self._lock:
            try:
                chat_id = await self.db.get_app_state(REPORT_CHAT_STATE_KEY)
                if chat_id is None:
                    return
                try:
                    chat_id = int(chat_id)
                except (TypeError, ValueError):
                    logger.error("Configured Telegram report chat ID is invalid")
                    return
                if not self._initialized:
                    await self.bot.initialize()
                    self._initialized = True
                try:
                    await self.bot.send_message(chat_id=chat_id, text=message)
                except Exception:
                    logger.exception(
                        "Failed to send Telegram report to configured report chat %s",
                        chat_id,
                    )
            except Exception:
                logger.exception("Telegram report delivery is unavailable")

    async def close(self) -> None:
        """Release the Bot API HTTP session after the backup process stops."""
        if self.bot is None or not self._initialized:
            return
        async with self._lock:
            try:
                await self.bot.shutdown()
            except Exception:
                logger.exception("Failed to close Telegram notification client")
            finally:
                self._initialized = False

def update_env_value(path: str, key: str, value: str) -> None:
    """Atomically replace one .env key without interpreting its value as code."""
    if not key or any(char in key for char in "=\r\n\x00"):
        raise ValueError("Invalid environment key")
    if any(char in value for char in "\r\n\x00"):
        raise ValueError("Environment values must be a single line")

    env_path = Path(path)
    lines = env_path.read_text(encoding="utf-8").splitlines() if env_path.exists() else []
    prefix = f"{key}="
    updated = []
    replaced = False
    for line in lines:
        if line.startswith(prefix):
            if not replaced:
                updated.append(prefix + value)
                replaced = True
        else:
            updated.append(line)
    if not replaced:
        updated.append(prefix + value)

    fd, temporary_path = tempfile.mkstemp(
        prefix=f".{env_path.name}.", dir=str(env_path.parent), text=True
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
            stream.write("\n".join(updated) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        # .env may contain Telegram/Yandex credentials. Never carry forward
        # permissive permissions from an existing file when replacing it.
        os.chmod(temporary_path, 0o600)
        os.replace(temporary_path, env_path)
    except BaseException:
        try:
            os.unlink(temporary_path)
        except FileNotFoundError:
            pass
        raise


_state_lock = threading.Lock()
_process_id: int | None = None
_loop: asyncio.AbstractEventLoop | None = None
_thread: threading.Thread | None = None
_manager: DatabaseManager | None = None


def _run_loop(loop: asyncio.AbstractEventLoop, ready: threading.Event) -> None:
    asyncio.set_event_loop(loop)
    ready.set()
    loop.run_forever()
    loop.close()


def _get_loop() -> asyncio.AbstractEventLoop:
    global _process_id, _loop, _thread, _manager

    current_pid = os.getpid()
    with _state_lock:
        if (
            _process_id == current_pid
            and _loop is not None
            and _loop.is_running()
            and _thread is not None
            and _thread.is_alive()
        ):
            return _loop

        # A Gunicorn worker may inherit module globals from a preloaded
        # master. Never reuse its loop, thread, manager, or SQLite connection.
        _process_id = current_pid
        _manager = None
        loop = asyncio.new_event_loop()
        ready = threading.Event()
        thread = threading.Thread(
            target=_run_loop,
            args=(loop, ready),
            name="web-database-loop",
            daemon=True,
        )
        _loop = loop
        _thread = thread
        thread.start()
        if not ready.wait(timeout=5):
            raise RuntimeError("Database event loop did not start")
        return loop


async def _invoke(method: str, args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
    global _manager

    if _manager is None:
        _manager = DatabaseManager()
    operation = getattr(_manager, method, None)
    if operation is None or not callable(operation):
        raise AttributeError(f"Unknown DatabaseManager method: {method}")
    result = operation(*args, **kwargs)
    if not asyncio.iscoroutine(result) and not hasattr(result, "__await__"):
        raise TypeError(f"DatabaseManager.{method} did not return an awaitable")
    return await result


async def _invoke_application(method: str, args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
    """Run one shared application operation on this worker's DB event loop."""
    global _manager
    if _manager is None:
        _manager = DatabaseManager()
    from application_service import ApplicationService

    project_dir = Path(__file__).resolve().parent
    lock_path = Path(os.getenv("TG2YA_LOCK_FILE", str(project_dir / "backup.lock")))
    pid_path = Path(os.getenv("TG2YA_PID_FILE", str(project_dir / "backup.pid")))
    main_script = project_dir / "main.py"

    def process_running() -> bool:
        return is_main_running(pid_path, lock_path, main_script)

    service = ApplicationService(_manager, lock_path, process_running, project_dir)
    operation = getattr(service, method, None)
    if operation is None or not callable(operation):
        raise AttributeError(f"Unknown application service operation: {method}")
    return await operation(*args, **kwargs)


def call_application(
    method: str,
    *args: Any,
    timeout: float | None = 30,
    **kwargs: Any,
) -> Any:
    """Call an ApplicationService operation from a synchronous Flask route."""
    loop = _get_loop()
    future = asyncio.run_coroutine_threadsafe(_invoke_application(method, args, kwargs), loop)
    try:
        return future.result(timeout=timeout)
    except FutureTimeoutError:
        future.cancel()
        raise TimeoutError(f"ApplicationService.{method} timed out") from None


def call_db(
    method: str,
    *args: Any,
    timeout: float | None = 30,
    **kwargs: Any,
) -> Any:
    """Call an async DatabaseManager method from a synchronous Flask route."""
    loop = _get_loop()
    future = asyncio.run_coroutine_threadsafe(_invoke(method, args, kwargs), loop)
    try:
        return future.result(timeout=timeout)
    except FutureTimeoutError:
        future.cancel()
        raise TimeoutError(f"DatabaseManager.{method} timed out") from None


async def _close_manager() -> None:
    global _manager
    if _manager is not None:
        manager, _manager = _manager, None
        await manager.close()


def shutdown() -> None:
    """Close the worker-local connection and stop its event loop at exit."""
    global _loop, _thread, _manager

    if _process_id != os.getpid() or _loop is None or not _loop.is_running():
        return

    loop = _loop
    thread = _thread
    try:
        future = asyncio.run_coroutine_threadsafe(_close_manager(), loop)
        future.result(timeout=5)
    except Exception:
        pass
    try:
        loop.call_soon_threadsafe(loop.stop)
    except RuntimeError:
        pass
    if thread is not None and thread is not threading.current_thread():
        thread.join(timeout=5)


# Stop the loop before threading's interpreter shutdown waits for the
# non-daemon worker threads created by aiosqlite. A normal atexit callback
# runs too late: Python may already be waiting for those threads.
threading._register_atexit(shutdown)
