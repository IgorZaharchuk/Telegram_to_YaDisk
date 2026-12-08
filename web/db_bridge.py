"""Run DatabaseManager coroutines safely from synchronous Flask routes.

Each web worker owns one background event loop and one DatabaseManager
instance. SQLite transactions remain responsible for coordination between
separate processes (for example, Gunicorn workers and the backup worker).
"""
from __future__ import annotations

import asyncio
import os
import threading
from concurrent.futures import TimeoutError as FutureTimeoutError
from typing import Any

from database import DatabaseManager
from pathlib import Path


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
    from process_control import is_main_running

    project_dir = Path(__file__).resolve().parents[1]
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
