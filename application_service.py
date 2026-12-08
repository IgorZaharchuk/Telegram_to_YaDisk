"""Shared application operations used by the Telegram bot and web interface.

The service coordinates process safety, the shared maintenance lock and
DatabaseManager. Interface-specific messages and presentation stay in callers.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from file_cleanup import cleanup_temp_files
from process_control import acquire_instance_lock, release_instance_lock


@dataclass(frozen=True)
class OperationResult:
    """Transport-neutral outcome of an application operation."""

    ok: bool
    code: str
    value: Any = None


class ApplicationService:
    """Coordinates operations shared by the bot and web interface."""

    def __init__(
        self,
        database: Any,
        lock_path: str | Path,
        process_running: Callable[[], bool],
        download_base_dir: str | Path | None = None,
        cleanup: Callable[..., int] = cleanup_temp_files,
    ) -> None:
        self.database = database
        self.lock_path = Path(lock_path)
        self.process_running = process_running
        self.download_base_dir = Path(download_base_dir or Path.cwd())
        self.cleanup = cleanup

    async def _run_while_stopped(
        self, operation: Callable[[], Any]
    ) -> OperationResult:
        lock_fd = acquire_instance_lock(self.lock_path)
        if lock_fd is None:
            return OperationResult(False, "busy")
        try:
            # The lock prevents a worker from starting during maintenance;
            # this second check also catches a worker with a stale/missing lock.
            if self.process_running():
                return OperationResult(False, "running")
            value = await operation()
            return OperationResult(True, "ok", value)
        finally:
            release_instance_lock(lock_fd)

    async def clear_queue(self) -> OperationResult:
        return await self._run_while_stopped(self.database.clear_queue)

    async def delete_chat(self, chat_id: int) -> OperationResult:
        return await self._run_while_stopped(
            lambda: self.database.delete_chat_completely(int(chat_id))
        )

    async def reset_all_stats(self) -> OperationResult:
        return await self._run_while_stopped(self.database.reset_all_stats)

    async def clear_errors(self) -> OperationResult:
        return await self._run_while_stopped(self.database.clear_errors)

    async def cleanup_temporary_files(self) -> OperationResult:
        async def cleanup() -> int:
            # Fail closed: without the live queue paths we cannot know which
            # temporary artifacts are still owned by active queue records.
            download_dir = await self.database.get_download_dir()
            protected_paths = await self.database.get_queue_protected_paths()
            if protected_paths is None:
                raise RuntimeError("Protected queue paths are unavailable")
            return self.cleanup(
                download_dir or "downloads",
                protected_paths,
                base_dir=self.download_base_dir,
            )

        try:
            return await self._run_while_stopped(cleanup)
        except Exception:
            return OperationResult(False, "database_or_cleanup_error")
