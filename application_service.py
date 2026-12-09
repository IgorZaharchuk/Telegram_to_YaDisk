"""Shared application operations used by the Telegram bot and web interface.

The service coordinates process safety, the shared maintenance lock and
DatabaseManager. Interface-specific messages and presentation stay in callers.
"""
from __future__ import annotations

__version__ = "0.21.0"

from dataclasses import dataclass
from pathlib import Path
import asyncio
import os
import re
import signal
import subprocess
import threading
from urllib.parse import urlsplit
from typing import Any, Callable

from helpers import (
    cleanup_temp_files,
    acquire_instance_lock,
    get_owned_main_identity,
    release_instance_lock,
    signal_owned_main,
    get_telegram_session_dir,
)


@dataclass(frozen=True)
class OperationResult:
    """Transport-neutral outcome of an application operation."""

    ok: bool
    code: str
    value: Any = None


class ApplicationService:
    """Coordinates operations shared by the bot and web interface."""

    TELEGRAM_RESOLVE_TIMEOUT_SECONDS = 35.0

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
        if self.process_running():
            return OperationResult(False, "running")
        lock_fd = acquire_instance_lock(self.lock_path)
        if lock_fd is None:
            return OperationResult(False, "busy")
        try:
            # The shared lock closes the race with a worker starting after
            # the process check. The worker must acquire this same lock.
            value = await operation()
            return OperationResult(True, "ok", value)
        finally:
            release_instance_lock(lock_fd)

    @staticmethod
    def normalize_chat_identifier(raw: str) -> str | None:
        """Accept only numeric IDs or a single public t.me username URL."""
        value = str(raw or "").strip()
        if re.fullmatch(r"-?\d+", value):
            return value
        try:
            parsed = urlsplit(value)
        except ValueError:
            return None
        if (
            parsed.scheme != "https"
            or parsed.netloc.lower() not in {"t.me", "www.t.me"}
            or parsed.query or parsed.fragment
        ):
            return None
        parts = [part for part in parsed.path.split("/") if part]
        if len(parts) != 1 or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{4,31}", parts[0]):
            return None
        return parts[0]

    async def resolve_and_add_chat(self, raw_identifier: str) -> OperationResult:
        """Verify Telegram membership off-loop, then persist the chat under backup.lock."""
        identifier = self.normalize_chat_identifier(raw_identifier)
        if identifier is None:
            return OperationResult(False, "invalid_input")
        if self.process_running():
            return OperationResult(False, "running")
        lock_fd = acquire_instance_lock(self.lock_path)
        if lock_fd is None:
            return OperationResult(False, "busy")

        try:
            api_id = int(os.getenv("API_ID", "0"))
            api_hash = os.getenv("API_HASH", "")
            if not api_id or not api_hash:
                return OperationResult(False, "credentials_missing")

            download_dir = await self.database.get_download_dir()
            legacy_workdir = Path(download_dir or "downloads").expanduser()
            if not legacy_workdir.is_absolute():
                legacy_workdir = self.download_base_dir / legacy_workdir
            session_string = os.getenv("STRING_SESSION", "")
            session_dir = get_telegram_session_dir(
                None if session_string else legacy_workdir
            )
            session_path = session_dir / "user_session.session"
            if not session_string and not session_path.is_file():
                return OperationResult(False, "session_missing")

            def resolve_membership() -> OperationResult:
                async def resolve() -> OperationResult:
                    from pyrogram import Client
                    from pyrogram.enums import ChatMemberStatus

                    client = None
                    try:
                        client_kwargs = {
                            "name": "user_session",
                            "api_id": api_id,
                            "api_hash": api_hash,
                            "workdir": str(session_dir),
                            "in_memory": False,
                        }
                        if session_string:
                            client_kwargs["session_string"] = session_string
                        client = Client(**client_kwargs)
                        await client.start()
                        if not session_string and session_path.is_file():
                            os.chmod(session_path, 0o600)
                        chat = await client.get_chat(identifier)
                        member = await client.get_chat_member(chat.id, "me")
                        allowed = {
                            ChatMemberStatus.OWNER,
                            ChatMemberStatus.ADMINISTRATOR,
                            ChatMemberStatus.MEMBER,
                        }
                        if member.status not in allowed and not (
                            member.status == ChatMemberStatus.RESTRICTED and member.is_member
                        ):
                            return OperationResult(False, "not_member")
                        return OperationResult(True, "ok", int(chat.id))
                    finally:
                        try:
                            if client is not None and client.is_connected:
                                await client.stop()
                        except Exception:
                            pass

                try:
                    return asyncio.run(asyncio.wait_for(
                        resolve(), timeout=self.TELEGRAM_RESOLVE_TIMEOUT_SECONDS
                    ))
                except asyncio.TimeoutError:
                    return OperationResult(False, "telegram_timeout")

            # Pyrogram owns its own event loop; do not block the shared DB loop
            # while Telegram performs network I/O.
            result = await asyncio.to_thread(resolve_membership)
            if not result.ok:
                return result
            await self.database.add_chat_id(int(result.value))
            return result
        except Exception:
            return OperationResult(False, "telegram_or_database_error")
        finally:
            release_instance_lock(lock_fd)

    async def start_backup(
        self,
        command: list[str],
        cwd: str | Path,
        reset_scan_progress: bool = False,
    ) -> OperationResult:
        """Start the worker once, leaving lifetime ownership to main.py's lock."""
        if self.process_running():
            return OperationResult(False, "running")
        if reset_scan_progress:
            try:
                await self.database.clear_scan_progress()
            except Exception:
                return OperationResult(False, "database_error")
            if self.process_running():
                return OperationResult(False, "running")
        try:
            process = subprocess.Popen(
                command,
                cwd=str(cwd),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
        except OSError:
            return OperationResult(False, "launch_error")

        # Gunicorn workers must reap every child they launch. Keep wait()
        # off the request/event-loop thread so the backup remains detached.
        threading.Thread(
            target=process.wait,
            name=f"backup-reaper-{process.pid}",
            daemon=True,
        ).start()
        return OperationResult(True, "started", process.pid)

    async def start_full_scan(
        self,
        command: list[str],
        cwd: str | Path,
        chat_id: int | None = None,
    ) -> OperationResult:
        """Reset stale scan progress and launch a full scan for one or all chats."""
        scan_command = [*command, "--scan-only", "--full-scan"]
        if chat_id is not None:
            scan_command.append(f"--chat-id={int(chat_id)}")
        return await self.start_backup(scan_command, cwd, reset_scan_progress=True)

    async def request_stop_backup(
        self, pid_file: str | Path, script: str | Path
    ) -> OperationResult:
        """Send SIGTERM only to the validated main.py process."""
        identity = get_owned_main_identity(pid_file, str(script))
        if identity is None or not signal_owned_main(
            pid_file, str(script), signal.SIGTERM, expected_identity=identity
        ):
            return OperationResult(False, "not_running")
        return OperationResult(True, "term_sent", identity)

    async def finish_force_stop(
        self,
        pid_file: str | Path,
        script: str | Path,
        identity: tuple[int, float],
        grace_seconds: float = 3.0,
    ) -> OperationResult:
        """Escalate a previously requested stop without risking PID reuse."""
        await asyncio.sleep(max(0.0, grace_seconds))
        if signal_owned_main(
            pid_file, str(script), signal.SIGKILL, expected_identity=identity
        ):
            return OperationResult(True, "killed", identity)
        return OperationResult(True, "stopped", identity)

    async def force_stop_backup(
        self,
        pid_file: str | Path,
        script: str | Path,
        grace_seconds: float = 3.0,
    ) -> OperationResult:
        """Request graceful shutdown, then kill only the same process if needed."""
        requested = await self.request_stop_backup(pid_file, script)
        if not requested.ok:
            return requested
        return await self.finish_force_stop(
            pid_file, script, requested.value, grace_seconds
        )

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

    async def reset_chat_errors(self, chat_id: int) -> OperationResult:
        return await self._run_while_stopped(
            lambda: self.database.reset_chat_errors(int(chat_id))
        )

    async def reset_topic_errors(
        self, chat_id: int, topic_id: int
    ) -> OperationResult:
        return await self._run_while_stopped(
            lambda: self.database.reset_topic_errors(int(chat_id), int(topic_id))
        )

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
