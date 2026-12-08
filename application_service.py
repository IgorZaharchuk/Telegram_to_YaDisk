"""Shared application operations used by the Telegram bot and web interface.

The service coordinates process safety, the shared maintenance lock and
DatabaseManager. Interface-specific messages and presentation stay in callers.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import os
import re
from urllib.parse import urlsplit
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
        """Verify existing Telegram membership and add the chat under backup.lock."""
        identifier = self.normalize_chat_identifier(raw_identifier)
        if identifier is None:
            return OperationResult(False, "invalid_input")
        if self.process_running():
            return OperationResult(False, "running")
        lock_fd = acquire_instance_lock(self.lock_path)
        if lock_fd is None:
            return OperationResult(False, "busy")

        client = None
        try:
            api_id = int(os.getenv("API_ID", "0"))
            api_hash = os.getenv("API_HASH", "")
            if not api_id or not api_hash:
                return OperationResult(False, "credentials_missing")

            download_dir = await self.database.get_download_dir()
            workdir = Path(download_dir or "downloads").expanduser()
            if not workdir.is_absolute():
                workdir = self.download_base_dir / workdir
            workdir.mkdir(parents=True, exist_ok=True)
            session_string = os.getenv("STRING_SESSION", "")
            if not session_string and not (workdir / "user_session.session").is_file():
                return OperationResult(False, "session_missing")

            from pyrogram import Client
            from pyrogram.enums import ChatMemberStatus

            client_kwargs = {
                "name": "user_session",
                "api_id": api_id,
                "api_hash": api_hash,
                "workdir": str(workdir),
                "in_memory": False,
            }
            if session_string:
                client_kwargs["session_string"] = session_string
            client = Client(**client_kwargs)
            await client.start()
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
            chat_id = int(chat.id)
            await self.database.add_chat_id(chat_id)
            return OperationResult(True, "ok", chat_id)
        except Exception:
            return OperationResult(False, "telegram_or_database_error")
        finally:
            try:
                if client is not None and client.is_connected:
                    await client.stop()
            except Exception:
                pass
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
        value = await self.database.clear_errors()
        return OperationResult(True, "ok", value)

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
