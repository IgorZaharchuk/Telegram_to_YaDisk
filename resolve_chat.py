#!/usr/bin/env python3
"""Resolve a Telegram chat and verify that the user account is already a member."""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import sys
from pathlib import Path
from urllib.parse import urlsplit

from dotenv import load_dotenv
from pyrogram import Client
from pyrogram.enums import ChatMemberStatus

PROJECT_DIR = Path(__file__).resolve().parent
load_dotenv(PROJECT_DIR / ".env")


def _download_dir() -> Path:
    from database import DB_FILE
    configured = "downloads"
    try:
        with sqlite3.connect(DB_FILE, timeout=2) as conn:
            row = conn.execute("SELECT value FROM settings WHERE key='paths'").fetchone()
        if row:
            paths = json.loads(row[0])
            if isinstance(paths, dict) and isinstance(paths.get("download_dir"), str):
                configured = paths["download_dir"].strip() or configured
    except (sqlite3.Error, ValueError, TypeError):
        pass
    path = Path(configured).expanduser()
    return path if path.is_absolute() else PROJECT_DIR / path


async def _resolve(identifier: str) -> int:
    api_id = int(os.getenv("API_ID", "0"))
    api_hash = os.getenv("API_HASH", "")
    if not api_id or not api_hash:
        raise RuntimeError("Telegram API credentials are not configured")

    workdir = _download_dir()
    workdir.mkdir(parents=True, exist_ok=True)
    session_string = os.getenv("STRING_SESSION", "")
    if not session_string and not (workdir / "user_session.session").is_file():
        raise RuntimeError("Existing Telegram user session is unavailable")

    kwargs = {
        "name": "user_session",
        "api_id": api_id,
        "api_hash": api_hash,
        "workdir": str(workdir),
        "in_memory": False,
    }
    if session_string:
        kwargs["session_string"] = session_string

    client = Client(**kwargs)
    try:
        await client.start()
        chat = await client.get_chat(identifier)
        member = await client.get_chat_member(chat.id, "me")
        if member.status not in {
            ChatMemberStatus.OWNER,
            ChatMemberStatus.ADMINISTRATOR,
            ChatMemberStatus.MEMBER,
        } and not (member.status == ChatMemberStatus.RESTRICTED and member.is_member):
            raise PermissionError("The Telegram account is not a member of this chat")
        return int(chat.id)
    finally:
        if client.is_connected:
            await client.stop()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("chat")
    args = parser.parse_args()

    from process_control import acquire_instance_lock, release_instance_lock
    lock_path = Path(os.getenv("TG2YA_LOCK_FILE", str(PROJECT_DIR / "backup.lock")))
    lock_fd = acquire_instance_lock(lock_path)
    if lock_fd is None:
        print(json.dumps({"ok": False, "error": "busy"}))
        return 2
    try:
        try:
            chat_id = asyncio.run(_resolve(args.chat))
        except Exception as error:
            # Keep credentials, session details and raw Telegram responses out of web output.
            print(json.dumps({"ok": False, "error": type(error).__name__}))
            return 1
        print(json.dumps({"ok": True, "chat_id": chat_id}))
        return 0
    finally:
        release_instance_lock(lock_fd)


if __name__ == "__main__":
    sys.exit(main())
