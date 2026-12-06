#!/usr/bin/env python3
"""Read-only Pyrofork diagnostic for one Telegram forum chat.

This script uses a dedicated SQLite session, never STRING_SESSION/user_session,
does not download media, and does not send messages or modify chat settings.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

DEFAULT_CHAT_ID = -1001859045426
FILE_ATTRIBUTES = (
    "photo",
    "video",
    "audio",
    "voice",
    "document",
    "animation",
    "sticker",
    "video_note",
)
OTHER_MEDIA_ATTRIBUTES = ("web_page", "venue", "location", "contact", "poll", "game")


def safe_attr(obj: Any, name: str) -> Any:
    try:
        return getattr(obj, name, None)
    except Exception:
        return None


def file_metadata(message: Any) -> tuple[list[str], dict[str, dict[str, Any]]]:
    present: list[str] = []
    details: dict[str, dict[str, Any]] = {}
    for name in FILE_ATTRIBUTES:
        item = safe_attr(message, name)
        if item is None:
            continue
        present.append(name)
        details[name] = {
            "file_id_present": bool(safe_attr(item, "file_id")),
            "file_unique_id_present": bool(safe_attr(item, "file_unique_id")),
            "file_size": safe_attr(item, "file_size"),
            "file_name": safe_attr(item, "file_name"),
            "mime_type": safe_attr(item, "mime_type"),
        }
    return present, details


def message_record(message: Any) -> dict[str, Any]:
    files, file_details = file_metadata(message)
    other_media = [name for name in OTHER_MEDIA_ATTRIBUTES if safe_attr(message, name) is not None]
    date = safe_attr(message, "date")
    topic_created = safe_attr(message, "forum_topic_created")
    topic_edited = safe_attr(message, "forum_topic_edited")
    reply = safe_attr(message, "reply_to_message")
    return {
        "id": safe_attr(message, "id"),
        "date": date.isoformat() if hasattr(date, "isoformat") else str(date) if date else None,
        "raw_type": type(message).__name__,
        "media": str(safe_attr(message, "media")) if safe_attr(message, "media") is not None else None,
        "file_attributes": files,
        "file_details": file_details,
        "other_media_attributes": other_media,
        "has_downloadable_file": bool(files),
        "web_page_only": "web_page" in other_media and not files,
        "reply_to_message_id": safe_attr(message, "reply_to_message_id"),
        "reply_to_top_message_id": safe_attr(message, "reply_to_top_message_id"),
        "reply_to_top_id": safe_attr(message, "reply_to_top_id"),
        "reply_to_message_object_present": reply is not None,
        "forum_topic_created": topic_created is not None,
        "forum_topic_edited": topic_edited is not None,
        "forum_topic_created_name": safe_attr(topic_created, "name") if topic_created else None,
        "forum_topic_edited_name": safe_attr(topic_edited, "name") if topic_edited else None,
        "service": safe_attr(message, "service") is not None or safe_attr(message, "action") is not None,
        "empty": bool(safe_attr(message, "empty")),
    }


async def collect_topics(client: Any, chat_id: int) -> dict[str, Any]:
    result: dict[str, Any] = {"supported": False, "topics": [], "error": None}
    try:
        from pyrogram.raw.functions.channels import GetForumTopics

        peer = await client.resolve_peer(chat_id)
        offset_topic = 0
        seen: set[int] = set()
        while True:
            page = await client.invoke(
                GetForumTopics(
                    channel=peer,
                    offset_date=0,
                    offset_id=0,
                    offset_topic=offset_topic,
                    limit=100,
                )
            )
            topics = getattr(page, "topics", None)
            if topics is None:
                raise RuntimeError("GetForumTopics response has no topics field")
            if not topics:
                break
            page_ids = {int(topic.id) for topic in topics}
            if not page_ids - seen:
                raise RuntimeError("GetForumTopics pagination did not advance")
            for topic in topics:
                seen.add(int(topic.id))
                result["topics"].append({
                    "id": int(topic.id),
                    "title": str(getattr(topic, "title", "")),
                    "closed": bool(getattr(topic, "closed", False)),
                    "hidden": bool(getattr(topic, "hidden", False)),
                })
            if len(topics) < 100:
                break
            next_offset = int(topics[-1].id)
            if next_offset == offset_topic:
                raise RuntimeError("GetForumTopics offset did not advance")
            offset_topic = next_offset
            await asyncio.sleep(0.5)
        result["supported"] = True
    except Exception as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"
    return result


async def run(args: argparse.Namespace) -> int:
    load_dotenv()
    api_id_text = os.getenv("API_ID", "").strip()
    api_hash = os.getenv("API_HASH", "").strip()
    if not api_id_text.isdigit() or not api_hash:
        raise RuntimeError("В .env должны быть заданы API_ID и API_HASH")

    # Dedicated location: never opens or reuses the production STRING_SESSION.
    session_dir = Path(args.session_dir).expanduser()
    session_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(session_dir, 0o700)
    os.umask(0o077)

    import pyrogram
    from pyrogram import Client
    from pyrogram.errors import FloodWait

    client = Client(
        name="voron_pyrofork_test",
        api_id=int(api_id_text),
        api_hash=api_hash,
        workdir=str(session_dir),
        no_updates=True,
    )

    report: dict[str, Any] = {
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "library": "pyrofork",
        "library_version": getattr(pyrogram, "__version__", "unknown"),
        "python_version": sys.version,
        "chat_id_requested": args.chat_id,
        "read_only": True,
        "media_downloads": 0,
        "messages_sent": 0,
        "messages": [],
        "scan_error": None,
    }

    try:
        print("Подключаю Pyrofork. При первом запуске потребуется отдельная авторизация.")
        await client.start()
        chat = await client.get_chat(args.chat_id)
        report["chat"] = {
            "id": safe_attr(chat, "id"),
            "title": safe_attr(chat, "title"),
            "type": str(safe_attr(chat, "type")),
            "is_forum": safe_attr(chat, "is_forum"),
        }
        report["topics"] = await collect_topics(client, args.chat_id)

        print(f"Чат: {report['chat']['title']!r}; форум: {report['chat']['is_forum']}")
        print("Читаю историю; содержимое текстов и файлов не сохраняется.")

        try:
            async for message in client.get_chat_history(args.chat_id):
                report["messages"].append(message_record(message))
                count = len(report["messages"])
                if count % 500 == 0:
                    print(f"Обработано сообщений: {count}")
                if args.max_messages and count >= args.max_messages:
                    report["truncated"] = True
                    break
        except FloodWait as exc:
            report["scan_error"] = f"FloodWait: Telegram requested {exc.value} seconds"
        except Exception as exc:
            report["scan_error"] = f"{type(exc).__name__}: {exc}"

    finally:
        if client.is_connected:
            await client.stop()

    records = report["messages"]
    file_counts: Counter[str] = Counter()
    media_counts: Counter[str] = Counter()
    for item in records:
        for name in item["file_attributes"]:
            file_counts[name] += 1
        media_counts[item["media"] or "none"] += 1

    report["summary"] = {
        "messages_read": len(records),
        "messages_with_downloadable_file": sum(bool(item["has_downloadable_file"]) for item in records),
        "web_page_only_messages": sum(bool(item["web_page_only"]) for item in records),
        "service_messages": sum(bool(item["service"]) for item in records),
        "topic_root_messages": sum(bool(item["forum_topic_created"]) for item in records),
        "file_attribute_counts": dict(file_counts),
        "media_type_counts": dict(media_counts),
        "truncated": bool(report.get("truncated", False)),
    }
    report["finished_at_utc"] = datetime.now(timezone.utc).isoformat()

    output = Path(args.output).expanduser()
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    os.chmod(output, 0o600)

    print("\nИтог:")
    print(json.dumps(report["summary"], ensure_ascii=False, indent=2))
    print(f"Отчёт: {output}")
    if report["scan_error"]:
        print(f"Сканирование завершилось с ошибкой: {report['scan_error']}")
        return 2
    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Read-only Pyrofork history diagnostic")
    parser.add_argument("--chat-id", type=int, default=DEFAULT_CHAT_ID)
    parser.add_argument("--max-messages", type=int, default=10000,
                        help="Maximum number of messages; 0 means no limit")
    parser.add_argument("--session-dir", default="~/.local/share/tg2ya-pyrofork",
                        help="Dedicated Pyrofork session directory")
    parser.add_argument("--output", default=None, help="JSON report path")
    args = parser.parse_args()
    if args.max_messages < 0:
        parser.error("--max-messages must be >= 0")
    if args.output is None:
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        args.output = f"voron_pyrofork_{stamp}.json"
    return args


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(run(parse_args())))
    except KeyboardInterrupt:
        raise SystemExit("Остановлено пользователем")
