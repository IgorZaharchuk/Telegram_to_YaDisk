#!/usr/bin/env python3
"""Read-only audit of Telegram forum file-to-topic/folder assignment on tg2ya.

Mirrors TelegramDownloader.get_topic_id_from_message() from telegram_client.py.
No messages are sent and no media is downloaded.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

BATCH_SIZE = 100
PAGE_DELAY = 2.0
FILE_FIELDS = ("photo", "video", "audio", "voice", "document", "animation", "sticker", "video_note")


def attr(obj: Any, name: str, default: Any = None) -> Any:
    try:
        return getattr(obj, name, default)
    except Exception:
        return default


def sanitize_name(name: str | None) -> str:
    """Exact copy of database._sanitize_name(), used for folder comparison."""
    if not name:
        return "general"
    name = re.sub(r"\\.{2,}", "_", name)
    name = re.sub(r'[<>:"/\\\\|?*]', "_", name)
    name = name.strip().replace(" ", "_")
    return re.sub(r"_+", "_", name)[:100]


def topic_id_from_message(message: Any, topic_roots: dict[int, str]) -> int:
    """Mirror TelegramDownloader.get_topic_id_from_message() exactly."""
    top_message_id = attr(message, "reply_to_top_message_id")
    if top_message_id:
        return int(top_message_id)
    reply_message_id = attr(message, "reply_to_message_id")
    if reply_message_id and int(reply_message_id) in topic_roots:
        return int(reply_message_id)
    message_id = attr(message, "id")
    if message_id is not None and int(message_id) in topic_roots:
        return int(message_id)
    if reply_message_id:
        return int(reply_message_id)
    return 0


def file_info(message: Any) -> tuple[list[str], str | None]:
    fields: list[str] = []
    filename = None
    for field in FILE_FIELDS:
        media = attr(message, field)
        if media is not None:
            fields.append(field)
            filename = filename or attr(media, "file_name")
    return fields, filename


async def retry_flood_wait(operation: Any, label: str) -> Any:
    from pyrogram.errors import FloodWait
    while True:
        try:
            return await operation()
        except FloodWait as exc:
            seconds = int(exc.value)
            print(f"{label}: FloodWait {seconds} сек.")
            if seconds > 60:
                raise
            await asyncio.sleep(seconds + 1)


async def load_topics(client: Any, chat_id: int) -> dict[int, str]:
    from pyrogram.raw.functions.messages import GetForumTopics
    peer = await client.resolve_peer(chat_id)
    topics: dict[int, str] = {}
    offset_topic = 0
    while True:
        page = await retry_flood_wait(
            lambda: client.invoke(GetForumTopics(
                peer=peer, offset_date=0, offset_id=0,
                offset_topic=offset_topic, limit=BATCH_SIZE,
            )),
            "GetForumTopics",
        )
        values = list(attr(page, "topics", []) or [])
        if not values:
            break
        new_ids = {int(attr(item, "id")) for item in values} - topics.keys()
        if not new_ids:
            raise RuntimeError("GetForumTopics pagination repeated without new topic IDs")
        for topic in values:
            topics[int(topic.id)] = str(attr(topic, "title") or f"Тема {topic.id}")
        if len(values) < BATCH_SIZE:
            break
        next_offset = int(values[-1].id)
        if next_offset == offset_topic:
            raise RuntimeError("GetForumTopics offset did not advance")
        offset_topic = next_offset
        await asyncio.sleep(PAGE_DELAY)
    return topics


async def scan_history(client: Any, chat_id: int, max_messages: int) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    offset_id = 0
    while True:
        page = []
        async for message in client.get_chat_history(chat_id, limit=BATCH_SIZE, offset_id=offset_id):
            page.append(message)
        if not page:
            break
        if offset_id and int(page[-1].id) >= offset_id:
            raise RuntimeError(f"History pagination did not advance: offset={offset_id}, last={page[-1].id}")
        for message in page:
            categories, filename = file_info(message)
            if categories:
                records.append({
                    "message_id": int(message.id),
                    "topic_id": None,
                    "topic_name": None,
                    "file_categories": categories,
                    "filename": filename,
                    "reply_to_message_id": attr(message, "reply_to_message_id"),
                    "reply_to_top_message_id": attr(message, "reply_to_top_message_id"),
                    "is_topic_root": False,
                    "date": attr(message, "date").isoformat() if hasattr(attr(message, "date"), "isoformat") else None,
                })
        print(f"История: прочитано сообщений {min(len(records) if False else 0, 0)}", end="\\r")
        if max_messages and sum(1 for _ in page) and (len(records) >= max_messages):
            break
        offset_id = int(page[-1].id)
        if len(page) < BATCH_SIZE:
            break
        await asyncio.sleep(PAGE_DELAY)
    return records


async def run(args: argparse.Namespace) -> int:
    load_dotenv()
    api_id = os.getenv("API_ID", "").strip()
    api_hash = os.getenv("API_HASH", "").strip()
    session = os.getenv("STRING_SESSION", "").strip()
    if not api_id.isdigit() or not api_hash or not session:
        raise RuntimeError("В .env должны быть заданы API_ID, API_HASH и STRING_SESSION")

    import pyrogram
    from pyrogram import Client

    client = Client(
        name="tg2ya_pyrofork_topic_folders",
        api_id=int(api_id),
        api_hash=api_hash,
        session_string=session,
        workdir=str(Path(args.workdir).resolve()),
        no_updates=True,
    )
    out_dir = Path(args.output_dir).expanduser()
    out_dir.mkdir(parents=True, exist_ok=True)
    try:
        print("Подключаюсь с существующей STRING_SESSION (только чтение).")
        await client.start()
        chat = await client.get_chat(args.chat_id)
        chat_name = str(attr(chat, "title") or str(args.chat_id))
        print(f"Чат: {chat_name!r}; загружаю список тем.")
        topic_roots = await load_topics(client, args.chat_id)
        print(f"Тем получено: {len(topic_roots)}")
        print("Читаю историю пачками по 100 сообщений; медиа не скачиваются.")
        messages = await scan_history(client, args.chat_id, args.max_messages)

        by_id = {item["message_id"]: item for item in messages}
        for item in messages:
            # Resolve from the live Pyrofork message object is required; see second pass below.
            pass

        # A second history pass assigns topics to every file using the exact production rule.
        # Keeping only file messages limits report size while preserving the original page cadence.
        assigned: list[dict[str, Any]] = []
        offset_id = 0
        read_count = 0
        while True:
            page = []
            async for message in client.get_chat_history(args.chat_id, limit=BATCH_SIZE, offset_id=offset_id):
                page.append(message)
            if not page:
                break
            for message in page:
                read_count += 1
                categories, filename = file_info(message)
                if not categories:
                    continue
                topic_id = topic_id_from_message(message, topic_roots)
                topic_name = topic_roots.get(topic_id, "общая тема" if topic_id == 0 else f"Тема {topic_id}")
                assigned.append({
                    "message_id": int(message.id),
                    "topic_id": topic_id,
                    "topic_name": topic_name,
                    "folder_name": sanitize_name(topic_name) if topic_id else "general",
                    "file_categories": categories,
                    "filename": filename,
                    "reply_to_message_id": attr(message, "reply_to_message_id"),
                    "reply_to_top_message_id": attr(message, "reply_to_top_message_id"),
                    "is_topic_root": int(message.id) == topic_id and topic_id in topic_roots,
                })
                if args.max_messages and read_count >= args.max_messages:
                    break
            print(f"  Прочитано сообщений: {read_count}; файлов: {len(assigned)}")
            if args.max_messages and read_count >= args.max_messages:
                break
            offset_id = int(page[-1].id)
            if len(page) < BATCH_SIZE:
                break
            await asyncio.sleep(PAGE_DELAY)

        grouped: dict[int, list[dict[str, Any]]] = defaultdict(list)
        for item in assigned:
            grouped[item["topic_id"]].append(item)
        topic_rows = []
        for topic_id, title in sorted(topic_roots.items()):
            items = sorted(grouped.get(topic_id, []), key=lambda x: x["message_id"])
            first = items[0] if items else None
            topic_rows.append({
                "topic_id": topic_id,
                "topic_name": title,
                "folder_name": sanitize_name(title),
                "file_count": len(items),
                "first_file": first,
                "first_message_is_topic_root": bool(first and first["is_topic_root"]),
                "message_ids": [item["message_id"] for item in items],
            })
        unassigned = sorted(grouped.get(0, []), key=lambda x: x["message_id"])
        unknown_topics = sorted(tid for tid in grouped if tid not in topic_roots and tid != 0)
        folder_counts = Counter(item["folder_name"] for item in assigned)
        duplicate_folder_names: dict[str, list[int]] = defaultdict(list)
        for topic_id, title in topic_roots.items():
            duplicate_folder_names[sanitize_name(title)].append(topic_id)

        report = {
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "library": "pyrofork",
            "library_version": getattr(pyrogram, "__version__", "unknown"),
            "chat_id": args.chat_id,
            "chat_name": chat_name,
            "batch_size": BATCH_SIZE,
            "delay_between_batches_seconds": PAGE_DELAY,
            "read_only": True,
            "telegram_messages_sent": 0,
            "media_downloads": 0,
            "topics_count": len(topic_roots),
            "messages_read": read_count,
            "file_messages_found": len(assigned),
            "file_count_by_category": dict(Counter(category for item in assigned for category in item["file_categories"])),
            "folder_distribution": dict(folder_counts),
            "topics": topic_rows,
            "unassigned_general_files": unassigned,
            "unknown_topic_ids": unknown_topics,
            "duplicate_sanitized_folder_names": {
                name: ids for name, ids in duplicate_folder_names.items() if len(ids) > 1
            },
            "first_file_checks": {
                "topics_with_files": sum(bool(row["file_count"]) for row in topic_rows),
                "topics_without_files": sum(not row["file_count"] for row in topic_rows),
                "topic_root_is_first_file_count": sum(row["first_message_is_topic_root"] for row in topic_rows),
                "first_file_details": [
                    {"topic_id": row["topic_id"], **row["first_file"]}
                    for row in topic_rows if row["first_file"]
                ],
            },
            "assignment_rule": "Exact mirror of TelegramDownloader.get_topic_id_from_message() in telegram_client.py",
        }
        output = out_dir / f"tg2ya_pyrofork_topic_folders_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        temp = output.with_suffix(output.suffix + ".tmp")
        temp.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\\n", encoding="utf-8")
        os.chmod(temp, 0o600)
        temp.replace(output)
        os.chmod(output, 0o600)
        print("\\nИтог:")
        print(json.dumps({k: v for k, v in report.items() if k != "topics"}, ensure_ascii=False, indent=2))
        print(f"Полный отчёт: {output}")
        return 0
    finally:
        if client.is_connected:
            await client.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Read-only tg2ya topic/folder assignment audit")
    parser.add_argument("--chat-id", type=int, default=-1003898667691)
    parser.add_argument("--max-messages", type=int, default=0, help="0 = full history")
    parser.add_argument("--workdir", default="test")
    parser.add_argument("--output-dir", default="test/reports")
    return parser.parse_args()


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(run(parse_args())))
    except KeyboardInterrupt:
        raise SystemExit("Остановлено пользователем")
