#!/usr/bin/env python3
"""Read-only, resumable per-topic Pyrofork diagnostic.

Uses the existing STRING_SESSION in memory. It sends nothing and downloads no
media. Raw GetReplies pages are limited to 100 messages and checkpointed.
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
PAGE_SIZE = 100
MAX_FLOOD_WAIT_SECONDS = 60


def attr(obj: Any, name: str, default: Any = None) -> Any:
    try:
        return getattr(obj, name, default)
    except Exception:
        return default


def raw_media_info(message: Any) -> dict[str, Any]:
    media = attr(message, "media")
    if media is None:
        return {"constructor": None, "file_candidate": False}
    kind = type(media).__name__
    result: dict[str, Any] = {
        "constructor": kind,
        "file_candidate": kind in {"MessageMediaPhoto", "MessageMediaDocument"},
    }
    if kind == "MessageMediaDocument":
        doc = attr(media, "document")
        result["document"] = {
            "constructor": type(doc).__name__ if doc is not None else None,
            "id": attr(doc, "id"),
            "size": attr(doc, "size"),
            "mime_type": attr(doc, "mime_type"),
            "dc_id": attr(doc, "dc_id"),
            "attributes": [],
        }
        for item in attr(doc, "attributes", []) or []:
            item_kind = type(item).__name__
            entry: dict[str, Any] = {"constructor": item_kind}
            for field in ("file_name", "w", "h", "duration", "supports_streaming",
                          "round_message", "voice", "video", "sticker"):
                value = attr(item, field)
                if value not in (None, False):
                    entry[field] = value
            result["document"]["attributes"].append(entry)
    elif kind == "MessageMediaPhoto":
        photo = attr(media, "photo")
        sizes = []
        for item in attr(photo, "sizes", []) or []:
            sizes.append({
                "constructor": type(item).__name__,
                "w": attr(item, "w"),
                "h": attr(item, "h"),
                "size": attr(item, "size"),
            })
        result["photo"] = {
            "constructor": type(photo).__name__ if photo is not None else None,
            "id": attr(photo, "id"),
            "sizes": sizes,
        }
    return result


def message_record(message: Any, topic_id: int) -> dict[str, Any]:
    date = attr(message, "date")
    media = raw_media_info(message)
    return {
        "id": int(attr(message, "id", 0) or 0),
        "topic_id": topic_id,
        "date": date.isoformat() if hasattr(date, "isoformat") else str(date) if date else None,
        "constructor": type(message).__name__,
        "reply_to": attr(attr(message, "reply_to"), "reply_to_msg_id"),
        "media": media,
    }


def save_checkpoint(path: Path, state: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(state, ensure_ascii=False, indent=2, default=str) + "\n",
                    encoding="utf-8")
    os.chmod(temp, 0o600)
    temp.replace(path)
    os.chmod(path, 0o600)


class FloodWaitLimitExceeded(Exception):
    def __init__(self, seconds: int, label: str) -> None:
        self.seconds = seconds
        self.label = label
        super().__init__(f"FloodWait {seconds} сек. в {label}; лимит ожидания {MAX_FLOOD_WAIT_SECONDS} сек.")


async def with_floodwait_retry(operation: Any, flood_wait_type: Any, label: str) -> Any:
    while True:
        try:
            return await operation()
        except flood_wait_type as exc:
            seconds = int(attr(exc, "value", 0) or 1)
            if seconds > MAX_FLOOD_WAIT_SECONDS:
                raise FloodWaitLimitExceeded(seconds, label) from exc
            print(f"FloodWait в {label}: пауза {seconds} сек., затем продолжаю.")
            await asyncio.sleep(seconds + 1)


async def run(args: argparse.Namespace) -> int:
    load_dotenv()
    api_id_text = os.getenv("API_ID", "").strip()
    api_hash = os.getenv("API_HASH", "").strip()
    session_string = os.getenv("STRING_SESSION", "").strip()
    if not api_id_text.isdigit() or not api_hash or not session_string:
        raise RuntimeError("В .env должны быть заданы API_ID, API_HASH и STRING_SESSION")

    import pyrogram
    from pyrogram import Client
    from pyrogram.errors import FloodWait
    from pyrogram import types
    from pyrogram.raw.functions.messages import GetForumTopics, GetReplies

    checkpoint = Path(args.checkpoint).expanduser()
    if args.resume:
        if not checkpoint.is_file():
            raise RuntimeError(f"Файл checkpoint не найден: {checkpoint}")
        state = json.loads(checkpoint.read_text(encoding="utf-8"))
        state["errors"] = [
            item for item in state.get("errors", [])
            if item.get("error") not in {"FloodWait", "FloodWaitLimitExceeded"}
        ]
        if int(state.get("chat_id", 0)) != args.chat_id:
            raise RuntimeError("Checkpoint относится к другому chat_id")
    else:
        if checkpoint.exists():
            raise RuntimeError(
                f"Checkpoint уже существует: {checkpoint}. Для продолжения добавьте --resume "
                "или укажите новый --checkpoint."
            )
        state = {
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "chat_id": args.chat_id,
            "library": "pyrofork",
            "library_version": getattr(pyrogram, "__version__", "unknown"),
            "page_size": PAGE_SIZE,
            "topics": [],
            "topic_progress": {},
            "messages": {},
            "errors": [],
            "complete": False,
        }

    client = Client(
        name="voron_pyrofork_topics_test",
        api_id=int(api_id_text),
        api_hash=api_hash,
        session_string=session_string,
        workdir=str(Path(args.workdir).resolve()),
        no_updates=True,
    )
    stopped_for_flood = False
    try:
        print("Подключаю Pyrofork с существующей STRING_SESSION.")
        await with_floodwait_retry(client.start, FloodWait, "подключении")
        chat = await with_floodwait_retry(
            lambda: client.get_chat(args.chat_id), FloodWait, "получении чата"
        )
        state["chat"] = {
            "id": attr(chat, "id"),
            "title": attr(chat, "title"),
            "type": str(attr(chat, "type")),
            "is_forum": attr(chat, "is_forum"),
        }

        if not state["topics"]:
            print("Получаю список тем через raw messages.GetForumTopics().")
            peer = await with_floodwait_retry(
                lambda: client.resolve_peer(args.chat_id), FloodWait, "получении peer"
            )
            topics = []
            offset_date = 0
            offset_id = 0
            offset_topic = 0
            while True:
                result = await with_floodwait_retry(
                    lambda: client.invoke(GetForumTopics(
                        peer=peer,
                        offset_date=offset_date,
                        offset_id=offset_id,
                        offset_topic=offset_topic,
                        limit=100,
                    ), sleep_threshold=-1),
                    FloodWait,
                    "получении списка тем",
                )
                raw_topics = list(attr(result, "topics", []) or [])
                if not raw_topics:
                    break
                for raw_topic in raw_topics:
                    topic = types.ForumTopic._parse(raw_topic)
                    topics.append({
                        "id": int(topic.id),
                        "title": str(attr(topic, "title", "") or ""),
                        "closed": bool(attr(topic, "is_closed", attr(topic, "closed", False))),
                        "hidden": bool(attr(topic, "is_hidden", attr(topic, "hidden", False))),
                    })
                last_topic = raw_topics[-1]
                offset_date = int(attr(last_topic, "date", 0) or 0)
                offset_id = int(attr(last_topic, "top_message", 0) or 0)
                offset_topic = int(attr(last_topic, "id", 0) or 0)
                if len(raw_topics) < 100:
                    break
                if len(topics) % 100 == 0:
                    print(f"Найдено тем: {len(topics)}")
                await asyncio.sleep(args.delay)
            state["topics"] = topics
            save_checkpoint(checkpoint, state)
            print(f"Всего тем получено: {len(topics)}")

        peer = await with_floodwait_retry(
            lambda: client.resolve_peer(args.chat_id), FloodWait, "получении peer"
        )
        total_pages = 0
        for index, topic in enumerate(state["topics"], 1):
            topic_id = int(topic["id"])
            key = str(topic_id)
            progress = state["topic_progress"].setdefault(
                key, {"offset_id": 0, "complete": False, "pages": 0, "messages": 0}
            )
            if progress["complete"]:
                continue
            if topic_id == 1:
                progress["complete"] = True
                progress["skipped"] = "General topic: messages are covered by global chat history, not a normal reply thread"
                state["general_topic_note"] = "General topic (id=1) skipped in GetReplies; use the full-history diagnostic report for its messages."
                save_checkpoint(checkpoint, state)
                continue

            print(f"[{index}/{len(state['topics'])}] Тема {topic_id}: {topic['title']!r}")
            seen_page_cursors: set[int] = set()
            while True:
                page = await with_floodwait_retry(
                    lambda: client.invoke(GetReplies(
                        peer=peer,
                        msg_id=topic_id,
                        offset_id=int(progress["offset_id"]),
                        offset_date=0,
                        add_offset=0,
                        limit=PAGE_SIZE,
                        max_id=0,
                        min_id=0,
                        hash=0,
                    )),
                    FloodWait,
                    f"чтении темы {topic_id}",
                )
                # Pace every GetReplies request, including short/empty final pages
                # and the transition between topics, not only full 100-message pages.
                await asyncio.sleep(args.delay)
                raw_messages = list(attr(page, "messages", []) or [])
                if not raw_messages:
                    progress["complete"] = True
                    save_checkpoint(checkpoint, state)
                    break

                ids = []
                for message in raw_messages:
                    record = message_record(message, topic_id)
                    message_id = record["id"]
                    if message_id:
                        ids.append(message_id)
                        state["messages"][str(message_id)] = record

                new_offset = min(ids) if ids else 0
                if not new_offset or new_offset == int(progress["offset_id"]) or new_offset in seen_page_cursors:
                    state["errors"].append({
                        "topic_id": topic_id,
                        "error": "Pagination cursor did not advance",
                        "last_offset_id": progress["offset_id"],
                    })
                    progress["complete"] = False
                    save_checkpoint(checkpoint, state)
                    break
                seen_page_cursors.add(new_offset)
                progress["offset_id"] = new_offset
                progress["pages"] += 1
                progress["messages"] = len({
                    mid for mid, record in state["messages"].items()
                    if int(record["topic_id"]) == topic_id
                })
                total_pages += 1
                save_checkpoint(checkpoint, state)

                if total_pages % 5 == 0:
                    print(f"  страниц: {progress['pages']}, сообщений темы: {progress['messages']}")
                if len(raw_messages) < PAGE_SIZE:
                    progress["complete"] = True
                    save_checkpoint(checkpoint, state)
                    break

        state["complete"] = all(
            bool(state["topic_progress"].get(str(topic["id"]), {}).get("complete"))
            for topic in state["topics"]
        )
    except FloodWaitLimitExceeded as exc:
        stopped_for_flood = True
        state["errors"].append({
            "error": "FloodWaitLimitExceeded",
            "wait_seconds": exc.seconds,
            "label": exc.label,
            "note": "Checkpoint сохранён; повторите запуск с --resume позже.",
        })
        print(f"FloodWait {exc.seconds} сек. в {exc.label}; лимит {MAX_FLOOD_WAIT_SECONDS} сек. Прерываю сканирование, checkpoint сохранён.")
    except FloodWait as exc:
        stopped_for_flood = True
        state["errors"].append({
            "error": "FloodWait",
            "wait_seconds": int(attr(exc, "value", 0) or 0),
            "note": "Необработанный FloodWait вне обёрнутых запросов",
        })
        print(f"Необработанный FloodWait: {attr(exc, 'value', '?')} сек.")
    except Exception as exc:
        state["errors"].append({"error": f"{type(exc).__name__}: {exc}"})
        print(f"Ошибка: {type(exc).__name__}: {exc}")
    finally:
        if client.is_connected:
            await client.stop()
        save_checkpoint(checkpoint, state)

    messages = list(state["messages"].values())
    media_counts = Counter(item["media"]["constructor"] or "none" for item in messages)
    file_candidates = [item for item in messages if item["media"]["file_candidate"]]
    topic_summaries = []
    for topic in state["topics"]:
        topic_id = int(topic["id"])
        rows = [item for item in messages if int(item["topic_id"]) == topic_id]
        topic_summaries.append({
            "id": topic_id,
            "title": topic["title"],
            "messages": len(rows),
            "file_candidates": sum(bool(item["media"]["file_candidate"]) for item in rows),
            "complete": bool(state["topic_progress"].get(str(topic_id), {}).get("complete")),
            "skipped": state["topic_progress"].get(str(topic_id), {}).get("skipped"),
        })

    report = {
        "created_at_utc": state["created_at_utc"],
        "finished_at_utc": datetime.now(timezone.utc).isoformat(),
        "chat": state.get("chat"),
        "library": state["library"],
        "library_version": state["library_version"],
        "read_only": True,
        "messages_sent": 0,
        "media_downloads": 0,
        "topics_count": len(state["topics"]),
        "topics_complete": sum(item["complete"] for item in topic_summaries),
        "messages_unique": len(messages),
        "messages_with_file_media": len(file_candidates),
        "raw_media_constructor_counts": dict(media_counts),
        "topics": topic_summaries,
        "general_topic_note": state.get("general_topic_note"),
        "errors": state["errors"],
        "complete": state["complete"],
        "checkpoint": str(checkpoint),
        "messages": sorted(messages, key=lambda item: item["id"]),
    }
    output = Path(args.output).expanduser()
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n",
                      encoding="utf-8")
    os.chmod(output, 0o600)
    print("\nИтог:")
    print(json.dumps({k: report[k] for k in (
        "topics_count", "topics_complete", "messages_unique",
        "messages_with_file_media", "raw_media_constructor_counts", "complete"
    )}, ensure_ascii=False, indent=2))
    print(f"Checkpoint: {checkpoint}")
    print(f"Отчёт: {output}")
    return 2 if stopped_for_flood or state["errors"] else 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Resumable per-topic Pyrofork diagnostic")
    parser.add_argument("--chat-id", type=int, default=DEFAULT_CHAT_ID)
    parser.add_argument("--workdir", default="test")
    parser.add_argument("--checkpoint", default="test/reports/voron_topics_checkpoint.json")
    parser.add_argument("--resume", action="store_true",
                        help="Continue from an existing checkpoint")
    parser.add_argument("--output", default=None)
    parser.add_argument("--delay", type=float, default=2.0,
                        help="Pause after every GetReplies page (up to 100 messages), in seconds")
    args = parser.parse_args()
    if args.delay < 0:
        parser.error("--delay must be >= 0")
    if args.output is None:
        stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        args.output = f"test/reports/voron_topics_{stamp}.json"
    return args


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(run(parse_args())))
    except KeyboardInterrupt:
        raise SystemExit("Остановлено пользователем; используйте --resume с тем же checkpoint")
