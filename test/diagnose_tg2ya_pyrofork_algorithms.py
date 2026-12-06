#!/usr/bin/env python3
"""Read-only comparison of Pyrofork history scanning algorithms.

Uses the existing STRING_SESSION. No messages are sent and no media is downloaded.
Only message IDs and media metadata/classification are written to local reports.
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

BATCH_SIZE = 100
PAGE_DELAY = 2.0
FILE_FIELDS = ("photo", "video", "audio", "voice", "document", "animation", "sticker", "video_note")


def attr(obj: Any, name: str, default: Any = None) -> Any:
    try:
        return getattr(obj, name, default)
    except Exception:
        return default


def high_level_record(message: Any) -> dict[str, Any]:
    present = [name for name in FILE_FIELDS if attr(message, name) is not None]
    details: dict[str, dict[str, Any]] = {}
    for name in present:
        media = attr(message, name)
        details[name] = {
            "file_size": attr(media, "file_size"),
            "file_name": attr(media, "file_name"),
            "mime_type": attr(media, "mime_type"),
        }
    date = attr(message, "date")
    return {
        "id": attr(message, "id"),
        "raw_type": type(message).__name__,
        "media": type(attr(message, "media")).__name__ if attr(message, "media") is not None else None,
        "file_attributes": present,
        "file_details": details,
        "service": attr(message, "service") is not None or attr(message, "action") is not None,
        "date": date.isoformat() if hasattr(date, "isoformat") else None,
    }


def raw_record(message: Any) -> dict[str, Any]:
    media = attr(message, "media")
    media_type = type(media).__name__ if media is not None else None
    attrs = attr(attr(media, "document"), "attributes", []) or []
    attribute_types = [type(item).__name__ for item in attrs]
    filename = next((attr(item, "file_name") for item in attrs if attr(item, "file_name")), None)
    mime = attr(attr(media, "document"), "mime_type")
    size = attr(attr(media, "document"), "size")
    categories: list[str] = []
    normalized_categories: list[str] = []
    if media_type == "MessageMediaPhoto":
        categories.append("photo")
        normalized_categories.append("photo")
    elif media_type == "MessageMediaDocument":
        categories.append("document")
        video_attr = next((item for item in attrs if type(item).__name__ == "DocumentAttributeVideo"), None)
        audio_attr = next((item for item in attrs if type(item).__name__ == "DocumentAttributeAudio"), None)
        if video_attr is not None or (mime or "").startswith("video/"):
            categories.append("video")
        if audio_attr is not None or (mime or "").startswith("audio/"):
            categories.append("audio")
        if "DocumentAttributeAnimated" in attribute_types:
            categories.append("animation")
        if "DocumentAttributeSticker" in attribute_types:
            categories.append("sticker")

        # Match Pyrofork's high-level mutually exclusive media properties.
        # MIME alone does not make a document a video: the video attribute does.
        if "DocumentAttributeAnimated" in attribute_types:
            normalized_categories.append("animation")
        elif "DocumentAttributeSticker" in attribute_types:
            normalized_categories.append("sticker")
        elif video_attr is not None:
            normalized_categories.append(
                "video_note" if bool(attr(video_attr, "round_message", False)) else "video"
            )
        elif audio_attr is not None:
            normalized_categories.append("voice" if bool(attr(audio_attr, "voice", False)) else "audio")
        else:
            normalized_categories.append("document")
    return {
        "id": attr(message, "id"),
        "raw_type": type(message).__name__,
        "media": media_type,
        "raw_categories": categories,
        "normalized_categories": normalized_categories,
        "mime_type": mime,
        "file_name": filename,
        "file_size": size,
        "document_attribute_types": attribute_types,
        "service": type(message).__name__ != "Message",
    }


def summary(records: list[dict[str, Any]], field: str) -> dict[str, Any]:
    counts: Counter[str] = Counter()
    for item in records:
        values = item.get(field, [])
        for value in values:
            counts[str(value)] += 1
    return {
        "messages_read": len(records),
        "messages_with_file_candidate": sum(bool(item.get(field)) for item in records),
        "classification_counts": dict(counts),
        "unique_message_ids": len({item.get("id") for item in records if item.get("id") is not None}),
    }


def save_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    os.chmod(temp, 0o600)
    temp.replace(path)
    os.chmod(path, 0o600)


async def pause() -> None:
    await asyncio.sleep(PAGE_DELAY)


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


async def scan_high_level(client: Any, chat_id: int, max_messages: int, report_dir: Path) -> dict[str, Any]:
    print("\nАлгоритм A: Pyrofork get_chat_history(), локальные пачки по 100.")
    records: list[dict[str, Any]] = []
    batch: list[dict[str, Any]] = []
    error = None
    try:
        iterator = client.get_chat_history(chat_id)
        async for message in iterator:
            record = high_level_record(message)
            records.append(record)
            batch.append(record)
            if len(batch) == BATCH_SIZE:
                print(f"  A: прочитано {len(records)}")
                save_json(report_dir / "tg2ya_pyrofork_A_checkpoint.json", {
                    "algorithm": "get_chat_history", "chat_id": chat_id, "messages": records,
                })
                batch.clear()
                await pause()
            if max_messages and len(records) >= max_messages:
                break
        if batch:
            save_json(report_dir / "tg2ya_pyrofork_A_checkpoint.json", {
                "algorithm": "get_chat_history", "chat_id": chat_id, "messages": records,
            })
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
    return {"algorithm": "get_chat_history", "records": records, "error": error}


async def scan_raw(client: Any, chat_id: int, max_messages: int, report_dir: Path) -> dict[str, Any]:
    from pyrogram.raw.functions.messages import GetHistory

    print("\nАлгоритм B: raw MTProto messages.GetHistory(limit=100).")
    peer = await client.resolve_peer(chat_id)
    records: list[dict[str, Any]] = []
    seen: set[int] = set()
    offset_id = 0
    error = None
    try:
        while True:
            page = await retry_flood_wait(
                lambda: client.invoke(GetHistory(
                    peer=peer,
                    offset_id=offset_id,
                    offset_date=0,
                    add_offset=0,
                    limit=BATCH_SIZE,
                    max_id=0,
                    min_id=0,
                    hash=0,
                )),
                "B",
            )
            messages = list(attr(page, "messages", []) or [])
            if not messages:
                break
            page_ids = [int(mid) for mid in (attr(m, "id") for m in messages) if mid is not None]
            new_ids = [mid for mid in page_ids if mid not in seen]
            if not new_ids:
                raise RuntimeError("raw GetHistory pagination stopped advancing")
            for message in messages:
                mid = attr(message, "id")
                if mid is None or int(mid) in seen:
                    continue
                seen.add(int(mid))
                records.append(raw_record(message))
                if max_messages and len(records) >= max_messages:
                    break
            print(f"  B: прочитано {len(records)}")
            save_json(report_dir / "tg2ya_pyrofork_B_checkpoint.json", {
                "algorithm": "raw_GetHistory", "chat_id": chat_id, "messages": records,
            })
            if max_messages and len(records) >= max_messages:
                break
            if len(messages) < BATCH_SIZE:
                break
            next_offset = min(page_ids)
            if next_offset == offset_id:
                raise RuntimeError("raw GetHistory offset did not change")
            offset_id = next_offset
            await pause()
    except Exception as exc:
        error = f"{type(exc).__name__}: {exc}"
    return {"algorithm": "raw_GetHistory", "records": records, "error": error}


def classify_saved_raw_record(record: dict[str, Any], high_level: dict[str, Any] | None = None) -> tuple[list[str], list[str]]:
    """Classify a saved raw record without Telegram access.

    Older checkpoints did not persist round_message/voice flags. For those two
    subtypes only, use the matching high-level checkpoint as an explicit
    cross-reference and report that inference.
    """
    media = record.get("media")
    attrs = set(record.get("document_attribute_types", []))
    if media == "MessageMediaPhoto":
        return ["photo"], []
    if media != "MessageMediaDocument":
        return [], []

    high = set((high_level or {}).get("file_attributes", []))
    inferred: list[str] = []
    if "DocumentAttributeAnimated" in attrs:
        return ["animation"], inferred
    if "DocumentAttributeSticker" in attrs:
        return ["sticker"], inferred
    if "DocumentAttributeVideo" in attrs:
        if "video_note" in high:
            inferred.append("video_note_from_high_level_checkpoint")
            return ["video_note"], inferred
        return ["video"], inferred
    if "DocumentAttributeAudio" in attrs:
        if "voice" in high:
            inferred.append("voice_from_high_level_checkpoint")
            return ["voice"], inferred
        return ["audio"], inferred
    return ["document"], inferred


def run_offline_classification(args: argparse.Namespace) -> int:
    report_dir = Path(args.output_dir).expanduser()
    a_path = report_dir / "tg2ya_pyrofork_A_checkpoint.json"
    b_path = report_dir / "tg2ya_pyrofork_B_checkpoint.json"
    if not a_path.is_file() or not b_path.is_file():
        raise RuntimeError(
            "Для --offline-classify нужны оба checkpoint-файла A и B в "
            f"{report_dir}"
        )
    a_data = json.loads(a_path.read_text(encoding="utf-8"))
    b_data = json.loads(b_path.read_text(encoding="utf-8"))
    a_records = a_data.get("messages", [])
    b_records = b_data.get("messages", [])
    a_by_id = {item["id"]: item for item in a_records if item.get("id") is not None}
    b_by_id = {item["id"]: item for item in b_records if item.get("id") is not None}

    inferred_counts: Counter[str] = Counter()
    for item in b_records:
        normalized, inferred = classify_saved_raw_record(item, a_by_id.get(item.get("id")))
        item["normalized_categories"] = normalized
        inferred_counts.update(inferred)

    differences = []
    for message_id in sorted(a_by_id.keys() & b_by_id.keys()):
        expected = sorted(a_by_id[message_id].get("file_attributes", []))
        actual = sorted(b_by_id[message_id].get("normalized_categories", []))
        if expected != actual:
            differences.append({
                "id": message_id,
                "high_level": expected,
                "raw_normalized": actual,
                "mime_type": b_by_id[message_id].get("mime_type"),
                "document_attribute_types": b_by_id[message_id].get("document_attribute_types", []),
            })

    report = {
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "offline_only": True,
        "telegram_requests": 0,
        "chat_id": args.chat_id,
        "source_checkpoints": [str(a_path), str(b_path)],
        "algorithms": {
            "A": summary(a_records, "file_attributes"),
            "B_raw_overlapping": summary(b_records, "raw_categories"),
            "C_normalized": summary(b_records, "normalized_categories"),
        },
        "classification_comparison_A_vs_C": {
            "compared_message_ids": len(a_by_id.keys() & b_by_id.keys()),
            "different_count": len(differences),
            "first_30_differences": differences[:30],
            "subtypes_inferred_from_A_checkpoint": dict(inferred_counts),
        },
    }
    output = report_dir / f"tg2ya_pyrofork_offline_classification_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    save_json(output, report)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    print(f"Офлайн-отчёт: {output}")
    return 0


async def run(args: argparse.Namespace) -> int:
    if args.offline_classify:
        return run_offline_classification(args)

    load_dotenv()
    api_id = os.getenv("API_ID", "").strip()
    api_hash = os.getenv("API_HASH", "").strip()
    session = os.getenv("STRING_SESSION", "").strip()
    if not api_id.isdigit() or not api_hash or not session:
        raise RuntimeError("В .env должны быть заданы API_ID, API_HASH и STRING_SESSION")

    import pyrogram
    from pyrogram import Client

    client = Client(
        name="tg2ya_pyrofork_algorithms",
        api_id=int(api_id),
        api_hash=api_hash,
        session_string=session,
        workdir=str(Path(args.workdir).resolve()),
        no_updates=True,
    )
    out_dir = Path(args.output_dir).expanduser()
    report: dict[str, Any] = {
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "library": "pyrofork",
        "library_version": getattr(pyrogram, "__version__", "unknown"),
        "python_version": sys.version,
        "chat_id": args.chat_id,
        "batch_size": BATCH_SIZE,
        "delay_between_batches_seconds": PAGE_DELAY,
        "read_only": True,
        "media_downloads": 0,
        "messages_sent": 0,
    }
    try:
        print("Подключаюсь с существующей STRING_SESSION.")
        await client.start()
        chat = await client.get_chat(args.chat_id)
        report["chat"] = {
            "id": attr(chat, "id"),
            "title": attr(chat, "title"),
            "type": str(attr(chat, "type")),
            "is_forum": attr(chat, "is_forum"),
        }
        print(f"Чат: {report['chat']['title']!r} ({report['chat']['id']})")
        first = await scan_high_level(client, args.chat_id, args.max_messages, out_dir)
        second = await scan_raw(client, args.chat_id, args.max_messages, out_dir)
        report["algorithms"] = {
            "A": {"summary": summary(first["records"], "file_attributes"), "error": first["error"]},
            "B": {"summary": summary(second["records"], "raw_categories"), "error": second["error"]},
        }
        a_ids = {item["id"] for item in first["records"] if item.get("id") is not None}
        b_ids = {item["id"] for item in second["records"] if item.get("id") is not None}
        report["comparison"] = {
            "A_only_message_ids": sorted(a_ids - b_ids),
            "B_only_message_ids": sorted(b_ids - a_ids),
            "common_message_ids": len(a_ids & b_ids),
            "A_only_count": len(a_ids - b_ids),
            "B_only_count": len(b_ids - a_ids),
        }
        # Algorithm C is an offline reclassification of the same raw MTProto pages:
        # it separates photo/document/video/audio using raw media constructors and attributes.
        report["algorithms"]["C"] = {
            "algorithm": "offline_raw_media_attribute_classifier",
            "summary": summary(second["records"], "normalized_categories"),
            "raw_overlapping_category_counts": summary(second["records"], "raw_categories")["classification_counts"],
            "unsupported_media_count": sum(item.get("media") == "MessageMediaUnsupported" for item in second["records"]),
            "no_media_count": sum(item.get("media") is None for item in second["records"]),
        }
        a_by_id = {item["id"]: item for item in first["records"] if item.get("id") is not None}
        b_by_id = {item["id"]: item for item in second["records"] if item.get("id") is not None}
        classification_differences = []
        for message_id in sorted(a_by_id.keys() & b_by_id.keys()):
            expected = sorted(a_by_id[message_id].get("file_attributes", []))
            actual = sorted(b_by_id[message_id].get("normalized_categories", []))
            if expected != actual:
                classification_differences.append({
                    "id": message_id,
                    "high_level": expected,
                    "raw_normalized": actual,
                    "mime_type": b_by_id[message_id].get("mime_type"),
                    "document_attribute_types": b_by_id[message_id].get("document_attribute_types", []),
                })
        report["classification_comparison_A_vs_C"] = {
            "compared_message_ids": len(a_by_id.keys() & b_by_id.keys()),
            "different_count": len(classification_differences),
            "first_30_differences": classification_differences[:30],
        }
    finally:
        if client.is_connected:
            await client.stop()

    report["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
    output = out_dir / f"tg2ya_pyrofork_algorithms_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    save_json(output, report)
    print("\nИтог:")
    print(json.dumps(report, ensure_ascii=False, indent=2))
    print(f"Отчёт: {output}")
    return 2 if any(v.get("error") for v in report.get("algorithms", {}).values()) else 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Read-only Pyrofork algorithm comparison for tg2ya")
    parser.add_argument("--chat-id", type=int, default=-1003898667691)
    parser.add_argument("--max-messages", type=int, default=0, help="0 = full history")
    parser.add_argument("--workdir", default="test")
    parser.add_argument("--output-dir", default="test/reports")
    parser.add_argument(
        "--offline-classify",
        action="store_true",
        help="Classify existing A/B checkpoints only; makes no Telegram connection or requests",
    )
    args = parser.parse_args()
    if args.max_messages < 0:
        parser.error("--max-messages must be >= 0")
    return args


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(run(parse_args())))
    except KeyboardInterrupt:
        raise SystemExit("Остановлено пользователем")
