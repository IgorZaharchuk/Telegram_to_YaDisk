"""Manual, verified SQLite database snapshots for the web panel."""
from __future__ import annotations

__version__ = "0.21.0"

import asyncio
import hashlib
import logging
import os
import re
import sqlite3
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import requests

from yandex_uploader import YandexUploader, calculate_file_hash

logger = logging.getLogger(__name__)

BACKUP_PATTERN = re.compile(r"^db_\d{8}T\d{6}Z_[0-9a-f]{64}\.sqlite3$")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _make_snapshot(db_path: Path, target: Path) -> None:
    if not db_path.is_file():
        raise FileNotFoundError(f"SQLite database not found: {db_path}")

    source_uri = db_path.resolve().as_uri() + "?mode=ro"
    source = sqlite3.connect(source_uri, uri=True, timeout=30)
    try:
        destination = sqlite3.connect(str(target), timeout=30)
    except BaseException:
        source.close()
        raise
    try:
        source.execute("PRAGMA busy_timeout=30000")
        destination.execute("PRAGMA busy_timeout=30000")
        source.backup(destination, pages=256, sleep=0.1)

        result = destination.execute("PRAGMA integrity_check").fetchone()
        if not result or result[0] != "ok":
            raise sqlite3.DatabaseError(
                f"Snapshot integrity_check failed: {result[0] if result else 'no result'}"
            )

        tables = {
            row[0] for row in destination.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        missing = {"files", "settings", "app_state"} - tables
        if missing:
            raise sqlite3.DatabaseError(
                "Snapshot is missing required tables: " + ", ".join(sorted(missing))
            )
    finally:
        try:
            destination.close()
        finally:
            source.close()


async def _upload_snapshot(
    local_path: Path, token: str, remote_dir: str
) -> None:
    uploader = YandexUploader({
        "token": token,
        "base_path": remote_dir,
        "min_free_space_mb": 0,
        "max_concurrent_uploads": 1,
        "upload_timeout": 120,
    })
    if not await uploader.connect():
        raise RuntimeError("Не удалось подключиться к Яндекс.Диску")
    try:
        remote_exists, remote_size, remote_md5 = await uploader.file_exists(
            remote_dir, local_path.name
        )
        local_md5 = await asyncio.to_thread(calculate_file_hash, str(local_path))
        if not local_md5:
            raise RuntimeError("Не удалось вычислить MD5 локальной копии")
        if not (
            remote_exists
            and remote_size == local_path.stat().st_size
            and remote_md5
            and remote_md5.lower() == local_md5.lower()
        ):
            result = await uploader.upload(
                str(local_path),
                remote_dir,
                filename=local_path.name,
                check_exists=False,
                force=True,
            )
            if not result.success:
                raise RuntimeError(result.error or "Не удалось загрузить копию")
    finally:
        await uploader.disconnect()


def _remote_backup_files(token: str, remote_dir: str) -> list[dict[str, Any]]:
    headers = {"Authorization": f"OAuth {token}"}
    items: list[dict[str, Any]] = []
    offset = 0
    while True:
        response = requests.get(
            "https://cloud-api.yandex.net/v1/disk/resources",
            headers=headers,
            params={"path": remote_dir, "limit": 1000, "offset": offset},
            timeout=30,
        )
        if response.status_code == 404:
            return []
        response.raise_for_status()
        page = response.json().get("_embedded", {}).get("items", [])
        items.extend(
            item for item in page
            if item.get("type") == "file"
            and BACKUP_PATTERN.fullmatch(item.get("name", ""))
        )
        if len(page) < 1000:
            return items
        offset += len(page)


def _prune_remote(token: str, remote_dir: str, keep_count: int) -> None:
    items = sorted(_remote_backup_files(token, remote_dir), key=lambda item: item["name"])
    headers = {"Authorization": f"OAuth {token}"}
    for item in items[:-keep_count]:
        response = requests.delete(
            "https://cloud-api.yandex.net/v1/disk/resources",
            headers=headers,
            params={"path": item["path"], "permanently": "true"},
            timeout=30,
        )
        if response.status_code not in (200, 202, 204):
            response.raise_for_status()
            raise RuntimeError(
                f"Не удалось удалить старую копию на Яндекс.Диске: {item['name']}"
            )


def _prune_local(backup_dir: Path, keep_count: int) -> None:
    files = sorted(
        (path for path in backup_dir.iterdir()
         if path.is_file() and BACKUP_PATTERN.fullmatch(path.name)),
        key=lambda path: path.name,
    )
    for path in files[:-keep_count]:
        path.unlink()


def cleanup_stale_temporary_backups(backup_dir: str | os.PathLike[str]) -> int:
    """Remove abandoned snapshot temp files while the caller holds the backup lock."""
    directory = Path(backup_dir)
    if not directory.is_dir():
        return 0

    removed = 0
    for path in directory.glob(".db_backup_*.tmp"):
        try:
            if path.is_file() and not path.is_symlink():
                path.unlink()
                removed += 1
        except OSError:
            logger.warning("Не удалось удалить временный файл резервной копии: %s", path, exc_info=True)
    return removed


def local_backup_count(backup_dir: Path) -> int:
    """Return the number of retained, valid local database snapshots."""
    if not backup_dir.is_dir():
        return 0
    return sum(
        1 for path in backup_dir.iterdir()
        if path.is_file() and BACKUP_PATTERN.fullmatch(path.name)
    )


def latest_local_backup(backup_dir: Path) -> Path | None:
    if not backup_dir.is_dir():
        return None
    files = sorted(
        (path for path in backup_dir.iterdir()
         if path.is_file() and BACKUP_PATTERN.fullmatch(path.name)),
        key=lambda path: path.name,
    )
    return files[-1] if files else None


def create_database_backup(
    db_path: str | os.PathLike[str],
    backup_dir: str | os.PathLike[str],
    token: str,
    remote_dir: str,
    keep_count: int = 10,
    progress_callback: Callable[[str, str], None] | None = None,
) -> dict[str, Any]:
    """Create a consistent local snapshot, upload and verify it, then prune old copies."""
    if not 1 <= int(keep_count) <= 50:
        raise ValueError("Количество копий должно быть от 1 до 50")
    database = Path(db_path)
    destination_dir = Path(backup_dir)
    destination_dir.mkdir(parents=True, exist_ok=True)

    fd, temporary_name = tempfile.mkstemp(
        prefix=".db_backup_", suffix=".tmp", dir=str(destination_dir)
    )
    os.close(fd)
    temporary = Path(temporary_name)

    def notify(stage: str, message: str) -> None:
        if progress_callback is not None:
            try:
                progress_callback(stage, message)
            except Exception:
                logger.exception("Не удалось обновить статус резервной копии БД")

    try:
        notify("snapshot", "Создание и проверка снимка базы данных")
        _make_snapshot(database, temporary)
        digest = _sha256(temporary)
        existing = next(
            (
                path for path in destination_dir.iterdir()
                if path.is_file()
                and not path.is_symlink()
                and BACKUP_PATTERN.fullmatch(path.name)
                and path.name.endswith(f"_{digest}.sqlite3")
                and _sha256(path) == digest
            ),
            None,
        )
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        snapshot = destination_dir / f"db_{timestamp}_{digest}.sqlite3"
        if existing:
            temporary.unlink(missing_ok=True)
            if existing != snapshot:
                while snapshot.exists():
                    timestamp_value = datetime.strptime(
                        timestamp, "%Y%m%dT%H%M%SZ"
                    ).replace(tzinfo=timezone.utc)
                    timestamp = (timestamp_value.replace(microsecond=0)
                                 + timedelta(seconds=1)
                                 ).strftime("%Y%m%dT%H%M%SZ")
                    snapshot = destination_dir / f"db_{timestamp}_{digest}.sqlite3"
                os.replace(existing, snapshot)
            created = False
        else:
            while snapshot.exists():
                timestamp_value = datetime.strptime(
                    timestamp, "%Y%m%dT%H%M%SZ"
                ).replace(tzinfo=timezone.utc)
                timestamp = (timestamp_value + timedelta(seconds=1)).strftime(
                    "%Y%m%dT%H%M%SZ"
                )
                snapshot = destination_dir / f"db_{timestamp}_{digest}.sqlite3"
            os.replace(temporary, snapshot)
            created = True

        # Keep the verified local snapshot even when Yandex credentials or
        # connectivity are unavailable; never prune until remote verification.
        notify("upload", "Проверка и загрузка копии на Яндекс.Диск")
        if not token:
            raise RuntimeError(
                f"Локальная копия сохранена, но YA_DISK_TOKEN не задан: {snapshot}"
            )
        try:
            asyncio.run(_upload_snapshot(snapshot, token, remote_dir))
        except Exception as error:
            raise RuntimeError(
                f"Локальная копия сохранена, но загрузка на Яндекс.Диск не подтверждена: {snapshot}"
            ) from error

        warnings: list[str] = []
        notify("cleanup", "Очистка старых резервных копий")
        try:
            _prune_remote(token, remote_dir, int(keep_count))
        except Exception as error:
            logger.warning("Не удалось очистить старые копии на Яндекс.Диске: %s", error)
            warnings.append("Не удалось очистить старые копии на Яндекс.Диске")
        try:
            _prune_local(destination_dir, int(keep_count))
        except OSError as error:
            logger.warning("Не удалось очистить старые локальные копии: %s", error)
            warnings.append("Не удалось очистить старые локальные копии")

        return {
            "created": created,
            "sha256": digest,
            "local_path": str(snapshot),
            "filename": snapshot.name,
            "size": snapshot.stat().st_size,
            "warnings": warnings,
        }
    finally:
        temporary.unlink(missing_ok=True)
