#!/usr/bin/env python3
"""
Система очередей - ОДНОРАЗОВЫЕ ВОРКЕРЫ, АТОМАРНЫЙ ЗАХВАТ, ВАЛИДАЦИЯ
ВЕРСИЯ 0.19.0 — SESSION_SKIPPED/COMPRESSED/ERRORS, КЭШ COUNTS, BATCH ЛИМИТ, ВЫВОД ЛОГА
"""

__version__ = "0.19.0"

import os
import asyncio
import logging
import time
import signal
import shutil
import json
from dataclasses import dataclass, field
from typing import Optional, Dict, List, Any, Set, Callable, Tuple
from enum import Enum
from pathlib import Path

from file_cleanup import cleanup_temp_files

from database import (
    DatabaseManager, get_db,
    STATE_NEW, STATE_SELECTED, STATE_UPLOADED, STATE_SKIPPED, STATE_ERROR, STATE_UNLOADED,
    STATUS_PENDING_CHECK, STATUS_PENDING_DOWNLOAD, STATUS_PENDING_COMPRESS,
    STATUS_PENDING_UPLOAD, STATUS_COMPLETED, STATUS_FAILED,
    build_local_path, build_compressed_path, fmt_size,
    calculate_md5, is_valid_image, is_valid_video
)

logger = logging.getLogger(__name__)


# =============================================================================
# КОНСТАНТЫ
# =============================================================================

STUCK_TASK_TIMEOUT = 1800  # 30 минут — задача считается зависшей
WORKER_SPAWN_DELAY = 0.5   # Задержка между созданием воркеров (увеличена для снижения холостых запусков)
POOL_MAINTAIN_INTERVAL = 3 # Интервал проверки пула (увеличен для стабильности)
MONITOR_INTERVAL = 10      # Интервал мониторинга ресурсов
CHECKPOINT_INTERVAL = 300  # Интервал checkpoint БД


class ProgressThrottle:
    """Ограничивает записи прогресса: 5% или 1 секунда, финал — один раз."""

    def __init__(self) -> None:
        self.last_percent = 0.0
        self.last_update = 0.0
        self.started = False
        self.finished = False

    def should_update(self, percent: float, now: Optional[float] = None) -> bool:
        if self.finished:
            return False

        if now is None:
            now = time.monotonic()
        final = percent >= 99.0
        if (
            not self.started
            or final
            or percent - self.last_percent >= 5.0
            or now - self.last_update >= 1.0
        ):
            self.started = True
            self.last_percent = percent
            self.last_update = now
            if final:
                self.finished = True
            return True
        return False


# =============================================================================
# ВСПОМОГАТЕЛЬНЫЕ СТРУКТУРЫ
# =============================================================================

class FileStatus(Enum):
    """Статусы обработки файла в очереди."""
    PENDING_CHECK = STATUS_PENDING_CHECK
    PENDING_DOWNLOAD = STATUS_PENDING_DOWNLOAD
    PENDING_COMPRESS = STATUS_PENDING_COMPRESS
    PENDING_UPLOAD = STATUS_PENDING_UPLOAD
    COMPLETED = STATUS_COMPLETED
    FAILED = STATUS_FAILED


@dataclass
class QueueItem:
    """Элемент очереди обработки."""
    chat_id: int
    message_id: int
    filename: str
    remote_dir: str
    message: Any = None
    status: FileStatus = FileStatus.PENDING_CHECK
    local_path: str = ""
    compressed_path: str = ""
    file_size: int = 0
    attempts: int = 0
    max_attempts: int = 3
    last_error: str = ""
    last_attempt_time: float = 0
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)
    metadata: dict = field(default_factory=dict)
    file_info: dict = field(default_factory=dict)

    @property
    def key(self) -> str:
        """Уникальный ключ элемента."""
        return f"{self.chat_id}:{self.message_id}"

    @property
    def topic_id(self) -> Optional[int]:
        """ID темы из метаданных."""
        return self.metadata.get('topic_id')

    def can_retry(self) -> bool:
        """Можно ли повторить попытку."""
        return self.attempts < self.max_attempts

    def get_retry_delay(self) -> float:
        """Задержка перед повторной попыткой."""
        return min(5 * (2 ** (self.attempts - 1)), 60.0)

    def is_retryable_error(self, error: str) -> bool:
        """Является ли ошибка повторяемой."""
        non_retryable = [
            "File not found", "Message not found", "MessageIdInvalid",
            "MessageEmpty", "Unauthorized", "Invalid token", "Access denied",
            "Permission denied", "PeerIdInvalid", "Chat not found",
            "Path not found", "Insufficient storage", "No space left",
            "Invalid/corrupted image file"
        ]
        error_lower = error.lower()
        if "message" in error_lower and "not found" in error_lower:
            return False
        return not any(non.lower() in error_lower for non in non_retryable)

    def record_attempt(self, error: str) -> None:
        """Записывает попытку обработки."""
        self.attempts += 1
        self.last_error = error
        self.last_attempt_time = time.time()

    def get_upload_path(self) -> str:
        """Возвращает путь файла для загрузки."""
        return self.compressed_path or self.local_path


@dataclass
class ValidationResult:
    """Результат валидации файла."""
    is_valid: bool
    reason: str = ""
    warning: str = ""
    can_retry: bool = True
    suggestion: Optional[str] = None
    details: dict = field(default_factory=dict)


# =============================================================================
# ПУЛ ОДНОРАЗОВЫХ ВОРКЕРОВ
# =============================================================================

class WorkerPool:
    """Пул одноразовых воркеров с автоматическим поддержанием размера."""

    def __init__(self, name: str, worker_factory: Callable,
                 min_workers: int = 1, max_workers: int = 5) -> None:
        """Инициализирует пул воркеров."""
        self.name = name
        self.worker_factory = worker_factory
        self.min = min_workers
        self.max = max_workers
        self.target = min_workers
        self.current = 0
        self.tasks: List[asyncio.Task] = []
        self.running = False
        self._maintainer: Optional[asyncio.Task] = None
        self._processed_count = 0
        self._lock = asyncio.Lock()
        self._last_adjust = 0.0
        logger.info(f"📊 {self.name}: пул {min_workers}-{max_workers}")

    async def start(self) -> None:
        """Запускает поддержание пула."""
        self.running = True
        self._maintainer = asyncio.create_task(self._maintain_pool())
        logger.info(f"✅ {self.name}: пул запущен (target={self.target})")

    async def stop(self) -> None:
        """Останавливает пул."""
        if not self.running:
            return

        logger.info(f"🛑 Останавливаю {self.name}...")
        self.running = False

        if self._maintainer:
            self._maintainer.cancel()
            try:
                await self._maintainer
            except asyncio.CancelledError:
                pass

        active = [t for t in self.tasks if not t.done()]
        if active:
            logger.info(f"   ⏳ Ожидание {len(active)} активных воркеров...")
            try:
                await asyncio.wait_for(
                    asyncio.gather(*active, return_exceptions=True),
                    timeout=30.0
                )
            except asyncio.TimeoutError:
                logger.warning("   ⚠️ Воркеры не завершились за 30с; отправляю отмену")
                for task in active:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*active, return_exceptions=True)

        logger.info(f"🛑 {self.name}: остановлен, обработано {self._processed_count} файлов")

    async def _maintain_pool(self) -> None:
        """Поддерживает целевое количество воркеров."""
        while self.running:
            try:
                alive = sum(1 for t in self.tasks if not t.done())

                for i in range(self.target - alive):
                    if not self.running:
                        break
                    worker_id = f"{self.name}_{int(time.time()*1000)}_{alive + i}"
                    task = asyncio.create_task(
                        self._run_one_worker(worker_id),
                        name=worker_id
                    )
                    async with self._lock:
                        self.tasks.append(task)
                        self.current = len([t for t in self.tasks if not t.done()])
                    await asyncio.sleep(WORKER_SPAWN_DELAY)

                async with self._lock:
                    self.tasks = [t for t in self.tasks if not t.done()]
                    self.current = len(self.tasks)

                await asyncio.sleep(POOL_MAINTAIN_INTERVAL)

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"❌ Ошибка поддержания пула {self.name}: {e}")
                await asyncio.sleep(5)

    async def _run_one_worker(self, worker_id: str) -> None:
        """Запускает один воркер для обработки одной задачи."""
        logger.debug(f"🚀 Воркер {worker_id} запущен")
        try:
            result = await self.worker_factory(worker_id)
            if result:  # Считаем только результативные запуски
                self._processed_count += 1
        except asyncio.CancelledError:
            logger.debug(f"🛑 Воркер {worker_id} отменен")
        except Exception as e:
            logger.error(f"❌ Воркер {worker_id} упал: {e}")
        finally:
            logger.debug(f"🏁 Воркер {worker_id} завершен")

    async def adjust(self, queue_size: int, cpu_percent: float) -> None:
        """Адаптирует целевое количество воркеров."""
        if not self.running:
            return

        now = time.time()
        new_target = self.target

        if self.name.lower() == 'check':
            if queue_size > self.target * 5 and self.target < self.max:
                new_target = min(self.max, self.target + 2)
            elif queue_size == 0 and self.target > self.min:
                new_target = max(self.min, self.target - 1)

        elif self.name.lower() == 'download':
            dl_limit = getattr(self, '_dl_limit', self.max)
            if queue_size > self.target * 3 and self.target < min(self.max, dl_limit):
                new_target = min(self.max, dl_limit, self.target + 1)
            elif queue_size <= 1 and self.target > self.min and now - self._last_adjust >= 60:
                new_target = max(self.min, self.target - 1)

        elif self.name.lower() == 'compress_photo':
            if cpu_percent > 60:
                new_target = self.min
            elif cpu_percent < 40 and queue_size > self.target * 3 and self.target < self.max:
                new_target = min(self.max, self.target + 1)
            elif queue_size == 0 and self.target > self.min:
                new_target = max(self.min, self.target - 1)

        elif self.name.lower() == 'compress_video':
            if cpu_percent > 50:
                new_target = self.min
            elif cpu_percent < 25 and queue_size >= 2 and self.target < self.max:
                new_target = min(self.max, self.target + 1)
            elif queue_size == 0 and self.target > self.min:
                new_target = max(self.min, self.target - 1)

        elif self.name.lower() == 'upload':
            if queue_size > self.target * 2 and self.target < self.max:
                new_target = min(self.max, self.target + 1)
            elif queue_size == 0 and self.target > self.min:
                new_target = max(self.min, self.target - 1)

        logger.debug(f"🔧 {self.name}: new={new_target} != target={self.target} = {new_target != self.target}, diff={now - self._last_adjust:.0f} >= 30 = {now - self._last_adjust >= 30}")
        if new_target != self.target and now - self._last_adjust >= 30:
            logger.info(
                f"🔄 {self.name}: target {self.target}→{new_target} "
                f"(очередь: {queue_size}, CPU: {cpu_percent:.0f}%)"
            )
            self.target = new_target
            self._last_adjust = now

    def add_processed(self, count: int = 1) -> None:
        """Добавляет количество обработанных файлов."""
        self._processed_count += count


# =============================================================================
# ОБРАБОТЧИК ФАЙЛОВ
# =============================================================================

class FileProcessor:
    """Обрабатывает один файл через стейт-машину: check → download → compress → upload."""

    def __init__(self, tg: Any, ya: Any, comp: Any, db: DatabaseManager,
                 download_dir: str, queue_system: 'QueueSystem') -> None:
        """Инициализирует процессор файлов."""
        self.tg = tg
        self.ya = ya
        self.comp = comp
        self.db = db
        self.download_dir = download_dir
        self.qs = queue_system
        self._chat_name_cache: Dict[int, str] = {}
        self._topic_name_cache: Dict[str, str] = {}

    # -------------------------------------------------------------------------
    # КЭШИРОВАНИЕ ИМЁН
    # -------------------------------------------------------------------------

    async def _get_chat_name(self, chat_id: int) -> str:
        """Возвращает имя чата с кэшированием."""
        if chat_id not in self._chat_name_cache:
            self._chat_name_cache[chat_id] = await self.db.get_chat_name(chat_id)
        return self._chat_name_cache[chat_id]

    async def _get_topic_name(self, chat_id: int, topic_id: Optional[int]) -> Optional[str]:
        """Возвращает имя темы с кэшированием."""
        if topic_id is None:
            return None
        cache_key = f"{chat_id}:{topic_id}"
        if cache_key not in self._topic_name_cache:
            topics = await self.db.get_topics(chat_id)
            for t in topics:
                if t['topic_id'] == topic_id:
                    self._topic_name_cache[cache_key] = t['topic_name']
                    break
            else:
                self._topic_name_cache[cache_key] = f"Тема {topic_id}"
        return self._topic_name_cache[cache_key]

    async def _get_names(self, item: QueueItem) -> Tuple[str, Optional[str]]:
        """Возвращает имена чата и темы."""
        chat_name = await self._get_chat_name(item.chat_id)
        topic_name = await self._get_topic_name(item.chat_id, item.topic_id) if item.topic_id else None
        return chat_name, topic_name

    async def _discard_if_unselected(self, item: QueueItem, worker_id: str) -> bool:
        """Атомарно завершает задание, если файл больше не выбран."""
        discarded = await self.db.discard_queue_item_if_unselected(
            item.chat_id, item.message_id, item.key, worker_id
        )
        if discarded:
            logger.info("⏭️ Задание отменено или уже потеряло владельца: %s", item.filename)
        return discarded

    async def _ensure_message_scoped_paths(self, item: QueueItem) -> bool:
        """Мигрирует незавершённые задания со старых общих локальных путей."""
        local_parts = Path(item.local_path).parts if item.local_path else ()
        has_chat_scope = (
            len(local_parts) >= 3
            and local_parts[-3].startswith(f"{item.chat_id}_")
        )
        has_message_scope = (
            bool(local_parts)
            and Path(item.local_path).name.startswith(f"{item.message_id}_")
        )
        compressed_parts = Path(item.compressed_path).parts if item.compressed_path else ()
        has_compressed_scope = (
            len(compressed_parts) >= 3
            and compressed_parts[-3].startswith(f"{item.chat_id}_")
            and Path(item.compressed_path).name.startswith(f"{item.message_id}_")
        )
        if has_chat_scope and has_message_scope and has_compressed_scope:
            return False

        chat_name, topic_name = await self._get_names(item)
        item.local_path = build_local_path(
            self.qs.download_dir, chat_name, topic_name or "",
            item.filename, item.message_id, item.chat_id
        )
        item.compressed_path = build_compressed_path(
            self.qs.download_dir, chat_name, topic_name or "",
            item.filename, item.message_id, item.chat_id
        )
        original_size = await self.db.get_file_size(item.chat_id, item.message_id)
        if original_size is not None:
            item.file_size = original_size

        # Old shared paths may contain another message's bytes. Force a fresh
        # download rather than trusting an MD5 recorded for the colliding path.
        await self.db.set_file_md5(item.chat_id, item.message_id, None)
        await self.db.update_queue_item_paths(
            item.key, local_path=item.local_path,
            compressed_path=item.compressed_path, file_size=item.file_size
        )
        logger.info("♻️ Переведён на уникальный локальный путь: %s", item.filename)
        return True

    async def _remote_file_matches(
        self, item: QueueItem, local_path: Optional[str] = None
    ) -> Tuple[bool, int, bool]:
        """Проверяет совпадение содержимого, а не только имени файла."""
        stored_remote_name = await self.db.get_remote_filename(
            item.chat_id, item.message_id
        )
        remote_names = [stored_remote_name] if stored_remote_name else []
        if item.filename not in remote_names:
            remote_names.append(item.filename)

        local_md5 = None
        if local_path and os.path.exists(local_path):
            local_md5 = await asyncio.to_thread(calculate_md5, local_path)
        if not local_md5:
            local_md5 = await self.db.get_file_md5(item.chat_id, item.message_id)

        any_exists = False
        last_size = 0
        for remote_name in remote_names:
            exists, remote_size, remote_md5 = await self.ya.file_exists(
                item.remote_dir, remote_name
            )
            if not exists or remote_size <= 0:
                continue
            any_exists = True
            last_size = remote_size
            if (
                remote_md5 and local_md5
                and remote_md5.lower() == local_md5.lower()
            ):
                file_info = getattr(item, 'file_info', None)
                if isinstance(file_info, dict):
                    file_info['matched_remote_filename'] = remote_name
                return True, remote_size, True
        return any_exists, last_size, False

    # -------------------------------------------------------------------------
    # ПРОВЕРКА НЕОБХОДИМОСТИ СЖАТИЯ
    # -------------------------------------------------------------------------

    async def _needs_compress(self, filename: str, file_size: int) -> bool:
        """Проверяет, нужно ли сжимать файл."""
        settings = await self.db.get_compression_settings()
        if await self.db.is_photo(filename):
            return (
                settings.get('photo_compression_enabled', True)
                and file_size >= settings.get('min_photo_size_kb', 500) * 1024
            )
        if await self.db.is_video(filename):
            return (
                settings.get('video_compression_enabled', True)
                and file_size >= settings.get('min_video_size_mb', 15) * 1024 * 1024
            )
        return False

    # -------------------------------------------------------------------------
    # ПРОГРЕСС
    # -------------------------------------------------------------------------

    async def _update_progress(self, key: str, data: dict, worker_id: Optional[str] = None) -> None:
        """Обновляет прогресс только для действующего lease."""
        await self.db.update_progress(key, data, worker_id)

    async def _complete_event(
        self, item: QueueItem, worker_id: str, state: int, event_type: str,
        filename: str, size: int, reason: str = "", compressed_size: int = 0,
        remote_filename: Optional[str] = None, remote_dir: Optional[str] = None
    ) -> bool:
        chat_name, topic_name = await self._get_names(item)
        if remote_filename is None:
            file_info = getattr(item, 'file_info', None) or {}
            remote_filename = (file_info.get('matched_remote_filename')
                               or await self.db.get_remote_filename(item.chat_id, item.message_id)
                               or item.filename)
        return await self.db.complete_queue_event(
            item.key, worker_id, state, remote_filename,
            {
                'timestamp': time.time(), 'chat_id': item.chat_id, 'topic_id': item.topic_id,
                'message_id': item.message_id, 'filename': filename, 'size': size,
                'compressed_size': compressed_size, 'stage': event_type,
                'details': {'reason': reason} if reason else {},
                'chat_name': chat_name, 'topic_name': topic_name,
                'remote_dir': remote_dir or item.remote_dir
            }, event_type
        )
    # -------------------------------------------------------------------------
    # ОЧИСТКА
    # -------------------------------------------------------------------------

    async def cleanup_partial(self, item: QueueItem) -> None:
        """Удаляет частично скачанный файл при отмене."""
        try:
            if item.local_path and os.path.exists(item.local_path):
                os.unlink(item.local_path)
                logger.debug(f"🗑️ Удалён частичный файл: {os.path.basename(item.local_path)}")
        except Exception as e:
            logger.warning(f"⚠️ Ошибка удаления частичного файла: {e}")

    async def cleanup(self, item: QueueItem) -> None:
        """Удаляет временные файлы после успешной загрузки."""
        try:
            if item.compressed_path and item.compressed_path != item.local_path \
                    and os.path.exists(item.compressed_path):
                os.unlink(item.compressed_path)
                logger.debug(f"   🗑️ Удалён сжатый файл: {os.path.basename(item.compressed_path)}")
            if item.local_path and os.path.exists(item.local_path):
                os.unlink(item.local_path)
                logger.debug(f"   🗑️ Удалён локальный файл: {os.path.basename(item.local_path)}")
        except Exception as e:
            logger.warning(f"⚠️ Ошибка очистки файлов: {e}")

    # -------------------------------------------------------------------------
    # ВАЛИДАЦИЯ
    # -------------------------------------------------------------------------

    async def _validate_downloaded_file(self, path: str, expected_size: int = 0) -> ValidationResult:
        """Валидация скачанного файла."""
        if not os.path.exists(path):
            return ValidationResult(False, "File not found", can_retry=True)

        actual_size = os.path.getsize(path)
        if actual_size == 0:
            return ValidationResult(False, "Empty file", can_retry=False)

        if expected_size > 0 and actual_size != expected_size:
            return ValidationResult(
                False,
                f"Size mismatch: expected {expected_size}, got {actual_size}",
                can_retry=True,
                suggestion="re_download"
            )

        return ValidationResult(True, details={'size': actual_size})

    async def _validate_compressed_file(self, path: str, filename: str) -> ValidationResult:
        """Валидация сжатого файла."""
        if not os.path.exists(path):
            return ValidationResult(False, "Compressed file not found", can_retry=True)

        if os.path.getsize(path) == 0:
            return ValidationResult(False, "Empty compressed file", can_retry=False)

        is_video = await self.db.is_video(filename)

        if is_video:
            return await self._validate_video(path)
        else:
            return await self._validate_photo(path)

    async def _validate_photo(self, path: str) -> ValidationResult:
        """Валидация изображения."""
        try:
            from PIL import Image
            with Image.open(path) as img:
                img.verify()
            return ValidationResult(True, details={'type': 'photo', 'verified': True})
        except Exception as e:
            return ValidationResult(
                False,
                f"Invalid image: {str(e)[:100]}",
                can_retry=False,
                suggestion="use_original"
            )

    async def _validate_video(self, path: str) -> ValidationResult:
        """Валидация видео."""
        import shutil
        if not shutil.which('ffprobe'):
            return ValidationResult(True, warning="ffprobe not available, skipping check")

        process: Optional[asyncio.subprocess.Process] = None
        try:
            cmd = [
                'ffprobe', '-v', 'quiet', '-print_format', 'json',
                '-show_streams', path
            ]
            process_kwargs = {
                "stdout": asyncio.subprocess.PIPE,
                "stderr": asyncio.subprocess.PIPE,
            }
            if os.name == 'posix':
                process_kwargs["start_new_session"] = True
            process = await asyncio.create_subprocess_exec(*cmd, **process_kwargs)
            stdout, _ = await asyncio.wait_for(process.communicate(), timeout=30)

            if process.returncode != 0:
                return ValidationResult(
                    False, "ffprobe failed", can_retry=False, suggestion="use_original"
                )

            data = json.loads(stdout)
            has_video = any(
                s.get('codec_type') == 'video'
                for s in data.get('streams', [])
            )

            if not has_video:
                return ValidationResult(
                    False, "No video stream found", can_retry=False, suggestion="use_original"
                )

            return ValidationResult(True, details={'type': 'video', 'verified': True})

        except asyncio.TimeoutError:
            if process is not None and process.returncode is None:
                try:
                    if os.name == 'posix':
                        os.killpg(process.pid, signal.SIGKILL)
                    else:
                        process.kill()
                except ProcessLookupError:
                    pass
                await process.communicate()
            return ValidationResult(
                False, "Validation timeout", can_retry=True, suggestion="use_original"
            )
        except asyncio.CancelledError:
            if process is not None and process.returncode is None:
                try:
                    if os.name == 'posix':
                        os.killpg(process.pid, signal.SIGKILL)
                    else:
                        process.kill()
                except ProcessLookupError:
                    pass
                await process.communicate()
            raise
        except Exception as e:
            return ValidationResult(
                False,
                f"Validation error: {str(e)[:100]}",
                can_retry=True,
                suggestion="use_original"
            )

    # -------------------------------------------------------------------------
    # ЭТАПЫ ОБРАБОТКИ
    # -------------------------------------------------------------------------

    async def check(self, item: QueueItem, worker_id: str) -> bool:
        """Проверяет существование файла на Яндекс.Диске."""
        try:
            if await self._discard_if_unselected(item, worker_id):
                return False
            # Быстрая проверка — если уже загружен, не ходим в Яндекс
            current_state = await self.db.get_file_state(item.chat_id, item.message_id)
            if current_state == STATE_UPLOADED:
                # A stale queue row must not create another skipped history event.
                await self.qs._complete_item(item, worker_id)
                logger.info(f"⏭️ Удалено устаревшее задание уже загруженного файла: {item.filename}")
                return False

            await self._ensure_message_scoped_paths(item)
            if item.metadata.get('force_overwrite'):
                for cached_path in (item.local_path, item.compressed_path):
                    try:
                        if cached_path and os.path.isfile(cached_path) and not os.path.islink(cached_path):
                            os.unlink(cached_path)
                    except OSError:
                        logger.warning(
                            "Не удалось удалить локальный кэш перед ручной перекачкой: %s",
                            cached_path
                        )
                item.local_path = ""
                item.compressed_path = ""
                await self.db.update_queue_item_paths(
                    item.key, local_path="", compressed_path=""
                )

            chat_name, topic_name = await self._get_names(item)
            candidate = (
                item.compressed_path if item.compressed_path and os.path.exists(item.compressed_path)
                else item.local_path if item.local_path and os.path.exists(item.local_path)
                else None
            )
            if item.metadata.get('force_overwrite'):
                exists, size, same_content = False, 0, False
            else:
                exists, size, same_content = await self._remote_file_matches(item, candidate)
            if (
                not item.metadata.get('force_overwrite')
                and not same_content and item.compressed_path and os.path.exists(item.compressed_path)
                and item.local_path and os.path.exists(item.local_path)
                and candidate != item.local_path
            ):
                _, _, same_content = await self._remote_file_matches(item, item.local_path)

            if exists and size > 0 and same_content:
                if not await self._complete_event(
                    item, worker_id, STATE_SKIPPED, 'skipped', item.filename,
                    size, reason="same_content_on_yandex"
                ):
                    return False
                self.qs.session_skipped += 1
                logger.info(f"⏭️ Пропущен (содержимое уже на диске): {item.filename}")
                return False

            if exists and size > 0:
                logger.info(
                    f"ℹ️ На Яндекс.Диске есть файл с таким именем, "
                    f"но содержимое не подтверждено: {item.filename}"
                )

            # Reuse a previous compressed file only after checking the remote
            # copy against both compressed and original content hashes.
            if item.compressed_path and os.path.exists(item.compressed_path):
                compressed_size = os.path.getsize(item.compressed_path)
                if compressed_size > 0:
                    logger.info(
                        f"📦 Найден сжатый файл с прошлой попытки: "
                        f"{item.filename} ({fmt_size(compressed_size)})"
                    )
                    item.file_size = compressed_size
                    await self.db.update_queue_item_paths(
                        item.key, compressed_path=item.compressed_path,
                        file_size=compressed_size
                    )
                    await self.qs._update_item(
                        item, FileStatus.PENDING_UPLOAD, worker_id=worker_id
                    )
                    return True

            await self.qs._update_item(item, FileStatus.PENDING_DOWNLOAD, worker_id=worker_id)
            logger.info(f"🔍→📥 {item.filename}")
            return True
        except Exception as e:
            await self.qs._fail_item(item, str(e), worker_id)
            return False

    async def download(self, item: QueueItem, worker_id: str) -> bool:
        """Скачивает файл из Telegram с валидацией после загрузки."""
        try:
            if await self._discard_if_unselected(item, worker_id):
                return False
            # Skip only when the remote content hash matches the local/database hash.
            local_candidate = (
                item.local_path if item.local_path and os.path.exists(item.local_path) else None
            )
            if item.metadata.get('force_overwrite'):
                exists, size, same_content = False, 0, False
            else:
                exists, size, same_content = await self._remote_file_matches(item, local_candidate)
            if (
                not item.metadata.get('force_overwrite')
                and not same_content and item.compressed_path and os.path.exists(item.compressed_path)
                and item.local_path and os.path.exists(item.local_path)
                and local_candidate != item.local_path
            ):
                _, _, same_content = await self._remote_file_matches(item, item.local_path)
            if exists and size > 0 and same_content:
                logger.info(f"⏭️ Содержимое уже на диске, пропускаем скачивание: {item.filename}")
                if not await self._complete_event(
                    item, worker_id, STATE_SKIPPED, 'skipped', item.filename,
                    size, reason="same_content_on_yandex"
                ):
                    return False
                self.qs.session_skipped += 1
                return True

            if item.message is None:
                item.message = await self.tg.get_message_by_id(item.chat_id, item.message_id)
                if item.message is None:
                    raise Exception(f"Message {item.message_id} not found")

            chat_name, topic_name = await self._get_names(item)

            progress_throttle = ProgressThrottle()

            async def dl_progress(percent, current, total):
                if progress_throttle.should_update(percent):
                    await self._update_progress(item.key, {
                        'stage': 'download', 'progress': percent,
                        'downloaded': current, 'total_size': total
                    }, worker_id=worker_id)

            result = await self.tg.download(item.message, progress_callback=dl_progress)

            if not result.success:
                raise Exception(result.error)

            # ВАЛИДАЦИЯ ПОСЛЕ СКАЧИВАНИЯ
            validation = await self._validate_downloaded_file(
                result.local_path, result.file_size
            )

            if not validation.is_valid:
                if os.path.exists(result.local_path):
                    os.unlink(result.local_path)
                raise Exception(f"Downloaded file invalid: {validation.reason}")

            item.local_path = result.local_path
            if item.file_size == 0:
                item.file_size = result.file_size

            file_md5 = await asyncio.to_thread(calculate_md5, result.local_path)
            await self.db.set_file_md5(item.chat_id, item.message_id, file_md5)
            await self.db.update_queue_item_paths(
                item.key, local_path=result.local_path, file_size=result.file_size
            )
            await self.db.record_downloaded(
                chat_id=item.chat_id, message_id=item.message_id, filename=item.filename,
                size=result.file_size, from_cache=result.from_cache, topic_id=item.topic_id,
                chat_name=chat_name, topic_name=topic_name
            )

            next_status = (
                FileStatus.PENDING_COMPRESS
                if await self._needs_compress(item.filename, item.file_size)
                else FileStatus.PENDING_UPLOAD
            )
            await self.qs._update_item(item, next_status, worker_id=worker_id)
            self.qs.session_downloaded += 1
            logger.info(f"📥 Скачан: {item.filename} ({fmt_size(item.file_size)})")
            return True

        except Exception as e:
            await self.qs._fail_item(item, str(e), worker_id)
            return False

    async def compress(self, item: QueueItem, worker_id: str) -> bool:
        """Сжимает медиафайл с валидацией результата."""
        chat_name = None
        topic_name = None

        try:
            if await self._discard_if_unselected(item, worker_id):
                return False
            # Skip compression only when the remote hash matches the available source.
            local_candidate = (
                item.compressed_path if item.compressed_path and os.path.exists(item.compressed_path)
                else item.local_path if item.local_path and os.path.exists(item.local_path)
                else None
            )
            if item.metadata.get('force_overwrite'):
                exists, size, same_content = False, 0, False
            else:
                exists, size, same_content = await self._remote_file_matches(item, local_candidate)
            if exists and size > 0 and same_content:
                logger.info(f"⏭️ Содержимое уже на диске, пропускаем сжатие: {item.filename}")
                if not await self._complete_event(
                    item, worker_id, STATE_SKIPPED, 'skipped', item.filename,
                    size, reason="same_content_on_yandex"
                ):
                    return False
                self.qs.session_skipped += 1
                return True

            if not os.path.exists(item.local_path):
                raise Exception(f"File not found: {item.local_path}")

            chat_name, topic_name = await self._get_names(item)
            is_video = await self.db.is_video(item.filename)

            async def comp_progress(percent, speed, eta):
                await self._update_progress(item.key, {
                    'stage': 'compress', 'progress': percent,
                    'speed': speed, 'eta': eta
                }, worker_id=worker_id)

            if not is_video:
                await self._update_progress(item.key, {'stage': 'compress_photo'}, worker_id=worker_id)
            result = await self.comp.compress(
                item.local_path,
                progress_callback=comp_progress if is_video else None
            )

            if result.success and result.was_compressed:
                # ВАЛИДАЦИЯ ПОСЛЕ СЖАТИЯ
                validation = await self._validate_compressed_file(
                    result.compressed_path, item.filename
                )

                if not validation.is_valid:
                    logger.warning(
                        f"⚠️ Сжатый файл невалиден: {validation.reason}, "
                        f"используем оригинал"
                    )
                    if os.path.exists(result.compressed_path):
                        os.unlink(result.compressed_path)
                    item.compressed_path = item.local_path
                    await self.db.record_file_error(
                        chat_id=item.chat_id, message_id=item.message_id,
                        filename=item.filename, stage='compress_validation',
                        error=f"Invalid compressed file: {validation.reason}",
                        topic_id=item.topic_id, chat_name=chat_name, topic_name=topic_name
                    )
                else:
                    self.qs.session_compressed += 1
                    logger.info(
                        f"{'🎬' if is_video else '📸'} СЖАТО: {item.filename} "
                        f"{result.original_size/1024:.1f}KB → {result.compressed_size/1024:.1f}KB "
                        f"(экономия {result.saved_percent:.1f}%)"
                    )
                    item.compressed_path = result.compressed_path
                    await self.db.update_queue_item_paths(
                        item.key, compressed_path=result.compressed_path)
                    await self.db.record_compressed(
                        chat_id=item.chat_id, message_id=item.message_id,
                        filename=item.filename,
                        original_size=result.original_size,
                        compressed_size=result.compressed_size,
                        compression_type=result.compression_type,
                        topic_id=item.topic_id, chat_name=chat_name, topic_name=topic_name
                    )
            elif result.success and not result.was_compressed:
                logger.info(
                    f"{'🎬' if is_video else '📸'} {item.filename} "
                    f"не требует сжатия: {result.decision}"
                )
                item.compressed_path = item.local_path
            else:
                logger.warning(
                    f"⚠️ Ошибка сжатия {item.filename}: {result.error}, "
                    f"загружаем оригинал"
                )
                await self.db.record_file_error(
                    chat_id=item.chat_id, message_id=item.message_id,
                    filename=item.filename, stage='compress',
                    error=f"Сжатие не удалось: {result.error[:200]}",
                    topic_id=item.topic_id, chat_name=chat_name, topic_name=topic_name
                )
                item.compressed_path = item.local_path

            if not item.compressed_path or not os.path.exists(item.compressed_path):
                item.compressed_path = item.local_path
            if not item.compressed_path or not os.path.exists(item.compressed_path):
                raise Exception(f"Upload source not found: {item.compressed_path}")
            item.file_size = os.path.getsize(item.compressed_path)
            await self.db.update_queue_item_paths(
                item.key, compressed_path=item.compressed_path,
                file_size=item.file_size
            )
            await self.qs._update_item(item, FileStatus.PENDING_UPLOAD, worker_id=worker_id)
            return True

        except Exception as e:
            logger.warning(
                f"⚠️ Исключение при сжатии {item.filename}: {e}, "
                f"загружаем оригинал"
            )
            await self.db.record_file_error(
                chat_id=item.chat_id, message_id=item.message_id,
                filename=item.filename, stage='compress',
                error=f"Исключение: {str(e)[:200]}",
                topic_id=item.topic_id, chat_name=chat_name, topic_name=topic_name
            )
            item.compressed_path = item.local_path
            item.file_size = os.path.getsize(item.local_path)
            await self.db.update_queue_item_paths(
                item.key, compressed_path=item.local_path,
                file_size=item.file_size
            )
            await self.qs._update_item(item, FileStatus.PENDING_UPLOAD, worker_id=worker_id)
            return True

    async def _manual_overwrite_target(self, item: QueueItem) -> Tuple[Optional[str], Optional[str]]:
        """Разрешает overwrite только по сохранённому полному адресу объекта."""
        if not item.metadata.get('force_overwrite'):
            return None, None
        remote_name = await self.db.get_remote_filename(item.chat_id, item.message_id)
        remote_dir = await self.db.get_remote_dir(item.chat_id, item.message_id)
        if not remote_name or not remote_dir:
            return None, None
        return remote_dir, remote_name

    async def upload(self, item: QueueItem, worker_id: str) -> bool:
        """Загружает файл на Яндекс.Диск с предварительной валидацией."""
        try:
            if await self._discard_if_unselected(item, worker_id):
                return False
            chat_name, topic_name = await self._get_names(item)
            path = item.get_upload_path()

            if not os.path.exists(path):
                if item.local_path and os.path.exists(item.local_path):
                    path = item.local_path
                    item.compressed_path = item.local_path
                    await self.db.update_queue_item_paths(
                        item.key, compressed_path=item.local_path
                    )
                else:
                    raise Exception(f"File not found: {path}")

            # ВАЛИДАЦИЯ ПЕРЕД ЗАГРУЗКОЙ
            if await self.db.is_photo(item.filename):
                if not await asyncio.to_thread(is_valid_image, path):
                    original_is_valid = (
                        path != item.local_path
                        and item.local_path
                        and os.path.exists(item.local_path)
                        and await asyncio.to_thread(is_valid_image, item.local_path)
                    )
                    if original_is_valid:
                        logger.warning(
                            f"⚠️ Сжатое изображение {item.filename} повреждено — "
                            "используем оригинал"
                        )
                        try:
                            os.unlink(path)
                        except OSError:
                            pass
                        path = item.local_path
                        item.compressed_path = item.local_path
                        await self.db.update_queue_item_paths(
                            item.key, compressed_path=item.local_path
                        )
                    else:
                        if path != item.local_path and os.path.exists(path):
                            os.unlink(path)
                        await self.db.record_file_error(
                            chat_id=item.chat_id, message_id=item.message_id,
                            filename=item.filename, stage='upload_validation',
                            error="Invalid/corrupted image file",
                            topic_id=item.topic_id, chat_name=chat_name, topic_name=topic_name
                        )
                        raise Exception("Invalid/corrupted image file")

            elif await self.db.is_video(item.filename):
                # Ждём завершения записи и проверяем сжатую версию.
                file_size = os.path.getsize(path) if os.path.exists(path) else 0
                if 0 < file_size < (item.file_size or 0):
                    await asyncio.sleep(3)
                if not await is_valid_video(path):
                    await asyncio.sleep(5)
                    if not await is_valid_video(path):
                        if path != item.local_path and item.local_path and os.path.exists(item.local_path):
                            logger.warning(
                                f"⚠️ Сжатое видео {item.filename} повреждено — "
                                "используем оригинал"
                            )
                            try:
                                os.unlink(path)
                            except OSError:
                                pass
                            path = item.local_path
                            item.compressed_path = item.local_path
                            await self.db.update_queue_item_paths(
                                item.key, compressed_path=item.local_path
                            )
                        else:
                            logger.warning(
                                f"⚠️ Оригинал {item.filename} не прошёл ffprobe; "
                                "сохраняем исходный файл без дополнительной обработки"
                            )

            if not os.path.exists(path):
                raise Exception(f"Validated upload source disappeared: {path}")
            item.compressed_path = path
            item.file_size = os.path.getsize(path)
            await self.db.update_queue_item_paths(
                item.key, compressed_path=path, file_size=item.file_size
            )

            progress_throttle = ProgressThrottle()

            async def up_progress(current, total):
                if total > 0:
                    percent = min(99.0, (current / total * 100)) if current < total else 99.0
                    if progress_throttle.should_update(percent):
                        await self._update_progress(item.key, {
                            'stage': 'upload', 'progress': percent,
                            'uploaded': current, 'total_size': total
                        }, worker_id=worker_id)

            # Recheck after local validation/progress setup, immediately before
            # the irreversible remote upload request.
            if await self._discard_if_unselected(item, worker_id):
                return False

            previous_remote_dir, previous_remote_name = await self._manual_overwrite_target(item)
            # Never force an overwrite in a renamed chat/topic directory.
            # Missing legacy path metadata falls back to collision-safe naming.
            upload_remote_dir = previous_remote_dir or item.remote_dir
            result = await self.ya.upload(
                local_path=path,
                remote_dir=upload_remote_dir,
                filename=previous_remote_name or item.filename,
                check_exists=True,
                force=bool(previous_remote_dir and previous_remote_name),
                progress_callback=up_progress
            )

            if result.success:
                # Network upload is complete; commit its confirmed result and queue
                # removal together so a DB failure leaves the local source untouched.
                if result.status == 'skipped':
                    committed = await self._complete_event(
                        item, worker_id, STATE_SKIPPED, 'skipped', result.filename,
                        result.size, reason="same_content_on_yandex",
                        remote_filename=result.filename,
                        remote_dir=upload_remote_dir
                    )
                    if not committed:
                        return False
                    self.qs.session_skipped += 1
                    logger.info(f"⏭️ Уже сохранён на диске: {result.filename}")
                    return True

                committed = await self._complete_event(
                    item, worker_id, STATE_UPLOADED, 'uploaded', result.filename,
                    result.size,
                    compressed_size=os.path.getsize(path) if path != item.local_path else 0,
                    remote_filename=result.filename,
                    remote_dir=upload_remote_dir
                )
                if not committed:
                    return False
                self.qs.session_uploaded += 1
                logger.info(f"📤 Загружен: {result.filename}")
                return True

            raise Exception(result.error)

        except Exception as e:
            await self.qs._fail_item(item, str(e), worker_id)
            return False


# =============================================================================
# СИСТЕМА ОЧЕРЕДЕЙ
# =============================================================================

class QueueSystem:
    """Основной класс системы очередей — оркестрация скачивания, сжатия и загрузки."""

    BATCH_SIZE = 1000
    REFILL_THRESHOLD = 100
    
    # Маппинг пулов на статусы очереди
    POOL_STATUS_MAP = {
        'check': STATUS_PENDING_CHECK,
        'download': STATUS_PENDING_DOWNLOAD,
        'compress_photo': STATUS_PENDING_COMPRESS,
        'compress_video': STATUS_PENDING_COMPRESS,
        'upload': STATUS_PENDING_UPLOAD,
    }

    def __init__(self, tg: Any, ya: Any, comp: Any, db: DatabaseManager,
                 download_dir: str = "downloads", notifier: Optional[Any] = None) -> None:
        """Инициализирует систему очередей."""
        self.tg = tg
        self.ya = ya
        self.comp = comp
        self.db = db
        self.download_dir = download_dir
        self.notifier = notifier
        self.processor = FileProcessor(tg, ya, comp, db, download_dir, self)
        self.running = False
        self.pools: Dict[str, WorkerPool] = {}
        self._monitor_task: Optional[asyncio.Task] = None
        self._shutdown_manager: Optional[Any] = None
        self.session_skipped = 0
        self.session_errors = 0
        self.session_compressed = 0
        self.session_uploaded = 0
        self.session_downloaded = 0

    def set_shutdown_manager(self, shutdown_manager: Any) -> None:
        """Устанавливает менеджер завершения."""
        self._shutdown_manager = shutdown_manager

    # =========================================================================
    # АТОМАРНЫЕ ОПЕРАЦИИ С БД
    # =========================================================================

    async def _get_next_atomic(self, status: FileStatus, worker_id: str,
                               pool_name: str, file_type: Optional[str] = None) -> Optional[QueueItem]:
        """Атомарно получает и блокирует следующую задачу.
        
        Использует INSERT OR IGNORE для атомарного захвата без BEGIN IMMEDIATE,
        чтобы избежать ошибки вложенных транзакций в aiosqlite.
        """
        async def claim(db_conn):
            cursor = await db_conn.execute(
                """INSERT OR IGNORE INTO queue_processing
                       (key, worker_id, worker_type, started_at, updated_at)
                   SELECT key, ?, ?, ?, ?
                   FROM queue_items
                   WHERE status = ?
                     AND (? IS NULL OR file_type = ?)
                     AND key NOT IN (SELECT key FROM queue_processing)
                     AND COALESCE(
                         (SELECT retry_at FROM queue_retry WHERE queue_retry.key = queue_items.key),
                         0
                     ) <= ?
                   ORDER BY created_at
                   LIMIT 1
                   RETURNING key""",
                (
                    worker_id, pool_name, time.time(), time.time(),
                    status.value, file_type, file_type, time.time()
                )
            )
            row = await cursor.fetchone()
            return row['key'] if row else None

        # The claim and its commit share the same serialized SQLite transaction.
        key = await self.db._with_transaction(claim)
        if not key:
            return None

        try:
            item = await self._load_item(key)
            if (
                isinstance(item, QueueItem)
                and await self.db.get_force_overwrite(item.chat_id, item.message_id)
            ):
                item.metadata['force_overwrite'] = True
        except asyncio.CancelledError:
            try:
                await self.db.remove_processing(key)
            except Exception:
                logger.exception(
                    "Не удалось освободить блокировку задания %s после отмены",
                    key
                )
            raise
        except Exception:
            try:
                await self.db.remove_processing(key)
            except Exception:
                logger.exception(
                    "Не удалось освободить блокировку задания %s после ошибки загрузки",
                    key
                )
            raise

        if item is None:
            # Do not leave a permanent processing lock if the queue row vanished.
            await self.db.remove_processing(key)
            return None

        # Migrate legacy pending jobs before dispatching them to a stage worker.
        # This also handles jobs recovered directly into download/compress/upload.
        processor = getattr(self, 'processor', None)
        if isinstance(item, QueueItem) and processor is not None:
            try:
                if await processor._ensure_message_scoped_paths(item):
                    await self._update_item(
                        item, FileStatus.PENDING_CHECK, release=True, worker_id=worker_id
                    )
                    return None
            except asyncio.CancelledError:
                await self.db.remove_processing(key)
                raise
            except Exception as error:
                logger.exception("Не удалось мигрировать локальные пути задания %s", key)
                await self._fail_item(item, f"legacy path migration: {error}", worker_id)
                return None
        return item

    async def _load_item(self, key: str) -> Optional[QueueItem]:
        """Загружает полный объект QueueItem из БД."""
        item_dict = await self.db.get_queue_item(key)
        if not item_dict:
            return None

        return QueueItem(
            chat_id=item_dict['chat_id'],
            message_id=item_dict['message_id'],
            filename=item_dict['filename'],
            remote_dir=item_dict['remote_dir'],
            status=FileStatus(item_dict['status']),
            local_path=item_dict.get('local_path', ''),
            compressed_path=item_dict.get('compressed_path', ''),
            file_size=item_dict.get('file_size', 0),
            attempts=item_dict.get('attempts', 0),
            max_attempts=item_dict.get('max_attempts', 3),
            last_error=item_dict.get('last_error', ''),
            last_attempt_time=item_dict.get('last_attempt_time', 0),
            created_at=item_dict.get('created_at', time.time()),
            updated_at=item_dict.get('updated_at', time.time()),
            metadata=self._parse_json_field(item_dict.get('metadata')),
            file_info=self._parse_json_field(item_dict.get('file_info'))
        )

    @staticmethod
    def _parse_json_field(value: Any) -> dict:
        """Парсит JSON-поле, которое может быть строкой или уже словарём."""
        if value is None:
            return {}
        if isinstance(value, dict):
            return value
        if isinstance(value, str):
            try:
                return json.loads(value)
            except (json.JSONDecodeError, TypeError):
                return {}
        return {}

    async def _release_item(self, key: str) -> None:
        """Освобождает элемент очереди."""
        await self.db.remove_processing(key)

    async def _update_item(self, item: QueueItem, new_status: Optional[FileStatus] = None,
                           release: bool = True, worker_id: str = None) -> None:
        """Обновляет статус элемента с проверкой владения."""
        async def op(db_conn):
            # Проверяем, что элемент всё ещё принадлежит этому воркеру
            if worker_id and release:
                cursor = await db_conn.execute(
                    "SELECT worker_id FROM queue_processing WHERE key = ?", (item.key,)
                )
                row = await cursor.fetchone()
                if not row or row['worker_id'] != worker_id:
                    return  # Владелец отсутствует или изменился — не трогаем
            if new_status:
                item.status = new_status
                await db_conn.execute(
                    "UPDATE queue_items SET status = ?, attempts = ?, last_error = ?, updated_at = ? WHERE key = ?",
                    (item.status.value, item.attempts, item.last_error, time.time(), item.key)
                )
            item.updated_at = time.time()
            if release and worker_id:
                await db_conn.execute(
                    "DELETE FROM active_progress WHERE key = ?", (item.key,)
                )
                await db_conn.execute(
                    "DELETE FROM queue_processing WHERE key = ? AND worker_id = ?",
                    (item.key, worker_id)
                )
        await self.db._with_transaction(op)

    async def _complete_item(self, item: QueueItem, worker_id: str = None) -> None:
        """Завершает обработку элемента — только если он принадлежит этому воркеру."""
        async def op(db_conn):
            # Проверяем владение
            if worker_id:
                cursor = await db_conn.execute(
                    "SELECT worker_id FROM queue_processing WHERE key = ?", (item.key,)
                )
                row = await cursor.fetchone()
                if not row or row['worker_id'] != worker_id:
                    logger.debug(f"🔄 Элемент {item.key} больше не принадлежит воркеру {worker_id}, пропускаем complete")
                    return
            await db_conn.execute("DELETE FROM active_progress WHERE key = ?", (item.key,))
            await db_conn.execute("DELETE FROM queue_retry WHERE key = ?", (item.key,))
            await db_conn.execute("DELETE FROM queue_processing WHERE key = ?", (item.key,))
            await db_conn.execute("DELETE FROM queue_items WHERE key = ?", (item.key,))
        await self.db._with_transaction(op)

    async def _fail_item(self, item: QueueItem, error: str, worker_id: str = None) -> None:
        """Обрабатывает ошибку элемента с проверкой владения."""
        notification: Optional[str] = None

        async def op(db_conn):
            nonlocal notification
            # Проверяем владение
            if worker_id:
                cursor = await db_conn.execute(
                    "SELECT worker_id FROM queue_processing WHERE key = ?", (item.key,)
                )
                row = await cursor.fetchone()
                if not row or row['worker_id'] != worker_id:
                    return  # Владелец отсутствует или изменился
            state_cursor = await db_conn.execute(
                "SELECT state FROM files WHERE chat_id = ? AND message_id = ?",
                (item.chat_id, item.message_id)
            )
            state_row = await state_cursor.fetchone()
            if not state_row or state_row['state'] != STATE_SELECTED:
                # A deselection during processing wins over a later stage error.
                for table in ('queue_retry', 'active_progress', 'queue_processing', 'queue_items'):
                    await db_conn.execute("DELETE FROM " + table + " WHERE key = ?", (item.key,))
                return
            await db_conn.execute("DELETE FROM queue_retry WHERE key = ?", (item.key,))
            await db_conn.execute("DELETE FROM active_progress WHERE key = ?", (item.key,))
            await db_conn.execute("DELETE FROM queue_processing WHERE key = ?", (item.key,))
            
            # Сохраняем сжатый файл для повторных попыток
            if item.compressed_path and os.path.exists(item.compressed_path):
                await db_conn.execute(
                    "UPDATE queue_items SET compressed_path = ? WHERE key = ?",
                    (item.compressed_path, item.key)
                )

            if not item.is_retryable_error(error):
                item.attempts = item.max_attempts
                item.last_error = error
                item.last_attempt_time = time.time()
                item.status = FileStatus.FAILED
                await db_conn.execute(
                    """UPDATE queue_items SET status = ?, attempts = ?,
                       last_error = ?, last_attempt_time = ?, updated_at = ? WHERE key = ?""",
                    (
                        item.status.value, item.attempts, item.last_error,
                        item.last_attempt_time, time.time(), item.key
                    )
                )
                await db_conn.execute(
                    "UPDATE files SET state = ? WHERE chat_id = ? AND message_id = ?",
                    (STATE_ERROR, item.chat_id, item.message_id)
                )
                self.session_errors += 1
                notification = (
                    f"❌ Ошибка обработки файла\n"
                    f"Файл: {item.filename}\n"
                    f"Чат ID: {item.chat_id}\n"
                    f"Причина: {error[:700]}"
                )
                logger.error(f"❌ {item.filename}: фатальная ошибка — {error[:200]}")
                return

            item.record_attempt(error)

            if item.can_retry():
                item.status = FileStatus.PENDING_CHECK
                delay = item.get_retry_delay()
                logger.warning(f"⚠️ {item.filename} ошибка {item.attempts}/{item.max_attempts}: {error[:200]}")
                logger.info(f"   🔄 Повтор через {delay:.1f}с")

                await db_conn.execute(
                    """UPDATE queue_items SET status = ?, attempts = ?,
                       last_error = ?, last_attempt_time = ?, updated_at = ? WHERE key = ?""",
                    (
                        item.status.value, item.attempts, item.last_error,
                        item.last_attempt_time, time.time(), item.key
                    )
                )
                await db_conn.execute(
                    "INSERT OR REPLACE INTO queue_retry (key, retry_at) VALUES (?, ?)",
                    (item.key, time.time() + delay)
                )
            else:
                item.status = FileStatus.FAILED
                logger.error(
                    f"❌ {item.filename} окончательная ошибка "
                    f"после {item.attempts} попыток: {error[:200]}"
                )
                await db_conn.execute(
                    """UPDATE queue_items SET status = ?, attempts = ?,
                       last_error = ?, last_attempt_time = ?, updated_at = ? WHERE key = ?""",
                    (
                        item.status.value, item.attempts, item.last_error,
                        item.last_attempt_time, time.time(), item.key
                    )
                )
                await db_conn.execute(
                    "UPDATE files SET state = ? WHERE chat_id = ? AND message_id = ?",
                    (STATE_ERROR, item.chat_id, item.message_id)
                )
                self.session_errors += 1
                notification = (
                    f"❌ Ошибка обработки файла после {item.attempts} попыток\n"
                    f"Файл: {item.filename}\n"
                    f"Чат ID: {item.chat_id}\n"
                    f"Причина: {error[:700]}"
                )

        await self.db._with_transaction(op)
        if notification:
            notifier = getattr(self, "notifier", None)
            if notifier is not None:
                await notifier.send(notification)

        # Повторные попытки запускаются воркерами по queue_retry.retry_at.
        # Это сохраняет расписание в БД и переживает перезапуск процесса.

    # =========================================================================
    # ОДНОРАЗОВЫЕ ВОРКЕРЫ (5 ТИПОВ)
    # =========================================================================

    async def _ensure_tg_connected(self) -> None:
        """Проверяет Telegram, переподключает не чаще раза в минуту."""
        now = time.time()
        if not hasattr(self, '_last_tg_reconnect'):
            self._last_tg_reconnect = 0
        if now - self._last_tg_reconnect < 60:
            return
        self._last_tg_reconnect = now
        if not await self.tg.is_healthy():
            logger.warning("⚠️ Telegram отвалился, переподключаю...")
            await self.tg.reconnect()

    async def _ensure_ya_connected(self) -> None:
        """Проверяет Яндекс.Диск, переподключает не чаще раза в минуту."""
        now = time.time()
        if not hasattr(self, '_last_ya_reconnect'):
            self._last_ya_reconnect = 0
        if now - self._last_ya_reconnect < 60:
            return
        self._last_ya_reconnect = now
        if not await self.ya.is_healthy():
            logger.warning("⚠️ Яндекс.Диск отвалился, переподключаю...")
            await self.ya.reconnect()

    async def _release_cancelled_claim(self, item: QueueItem, worker_id: str) -> None:
        """Atomically release a cancelled worker's claim and progress, if still owned."""
        async def op(db_conn):
            cursor = await db_conn.execute(
                "SELECT worker_id FROM queue_processing WHERE key = ?", (item.key,)
            )
            row = await cursor.fetchone()
            if not row or row['worker_id'] != worker_id:
                return
            await db_conn.execute(
                "DELETE FROM active_progress WHERE key = ?", (item.key,)
            )
            await db_conn.execute(
                "DELETE FROM queue_processing WHERE key = ? AND worker_id = ?",
                (item.key, worker_id)
            )
        await self.db._with_transaction(op)

    async def _run_claimed(
        self, item: QueueItem, worker_id: str, operation
    ) -> bool:
        """Run one claimed item and release its claim if the worker is cancelled."""
        try:
            return await operation()
        except asyncio.CancelledError:
            try:
                await self._release_cancelled_claim(item, worker_id)
            except Exception:
                logger.exception("Failed to release queue claim after worker cancellation")
            raise
        except Exception as error:
            logger.exception("Unexpected queue worker failure for %s", item.key)
            try:
                await self._fail_item(item, str(error), worker_id)
            except Exception:
                logger.exception("Failed to persist unexpected queue worker failure for %s", item.key)
                try:
                    await self._release_cancelled_claim(item, worker_id)
                except Exception:
                    logger.exception("Failed to release queue claim after unexpected worker failure")
            return False

    async def _run_check_worker(self, worker_id: str) -> bool:
        """Одноразовый воркер проверки существования на Яндекс.Диске."""
        await self._ensure_ya_connected()
        item = await self._get_next_atomic(FileStatus.PENDING_CHECK, worker_id, 'check')
        if not item:
            return False
        return await self._run_claimed(
            item, worker_id, lambda: self.processor.check(item, worker_id)
        )

    async def _run_download_worker(self, worker_id: str) -> bool:
        """Одноразовый воркер скачивания из Telegram."""
        await self._ensure_tg_connected()
        item = await self._get_next_atomic(FileStatus.PENDING_DOWNLOAD, worker_id, 'download')
        if not item:
            return False

        # TelegramDownloader owns and removes its private .part file on cancellation.
        # Do not delete item.local_path here: it may be a valid cached download.
        return await self._run_claimed(
            item, worker_id, lambda: self.processor.download(item, worker_id)
        )

    async def _run_compress_photo_worker(self, worker_id: str) -> bool:
        """Одноразовый воркер сжатия фото."""
        item = await self._get_next_atomic(
            FileStatus.PENDING_COMPRESS, worker_id, 'compress_photo', 'photo'
        )
        if not item:
            return False
        return await self._run_claimed(
            item, worker_id, lambda: self.processor.compress(item, worker_id)
        )

    async def _run_compress_video_worker(self, worker_id: str) -> bool:
        """Одноразовый воркер сжатия видео."""
        item = await self._get_next_atomic(
            FileStatus.PENDING_COMPRESS, worker_id, 'compress_video', 'video'
        )
        if not item:
            return False
        return await self._run_claimed(
            item, worker_id, lambda: self.processor.compress(item, worker_id)
        )

    async def _run_upload_worker(self, worker_id: str) -> bool:
        """Одноразовый воркер загрузки на Яндекс.Диск."""
        await self._ensure_ya_connected()
        item = await self._get_next_atomic(FileStatus.PENDING_UPLOAD, worker_id, 'upload')
        if not item:
            return False

        async def process_upload():
            if await self.processor.upload(item, worker_id):
                await self._complete_item(item, worker_id)
                await self.processor.cleanup(item)
                return True
            return False

        return await self._run_claimed(item, worker_id, process_upload)

    # =========================================================================
    # ВОССТАНОВЛЕНИЕ ПОСЛЕ КРАША
    # =========================================================================

    async def _recover_from_crash(self) -> None:
        """Атомарно восстанавливает зависшие задачи после аварийного завершения."""
        logger.info("🔍 Восстановление после краша...")

        async def recover(db_conn):
            cursor = await db_conn.execute(
                """SELECT qi.key, qi.chat_id, qi.message_id, qi.filename,
                          qi.status, qi.attempts, qi.max_attempts,
                          f.state AS file_state
                   FROM queue_items qi
                   JOIN queue_processing qp ON qi.key = qp.key
                   LEFT JOIN files f
                     ON f.chat_id = qi.chat_id AND f.message_id = qi.message_id
                   WHERE qp.updated_at < ?""",
                (time.time() - STUCK_TASK_TIMEOUT,)
            )
            stuck_rows = await cursor.fetchall()
            stuck_count = 0

            for row in stuck_rows:
                attempts = row['attempts'] or 0
                max_attempts = row['max_attempts'] if row['max_attempts'] else 3

                await db_conn.execute(
                    "DELETE FROM queue_processing WHERE key = ?", (row['key'],)
                )
                await db_conn.execute(
                    "DELETE FROM active_progress WHERE key = ?", (row['key'],)
                )
                await db_conn.execute(
                    "DELETE FROM queue_retry WHERE key = ?", (row['key'],)
                )

                # A deselection (or file deletion) must survive a process crash.
                # Do not resurrect its queue item or turn it into STATE_ERROR.
                if row['file_state'] != STATE_SELECTED:
                    await db_conn.execute(
                        "DELETE FROM queue_items WHERE key = ?", (row['key'],)
                    )
                    continue

                if attempts >= max_attempts:
                    await db_conn.execute(
                        """UPDATE queue_items
                           SET status = ?, attempts = ?, last_error = ?, updated_at = ?
                           WHERE key = ?""",
                        (
                            STATUS_FAILED, attempts, "Recovery: max attempts exceeded",
                            time.time(), row['key']
                        )
                    )
                    await db_conn.execute(
                        "UPDATE files SET state = ? WHERE chat_id = ? AND message_id = ?",
                        (STATE_ERROR, row['chat_id'], row['message_id'])
                    )
                else:
                    rollback_status = self._get_rollback_status(row['status'])
                    await db_conn.execute(
                        """UPDATE queue_items
                           SET status = ?, attempts = ?, last_error = ?, updated_at = ?
                           WHERE key = ?""",
                        (
                            rollback_status, attempts,
                            f"Recovered from {row['status']} after crash",
                            time.time(), row['key']
                        )
                    )
                    logger.info(
                        f"🔄 [{row['filename']}] Восстановлен: "
                        f"{row['status']} → {rollback_status}"
                    )
                    stuck_count += 1

            cursor = await db_conn.execute(
                "DELETE FROM queue_processing WHERE key NOT IN (SELECT key FROM queue_items)"
            )
            orphan_processing = cursor.rowcount
            cursor = await db_conn.execute(
                "DELETE FROM active_progress WHERE key NOT IN (SELECT key FROM queue_items)"
            )
            orphan_progress = cursor.rowcount
            return stuck_count, orphan_processing, orphan_progress

        stuck_count, orphan_processing, orphan_progress = await self.db._with_transaction(recover)
        if stuck_count:
            logger.info(f"   🔄 Откачено {stuck_count} зависших задач")
        if orphan_processing:
            logger.info(f"   🗑️ Удалено {orphan_processing} осиротевших processing записей")
        if orphan_progress:
            logger.info(f"   🗑️ Удалено {orphan_progress} осиротевших progress записей")
        logger.info("✅ Восстановление завершено")

    @staticmethod
    def _get_rollback_status(current_status: str) -> str:
        """Определяет статус для отката."""
        rollback_map = {
            STATUS_PENDING_UPLOAD: STATUS_PENDING_COMPRESS,
            STATUS_PENDING_COMPRESS: STATUS_PENDING_DOWNLOAD,
            STATUS_PENDING_DOWNLOAD: STATUS_PENDING_CHECK,
        }
        return rollback_map.get(current_status, STATUS_PENDING_CHECK)

    # =========================================================================
    # ЗАПУСК / ОСТАНОВКА
    # =========================================================================

    async def start(self) -> None:
        """Запускает систему очередей с 5 пулами одноразовых воркеров."""
        if self.running:
            logger.warning("Система очередей уже запущена; повторный запуск пропущен")
            return
        logger.info("🚀 Запуск системы очередей...")
        # Set the guard before the first await so concurrent callers cannot
        # clear each other's processing locks or create duplicate worker pools.
        self.running = True

        try:
            # Восстановление после краша
            await self._recover_from_crash()
            if not self.running:
                return

            # Очистка старых записей processing
            await self.db.clear_processing()
            if not self.running:
                return

            await self.db.set_app_state("session_stats", {})
            if not self.running:
                return
            queue_settings = await self.db.get_queue_settings()
            if not self.running:
                return
        except BaseException:
            # Do not leave the start guard set when initialization is interrupted.
            self.running = False
            raise

        # Создаём 5 пулов с фабриками одноразовых воркеров
        self.pools = {
            'check': WorkerPool(
                "Check",
                worker_factory=lambda wid: self._run_check_worker(wid),
                min_workers=1,
                max_workers=queue_settings.get('check_workers', 5)
            ),
            'download': WorkerPool(
                "Download",
                worker_factory=lambda wid: self._run_download_worker(wid),
                min_workers=1,
                max_workers=queue_settings.get('download_workers', 3)
            ),
            'compress_photo': WorkerPool(
                "CompressPhoto",
                worker_factory=lambda wid: self._run_compress_photo_worker(wid),
                min_workers=1,
                max_workers=queue_settings.get('photo_workers', 2)
            ),
            'compress_video': WorkerPool(
                "CompressVideo",
                worker_factory=lambda wid: self._run_compress_video_worker(wid),
                min_workers=1,
                max_workers=queue_settings.get('video_workers', 1)
            ),
            'upload': WorkerPool(
                "Upload",
                worker_factory=lambda wid: self._run_upload_worker(wid),
                min_workers=1,
                max_workers=queue_settings.get('upload_workers', 3)
            ),
        }

        for name, pool in self.pools.items():
            try:
                await asyncio.wait_for(pool.start(), timeout=10.0)
            except Exception as e:
                logger.error(f"❌ Ошибка запуска пула {name}: {e}")

        self._monitor_task = asyncio.create_task(self._monitor_resources())

        if total := await self.db.count_pending():
            logger.info(f"📊 В очереди {total} файлов")

    async def stop(self) -> None:
        """Останавливает систему очередей."""
        logger.info("🛑 Остановка системы очередей...")
        self.running = False

        # Останавливаем мониторинг
        if self._monitor_task:
            self._monitor_task.cancel()
            try:
                await self._monitor_task
            except asyncio.CancelledError:
                pass

        # Останавливаем все пулы
        stop_tasks = [pool.stop() for pool in self.pools.values()]
        try:
            await asyncio.wait_for(
                asyncio.gather(*stop_tasks, return_exceptions=True),
                timeout=60.0
            )
        except asyncio.TimeoutError:
            logger.warning("⚠️ Пулы не остановились за 60 секунд; отменяю оставшиеся задачи")
            remaining = [
                task for pool in self.pools.values()
                for task in pool.tasks if not task.done()
            ]
            for task in remaining:
                task.cancel()
            if remaining:
                await asyncio.gather(*remaining, return_exceptions=True)

        await asyncio.sleep(1)

        # Останавливаем ffmpeg
        if self.comp:
            if hasattr(self.comp, 'request_shutdown'):
                self.comp.request_shutdown()
            await self.comp.stop_all_ffmpeg()
            await asyncio.sleep(5)

        try:
            await self.db.checkpoint()
        except Exception:
            pass
        logger.info("✅ Система очередей остановлена")

    # =========================================================================
    # МОНИТОРИНГ РЕСУРСОВ
    # =========================================================================

    async def _monitor_resources(self) -> None:
        """Мониторит ресурсы и адаптирует все 5 пулов."""
        import psutil
        psutil.cpu_percent(interval=None)
        last_checkpoint = time.time()
        
        # Кэш для снижения нагрузки на БД
        _cached_counts = None
        _cached_counts_time = 0.0
        COUNTS_CACHE_TTL = 10.0
        
        logger.info("📡 Монитор ресурсов запущен")

        while self.running:
            try:
                await asyncio.sleep(5)
                cpu = psutil.cpu_percent(interval=None)
                
                now = time.time()
                if _cached_counts is None or now - _cached_counts_time > COUNTS_CACHE_TTL:
                    try:
                        counts = await self.db.get_queue_counts()
                        _cached_counts = counts
                        _cached_counts_time = now
                    except Exception as e:
                        if 'locked' in str(e).lower():
                            logger.debug(f"📡 БД занята, используем кэш мониторинга")
                            counts = _cached_counts if _cached_counts is not None else {}
                        else:
                            logger.error(f"❌ Ошибка мониторинга: {e}")
                            await asyncio.sleep(30)
                            continue
                else:
                    counts = _cached_counts
                
                if counts:
                    # Пропускаем адаптацию, если все очереди пусты И нет активных воркеров
                    total_pending = sum(counts.get(s, 0) for s in (
                        STATUS_PENDING_CHECK, STATUS_PENDING_DOWNLOAD,
                        STATUS_PENDING_COMPRESS, STATUS_PENDING_UPLOAD
                    ))
                    processing_keys = await self.db.get_processing_keys()
                    if total_pending == 0 and not processing_keys:
                        # Очередь пуста и никто не работает — сохраняем финальные счётчики и засыпаем
                        await self.db.set_app_state('session_stats', {
                            'checked': self.pools['check']._processed_count if 'check' in self.pools else 0,
                            'downloaded': self.pools['download']._processed_count if 'download' in self.pools else 0,
                            'compressed': self.session_compressed,
                            'uploaded': self.pools['upload']._processed_count if 'upload' in self.pools else 0,
                            'skipped': self.session_skipped,
                            'errors': self.session_errors
                        })
                        await asyncio.sleep(MONITOR_INTERVAL - 2)
                        continue
                    
                    logger.debug(f"📡 Монитор: counts={counts}")

                    # Синхронизируем лимит download с SimpleAdaptiveDownloader
                    if hasattr(self.tg, 'download_semaphore'):
                        for pool_name, pool in self.pools.items():
                            if pool_name == 'download':
                                pool._dl_limit = self.tg.download_semaphore.get_current_limit()

                    for pool_name, pool in self.pools.items():
                        queue_size = counts.get(self.POOL_STATUS_MAP.get(pool_name, ''), 0)
                        if pool_name == 'compress_photo':
                            queue_size = queue_size // 2
                        elif pool_name == 'compress_video':
                            queue_size = min(queue_size, 5)

                        logger.debug(f"📊 {pool_name}: queue={queue_size}, cpu={cpu:.0f}%, target={pool.target}")
                        await pool.adjust(queue_size, cpu)

                # Сохраняем сессионные счётчики для бота (~каждые 10 секунд)
                await self.db.set_app_state('session_stats', {
                    'checked': self.pools['check']._processed_count if 'check' in self.pools else 0,
                    'downloaded': self.pools['download']._processed_count if 'download' in self.pools else 0,
                    'compressed': self.session_compressed,
                    'uploaded': self.session_uploaded,
                    'skipped': self.session_skipped,
                    'errors': self.session_errors,
                    'total_in_queue': sum(counts.get(s, 0) for s in (
                        STATUS_PENDING_CHECK, STATUS_PENDING_DOWNLOAD,
                        STATUS_PENDING_COMPRESS, STATUS_PENDING_UPLOAD
                    ))
                })

                if time.time() - last_checkpoint > CHECKPOINT_INTERVAL:
                    await self.db.checkpoint()
                    last_checkpoint = time.time()

                await asyncio.sleep(MONITOR_INTERVAL - 2)

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"❌ Ошибка мониторинга: {e}")
                await asyncio.sleep(30)

    # =========================================================================
    # ДОБАВЛЕНИЕ ФАЙЛОВ В ОЧЕРЕДЬ
    # =========================================================================

    async def add_file(self, chat_id: int, message_id: int, filename: str,
                       message: Any, remote_dir: str, topic_id: Optional[int] = None,
                       file_info: Optional[dict] = None) -> bool:
        """Добавляет файл в очередь с полной проверкой дубликатов."""
        await self.db.ensure_loaded()
        key = f"{chat_id}:{message_id}"

        # Проверка 1: уже в очереди
        if await self.db.get_queue_item(key):
            logger.debug(f"🔄 Файл {filename} уже в очереди")
            return False
        
        force_overwrite = await self.db.get_force_overwrite(chat_id, message_id)

        # Проверка 2: уже загружен (смотрим в files, а не queue_items)
        current_state = await self.db.get_file_state(chat_id, message_id)
        if current_state == STATE_UPLOADED:
            logger.debug(f"⏭️ Файл {filename} уже загружен (state=UPLOADED)")
            return False

        chat_name = await self.processor._get_chat_name(chat_id)
        topic_name = await self.processor._get_topic_name(chat_id, topic_id) if topic_id else "general"
        local_path = build_local_path(
            self.download_dir, chat_name, topic_name, filename, message_id, chat_id
        )
        compressed_path = build_compressed_path(
            self.download_dir, chat_name, topic_name, filename, message_id, chat_id
        )

        # A manually reselected terminal file must be fetched again, not reused
        # from a previous local/compressed cache.
        if force_overwrite:
            for cached_path in (local_path, compressed_path):
                try:
                    if os.path.isfile(cached_path) and not os.path.islink(cached_path):
                        os.unlink(cached_path)
                except OSError:
                    logger.warning("Не удалось удалить локальный кэш перед ручной перекачкой: %s", cached_path)

        file_size = 0
        if file_info:
            file_size = file_info.get('size', 0)
        elif message:
            if hasattr(message, 'document') and message.document:
                file_size = message.document.file_size or 0
            elif hasattr(message, 'video') and message.video:
                file_size = message.video.file_size or 0
            elif hasattr(message, 'photo') and message.photo:
                file_size = max([s.file_size for s in message.photo.sizes]) if message.photo.sizes else 0

        # Проверяем текущий статус файла — если уже загружен, не добавляем
        current_state = await self.db.get_file_state(chat_id, message_id)
        if current_state == STATE_UPLOADED:
            logger.debug(f"⏭️ Файл {filename} уже загружен (state=UPLOADED)")
            return False
        
        next_status = FileStatus.PENDING_CHECK

        # Проверяем сжатый файл
        if os.path.exists(compressed_path) and os.path.getsize(compressed_path) > 0:
            is_valid = False
            if await self.db.is_photo(filename):
                is_valid = await asyncio.to_thread(is_valid_image, compressed_path)
            elif await self.db.is_video(filename):
                await asyncio.sleep(2)
                is_valid = await is_valid_video(compressed_path)
            else:
                is_valid = True

            if is_valid:
                next_status = FileStatus.PENDING_UPLOAD
                if file_size == 0:
                    file_size = os.path.getsize(compressed_path)
            else:
                os.unlink(compressed_path)

        # Проверяем локальный файл
        if next_status == FileStatus.PENDING_CHECK and os.path.exists(local_path) \
                and os.path.getsize(local_path) > 0:
            is_valid = False
            saved_md5 = await self.db.get_file_md5(chat_id, message_id)
            if saved_md5:
                if await asyncio.to_thread(calculate_md5, local_path) != saved_md5:
                    os.unlink(local_path)
                else:
                    is_valid = True
            else:
                if await self.db.is_photo(filename):
                    is_valid = await asyncio.to_thread(is_valid_image, local_path)
                elif await self.db.is_video(filename):
                    is_valid = await is_valid_video(local_path)
                else:
                    is_valid = True
                if is_valid:
                    await self.db.set_file_md5(
                        chat_id, message_id,
                        await asyncio.to_thread(calculate_md5, local_path)
                    )

            if is_valid:
                if file_size == 0:
                    file_size = os.path.getsize(local_path)
                next_status = (
                    FileStatus.PENDING_COMPRESS
                    if await self.processor._needs_compress(filename, file_size)
                    else FileStatus.PENDING_UPLOAD
                )
            else:
                os.unlink(local_path)

        item = QueueItem(
            chat_id=chat_id, message_id=message_id, filename=filename,
            remote_dir=remote_dir, message=message, status=next_status,
            local_path=local_path if os.path.exists(local_path) else "",
            compressed_path=compressed_path if os.path.exists(compressed_path) else "",
            file_size=file_size, file_info=file_info or {}
        )
        if topic_id is not None:
            item.metadata['topic_id'] = topic_id
        if force_overwrite:
            item.metadata['force_overwrite'] = True

        success = await self.db.add_queue_item({
            'chat_id': item.chat_id, 'message_id': item.message_id,
            'topic_id': item.topic_id, 'filename': item.filename,
            'remote_dir': item.remote_dir, 'local_path': item.local_path,
            'compressed_path': item.compressed_path, 'file_size': item.file_size,
            'status': item.status.value, 'attempts': item.attempts,
            'max_attempts': item.max_attempts, 'created_at': item.created_at,
            'updated_at': item.updated_at, 'metadata': item.metadata,
            'file_info': item.file_info
        })

        if success:
            await self.db.record_queued(chat_id, filename, file_size, topic_id)
            logger.debug(
                f"✅ Добавлен в очередь: {filename} "
                f"(статус: {item.status.value}, размер: {fmt_size(file_size)})"
            )

        return success

    # =========================================================================
    # СТАТУС
    # =========================================================================

    async def get_status(self) -> dict:
        """Возвращает статус системы очередей."""
        counts = await self.db.get_queue_counts()
        active_items = await self.db.get_active_items()

        active_files = []
        downloading = []
        compressing = []
        uploading = []

        for item in active_items:
            worker_type = item.get('worker_type', '')
            active_item = {
                'filename': item['filename'],
                'message_id': item['message_id'],
                'chat_id': item['chat_id'],
                'stage': worker_type,
                'size': item.get('file_size', 0),
                'topic_id': item.get('topic_id'),
                'progress': item.get('progress'),
                'speed': item.get('speed'),
                'eta': item.get('eta'),
                'downloaded': item.get('downloaded'),
                'uploaded': item.get('uploaded'),
                'total_size': item.get('total_size')
            }
            active_files.append(active_item)
            if worker_type == 'download':
                downloading.append(active_item)
            elif worker_type in ('compress_photo', 'compress_video'):
                compressing.append(active_item)
            elif worker_type == 'upload':
                uploading.append(active_item)

        return {
            'running': self.running,
            'queues': counts,
            'active_files': active_files,
            'downloading': downloading,
            'compressing': compressing,
            'uploading': uploading,
            'total_pending': await self.db.count_pending()
        }

    # =========================================================================
    # ОБРАБОТКА ВЫБРАННЫХ ФАЙЛОВ
    # =========================================================================

    async def _add_selected_files_batch(self, chat_ids: List[int], limit: int) -> int:
        """Добавляет пачку ВЫБРАННЫХ файлов в очередь (без дубликатов)."""
        added = 0
        files_to_check = []
        files_info_map: Dict[str, Tuple[int, dict, dict, str]] = {}

        for cid in chat_ids:
            if added >= limit:
                break

            chat_name = await self.processor._get_chat_name(cid)

            for topic in await self.db.get_topics(cid):
                if added >= limit:
                    break
                
                # Берём только ВЫБРАННЫЕ файлы
                remaining = limit - added
                files = await self.db.get_files(
                    cid, topic['topic_id'], state_filter=STATE_SELECTED
                )
                
                # Фильтруем только те, что ещё не в очереди и не загружены
                for file_info in files[:remaining]:
                    # Пропускаем уже загруженные или пропущенные
                    if file_info.get('state') in (STATE_UPLOADED, STATE_SKIPPED):
                        continue
                    
                    key = f"{cid}:{file_info['message_id']}"
                    files_to_check.append(key)
                    files_info_map[key] = (cid, topic, file_info, chat_name)

        if not files_to_check:
            return 0

        # Пакетная проверка наличия в очереди
        existing_keys = await self.db.are_files_in_queue(files_to_check)

        new_files_count = 0
        for key in files_to_check:
            if added >= limit:
                break
            if key in existing_keys:
                continue

            cid, topic, file_info, chat_name = files_info_map[key]
            remote_dir = self.ya.build_remote_path(chat_name, topic['topic_name'])

            if await self.add_file(
                chat_id=cid,
                message_id=file_info['message_id'],
                filename=file_info['filename'],
                message=None,
                remote_dir=remote_dir,
                topic_id=topic['topic_id'],
                file_info=file_info
            ):
                added += 1
                new_files_count += 1

        if new_files_count > 0:
            logger.info(f"📊 Добавлено в очередь: {new_files_count} файлов")
        
        return added

    async def _scan_new_files(self, chat_ids: List[int]) -> int:
        """Инкрементальное сканирование новых файлов и отправка итогового отчёта."""
        logger.info("🔄 Проверка новых файлов в выбранных темах...")
        total_found = 0
        completed = True
        for cid in chat_ids:
            if self._shutdown_manager and self._shutdown_manager.is_requested():
                completed = False
                break
            
            chat_name = await self.processor._get_chat_name(cid)
            await self.db.update_scan_progress(cid, chat_name, 0, 0, 0, None, False)
            
            async def progress_callback(chat_id, chat_name, current_id, max_id, files_found, current_topic, completed):
                await self.db.update_scan_progress(chat_id, chat_name, current_id, max_id, files_found, current_topic, completed)
            
            total_found += await self.tg.incremental_scan_chat(
                cid, self.db, progress_callback
            )

        if completed:
            notifier = getattr(self, "notifier", None)
            if notifier is not None:
                await notifier.send(
                    "🔎 Автосканирование завершено\n"
                    f"Проверено чатов: {len(chat_ids)}\n"
                    f"Найдено новых файлов: {total_found}"
                )
        return total_found

    async def _mark_new_files_as_selected(self, chat_ids: List[int]) -> None:
        """Атомарно переводит новые файлы в выбранных темах в статус SELECTED."""
        logger.info("📌 Перевод новых файлов в выбранных темах в статус SELECTED...")

        async def op(db_conn):
            for chat_id in chat_ids:
                cursor = await db_conn.execute(
                    "SELECT topic_id, topic_name FROM topics "
                    "WHERE chat_id = ? AND is_selected = 1",
                    (chat_id,)
                )
                for topic in await cursor.fetchall():
                    updated = await db_conn.execute(
                        """UPDATE files SET state = ?
                           WHERE chat_id = ? AND topic_id = ? AND state = ?""",
                        (STATE_SELECTED, chat_id, topic['topic_id'], STATE_NEW)
                    )
                    if updated.rowcount > 0:
                        logger.info(
                            f"   ✅ Тема '{topic['topic_name']}': "
                            f"{updated.rowcount} новых файлов выбрано"
                        )

        await self.db._with_transaction(op)

    async def process_selected_files(self) -> int:
        """Главный метод обработки выбранных файлов."""
        logger.info("📋 ОБРАБОТКА ВЫБРАННЫХ ФАЙЛОВ")
        await self.db.ensure_loaded()
        if self._shutdown_manager and self._shutdown_manager.is_requested():
            return 0

        chat_ids = await self.db.get_chat_ids()
        if self._shutdown_manager and self._shutdown_manager.is_requested():
            return 0
        all_stats = await self.db.get_all_stats()
        if self._shutdown_manager and self._shutdown_manager.is_requested():
            return 0
        await self.db.set_app_state('selected_snapshot', all_stats.get('selected_files', 0))
        if self._shutdown_manager and self._shutdown_manager.is_requested():
            return 0

        if not self.running:
            await self.start()

        total_processed = 0
        completed_normally = False

        while True:
            if self._shutdown_manager and self._shutdown_manager.is_requested():
                break

            pending = await self.db.count_pending()
            processing = await self.db.get_processing_keys()

            if pending < self.REFILL_THRESHOLD and not processing and pending == 0:
                logger.info(f"📦 Очередь: {pending} файлов. Добавляем следующую пачку...")

                added = await self._add_selected_files_batch(chat_ids, self.BATCH_SIZE)

                if added == 0 and pending == 0 and not processing:
                    has_more = await self.db.has_selected_files_remaining(chat_ids)
                    if not has_more:
                        # Сканируем новые файлы в выбранных темах
                        logger.info("🔍 Проверяем новые файлы в выбранных темах...")
                        await self._scan_new_files(chat_ids)
                        await self._mark_new_files_as_selected(chat_ids)
                        
                        # Проверяем появились ли новые
                        has_more = await self.db.has_selected_files_remaining(chat_ids)
                        if not has_more:
                            logger.info("✅ Все выбранные файлы обработаны, новых нет")
                            completed_normally = True
                            break
                        else:
                            logger.info("🆕 Найдены новые файлы, продолжаем обработку")
                            continue
                    else:
                        logger.warning(
                            "⚠️ Есть выбранные файлы, но они не добавились в очередь. "
                            "Проверяем через 30с."
                        )
                        await asyncio.sleep(30)
                        continue

                if added > 0:
                    logger.info(f"📊 Добавлено в очередь: {added} файлов")
                total_processed += added

            await asyncio.sleep(30)

        if not (self._shutdown_manager and self._shutdown_manager.is_requested()):
            await self.cleanup_all_downloads(force=True)
            logger.info(f"✅ Сессия завершена")
        else:
            logger.info(f"🛑 Сессия прервана")
        logger.info(f"   📥 Скачано: {self.session_downloaded}")
        logger.info(f"   🗜️ Сжато: {self.session_compressed}")
        logger.info(f"   📤 Загружено: {self.session_uploaded}")
        logger.info(f"   ⏭️ Пропущено: {self.session_skipped}")
        if completed_normally:
            notifier = getattr(self, "notifier", None)
            if notifier is not None:
                await notifier.send(
                    "✅ Очередь обработки завершена\n"
                    f"📥 Скачано: {self.session_downloaded}\n"
                    f"🗜️ Сжато: {self.session_compressed}\n"
                    f"📤 Загружено: {self.session_uploaded}\n"
                    f"⏭️ Пропущено: {self.session_skipped}\n"
                    f"❌ Ошибок: {self.session_errors}"
                )
        return self.session_uploaded

    async def cleanup_all_downloads(self, force: bool = False) -> None:
        """Очищает только временные артефакты, не удаляя пользовательские файлы."""
        if not os.path.isdir(self.download_dir):
            return

        # Failed queue entries can be retried manually, so their compressed
        # artifacts must survive the end-of-session cleanup as well.
        queued_items = await self.db.get_queue_items()
        failed_items = await self.db.get_queue_items(status=STATUS_FAILED)
        protected_paths = {
            path
            for item in (*queued_items, *failed_items)
            for path in (item.get('local_path'), item.get('compressed_path'))
            if path
        }

        deleted = cleanup_temp_files(
            self.download_dir,
            protected_paths,
            base_dir=Path(__file__).resolve().parent
        )
        logger.info(
            "🧹 Очистка временных файлов завершена: удалено %s, "
            "пользовательские и исходные файлы сохранены",
            deleted
        )