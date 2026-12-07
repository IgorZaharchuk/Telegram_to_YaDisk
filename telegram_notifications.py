"""Telegram notifications for backup lifecycle events."""

import asyncio
import logging
import os
from typing import Optional

from telegram import Bot

logger = logging.getLogger(__name__)


class TelegramNotifier:
    """Sends low-volume operational reports to configured bot users."""

    def __init__(self) -> None:
        token = os.getenv("BOT_TOKEN", "").strip()
        users = os.getenv("ALLOWED_USERS", "")
        self.chat_ids = []
        for value in users.split(","):
            value = value.strip()
            if value:
                try:
                    self.chat_ids.append(int(value))
                except ValueError:
                    logger.warning("Ignoring invalid ALLOWED_USERS entry: %r", value)
        self.bot: Optional[Bot] = Bot(token=token) if token and self.chat_ids else None
        self._initialized = False
        self._lock = asyncio.Lock()

    async def send(self, message: str) -> None:
        """Send a report without allowing Telegram failures to interrupt backup."""
        if self.bot is None:
            return
        async with self._lock:
            try:
                if not self._initialized:
                    await self.bot.initialize()
                    self._initialized = True
                for chat_id in self.chat_ids:
                    try:
                        await self.bot.send_message(chat_id=chat_id, text=message)
                    except Exception:
                        logger.exception(
                            "Failed to send Telegram report to configured user %s",
                            chat_id,
                        )
            except Exception:
                logger.exception("Telegram report delivery is unavailable")

    async def close(self) -> None:
        """Release the Bot API HTTP session after the backup process stops."""
        if self.bot is None or not self._initialized:
            return
        async with self._lock:
            try:
                await self.bot.shutdown()
            except Exception:
                logger.exception("Failed to close Telegram notification client")
            finally:
                self._initialized = False
