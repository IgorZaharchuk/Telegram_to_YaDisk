"""Telegram notifications for backup lifecycle events."""

import asyncio
import logging
import os
import re
from typing import Optional

from telegram import Bot

logger = logging.getLogger(__name__)
REPORT_CHAT_STATE_KEY = "telegram_report_chat_id"


def parse_report_chat_setup_token(value: str) -> Optional[str]:
    """Extract the one-time token from a channel binding command."""
    parts = value.strip().split()
    if len(parts) != 2 or not re.fullmatch(
        r"/setreportchat(?:@[A-Za-z0-9_]+)?", parts[0], flags=re.IGNORECASE
    ):
        return None
    if not re.fullmatch(r"[A-Za-z0-9_-]{8,64}", parts[1]):
        return None
    return parts[1]


def parse_report_chat_input(value: str) -> Optional[int]:
    """Accept a numeric chat ID or Telegram Web URL with an ID fragment."""
    value = value.strip()
    if re.fullmatch(r"-?\d+", value):
        try:
            return int(value)
        except ValueError:
            return None
    match = re.fullmatch(
        r"https?://web\.telegram\.org/[^#]*#(-100\d+)",
        value,
        flags=re.IGNORECASE,
    )
    if match:
        try:
            return int(match.group(1))
        except ValueError:
            return None
    return None


class TelegramNotifier:
    """Sends lifecycle reports only to the separately configured report chat."""

    def __init__(self, db=None) -> None:
        self.db = db
        token = os.getenv("BOT_TOKEN", "").strip()
        self.bot: Optional[Bot] = Bot(token=token) if token else None
        self._initialized = False
        self._lock = asyncio.Lock()

    async def send(self, message: str) -> None:
        """Send a report to the configured destination, never to ALLOWED_USERS."""
        if self.bot is None or self.db is None:
            return
        async with self._lock:
            try:
                chat_id = await self.db.get_app_state(REPORT_CHAT_STATE_KEY)
                if chat_id is None:
                    return
                try:
                    chat_id = int(chat_id)
                except (TypeError, ValueError):
                    logger.error("Configured Telegram report chat ID is invalid")
                    return
                if not self._initialized:
                    await self.bot.initialize()
                    self._initialized = True
                try:
                    await self.bot.send_message(chat_id=chat_id, text=message)
                except Exception:
                    logger.exception(
                        "Failed to send Telegram report to configured report chat %s",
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
