import unittest
from unittest.mock import AsyncMock, patch

from telegram_notifications import TelegramNotifier


class TelegramNotifierTests(unittest.IsolatedAsyncioTestCase):
    async def test_sends_to_configured_allowed_users_and_closes_client(self):
        with patch.dict(
            "os.environ",
            {"BOT_TOKEN": "test-token", "ALLOWED_USERS": "123, 456"},
            clear=False,
        ), patch("telegram_notifications.Bot") as bot_factory:
            bot = bot_factory.return_value
            bot.initialize = AsyncMock()
            bot.send_message = AsyncMock()
            bot.shutdown = AsyncMock()

            notifier = TelegramNotifier()
            await notifier.send("Report")
            await notifier.send("Second report")
            await notifier.close()

            bot.initialize.assert_awaited_once()
            self.assertEqual(
                [call.kwargs["chat_id"] for call in bot.send_message.await_args_list],
                [123, 456, 123, 456],
            )
            bot.shutdown.assert_awaited_once()

    async def test_missing_configuration_disables_notifications(self):
        with patch.dict(
            "os.environ",
            {"BOT_TOKEN": "", "ALLOWED_USERS": ""},
            clear=False,
        ), patch("telegram_notifications.Bot") as bot_factory:
            notifier = TelegramNotifier()
            await notifier.send("Report")
            await notifier.close()
            bot_factory.assert_not_called()

    async def test_delivery_errors_do_not_escape_into_backup(self):
        with patch.dict(
            "os.environ",
            {"BOT_TOKEN": "test-token", "ALLOWED_USERS": "123"},
            clear=False,
        ), patch("telegram_notifications.Bot") as bot_factory:
            bot = bot_factory.return_value
            bot.initialize = AsyncMock()
            bot.send_message = AsyncMock(side_effect=RuntimeError("network unavailable"))
            bot.shutdown = AsyncMock()

            notifier = TelegramNotifier()
            await notifier.send("Report")
            await notifier.close()

            bot.send_message.assert_awaited_once()
            bot.shutdown.assert_awaited_once()
