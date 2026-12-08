import unittest
from unittest.mock import AsyncMock, patch

from telegram_notifications import (
    REPORT_CHAT_STATE_KEY,
    TelegramNotifier,
    parse_report_chat_input,
    parse_report_chat_setup_token,
)


class TelegramNotifierTests(unittest.IsolatedAsyncioTestCase):
    async def test_sends_only_to_separately_configured_report_chat(self):
        with patch.dict(
            "os.environ",
            {"BOT_TOKEN": "test-token", "ALLOWED_USERS": "504713649"},
            clear=False,
        ), patch("telegram_notifications.Bot") as bot_factory:
            bot = bot_factory.return_value
            bot.initialize = AsyncMock()
            bot.send_message = AsyncMock()
            bot.shutdown = AsyncMock()
            db = AsyncMock()
            db.get_app_state = AsyncMock(return_value=-1003836251882)

            notifier = TelegramNotifier(db)
            await notifier.send("Report")
            await notifier.send("Second report")
            await notifier.close()

            bot.initialize.assert_awaited_once()
            self.assertEqual(
                [call.kwargs["chat_id"] for call in bot.send_message.await_args_list],
                [-1003836251882, -1003836251882],
            )
            db.get_app_state.assert_awaited_with(REPORT_CHAT_STATE_KEY)
            bot.shutdown.assert_awaited_once()

    async def test_missing_report_destination_disables_notifications(self):
        with patch.dict(
            "os.environ",
            {"BOT_TOKEN": "test-token", "ALLOWED_USERS": "504713649"},
            clear=False,
        ), patch("telegram_notifications.Bot") as bot_factory:
            bot = bot_factory.return_value
            bot.initialize = AsyncMock()
            bot.send_message = AsyncMock()
            bot.shutdown = AsyncMock()
            db = AsyncMock()
            db.get_app_state = AsyncMock(return_value=None)

            notifier = TelegramNotifier(db)
            await notifier.send("Report")
            await notifier.close()

            bot.initialize.assert_not_awaited()
            bot.send_message.assert_not_awaited()

    async def test_delivery_errors_do_not_escape_into_backup(self):
        with patch.dict(
            "os.environ",
            {"BOT_TOKEN": "test-token"},
            clear=False,
        ), patch("telegram_notifications.Bot") as bot_factory:
            bot = bot_factory.return_value
            bot.initialize = AsyncMock()
            bot.send_message = AsyncMock(side_effect=RuntimeError("network unavailable"))
            bot.shutdown = AsyncMock()
            db = AsyncMock()
            db.get_app_state = AsyncMock(return_value=-1003836251882)

            notifier = TelegramNotifier(db)
            await notifier.send("Report")
            await notifier.close()

            bot.send_message.assert_awaited_once()
            bot.shutdown.assert_awaited_once()

    def test_parse_channel_binding_command_token(self):
        self.assertEqual(
            parse_report_chat_setup_token("/setreportchat AbCd_123-xy"),
            "AbCd_123-xy",
        )
        self.assertEqual(
            parse_report_chat_setup_token("/setreportchat@tg2ya_bot AbCd_123-xy"),
            "AbCd_123-xy",
        )
        self.assertIsNone(parse_report_chat_setup_token("/start AbCd_123-xy"))
        self.assertIsNone(parse_report_chat_setup_token("/setreportchat"))
        self.assertIsNone(parse_report_chat_setup_token("/setreportchat bad.token"))

    def test_parse_numeric_id_and_web_telegram_link(self):
        self.assertEqual(parse_report_chat_input("-1003836251882"), -1003836251882)
        self.assertEqual(
            parse_report_chat_input("https://web.telegram.org/a/#-1003836251882"),
            -1003836251882,
        )
        self.assertIsNone(parse_report_chat_input("https://t.me/+hQHsauBVeLwwZWEy"))
