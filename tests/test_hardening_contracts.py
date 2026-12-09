import asyncio
import subprocess
import unittest
import json
import sqlite3
import tempfile
from unittest.mock import AsyncMock, patch
from pathlib import Path

from database import DatabaseManager
from yandex_uploader import PathSanitizer
from web import server
from util.check_project import MIN_PYTHON_VERSION, is_env_configured, is_bot_configured, get_local_session_path
from util.pyro_session_maker import create_session

ROOT = Path(__file__).resolve().parents[1]


class HardeningContractTests(unittest.TestCase):
    def test_runtime_modules_share_release_version(self):
        versioned_modules = (
            "main.py",
            "telegram_client.py",
            "yandex_uploader.py",
            "database.py",
            "queue_system.py",
            "compressor.py",
            "telegram_bot.py",
            "web/server.py",
            "application_service.py",
            "db_backup.py",
            "helpers.py",
            "util/check_project.py",
            "util/pyro_session_maker.py",
        )
        for module_path in versioned_modules:
            with self.subTest(module=module_path):
                source = (ROOT / module_path).read_text(encoding="utf-8")
                self.assertIn('__version__ = "0.21.0"', source)

    def test_project_python_minimum_is_consistent(self):
        self.assertEqual(MIN_PYTHON_VERSION, (3, 14))

    def test_readme_documents_sqlite_returning_minimum(self):
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        self.assertIn("SQLite 3.35+", readme)
        self.assertIn("RETURNING", readme)

    def test_readme_documents_actual_upload_recovery(self):
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        self.assertIn("pending_upload откатываются на pending_compress", readme)

    def test_main_preserves_unhandled_exception_reporting(self):
        source = (ROOT / "main.py").read_text(encoding="utf-8")
        self.assertNotIn("_sys.excepthook =", source)
        self.assertNotIn("def _quiet_excepthook", source)

    def test_signal_shutdown_request_is_retained(self):
        import main

        manager = main.ShutdownManager()

        async def run():
            with patch.object(main, "shutdown", manager):
                main.signal_handler(15, None)
                self.assertIsNotNone(manager._signal_task)
                await manager._signal_task

        asyncio.run(run())

    def test_idle_upload_stats_use_confirmed_upload_counter(self):
        source = (ROOT / "queue_system.py").read_text(encoding="utf-8")
        self.assertEqual(source.count("'uploaded': self.session_uploaded"), 2)
        self.assertNotIn(
            "'uploaded': self.pools['upload']._processed_count",
            source,
        )

    def test_empty_schedule_windows_disable_automatic_backup(self):
        db = DatabaseManager()
        with patch.object(db, "is_auto_enabled", new=AsyncMock(return_value=True)):
            with patch.object(db, "get_windows", new=AsyncMock(return_value=[])):
                self.assertFalse(asyncio.run(db.should_run_now()))

    def test_telegram_auto_toggle_is_hidden_without_schedule_windows(self):
        from telegram_bot import Keyboard

        markup = Keyboard.windows([], auto=True)
        callback_data = [
            button.callback_data
            for row in markup.inline_keyboard
            for button in row
        ]
        self.assertNotIn("toggle_auto", callback_data)
        self.assertIn("add_window", callback_data)

    def test_scheduler_uses_database_policy_for_empty_windows(self):
        source = (ROOT / "telegram_bot.py").read_text(encoding="utf-8")
        start = source.index("async def schedule_manager(")
        end = source.index("\n\nasync def start(", start)
        scheduler = source[start:end]
        self.assertIn("should_run: bool = await db.should_run_now()", scheduler)
        self.assertNotIn("if not windows:", scheduler)

    def test_scheduler_window_latch_covers_manual_and_scheduled_runs(self):
        source = (ROOT / "telegram_bot.py").read_text(encoding="utf-8")
        manual_start = source[source.index("async def handle_backup_start("):
                              source.index("async def handle_backup_stop(")]
        manual_stop = source[source.index("async def handle_backup_stop("):
                             source.index("async def _wait_for_shutdown(")]
        force_stop = source[source.index("async def handle_force_kill_confirm("):
                             source.index("async def handle_clear_queue(")]
        scheduler = source[source.index("async def schedule_manager("):
                           source.index("\n\nasync def start(")]
        self.assertIn("_launched_this_window = True", manual_start)
        self.assertIn("_launched_this_window = True", scheduler)
        self.assertNotIn("_launched_this_window = False", manual_stop)
        self.assertNotIn("_launched_this_window = False", force_stop)

    def test_destructive_telegram_actions_require_explicit_confirmation(self):
        source = (ROOT / "telegram_bot.py").read_text(encoding="utf-8")
        clear_prompt = source[
            source.index("async def handle_clear_queue("):
            source.index("async def handle_clear_queue_confirm(")
        ]
        clear_confirm = source[
            source.index("async def handle_clear_queue_confirm("):
            source.index("async def handle_cleanup_temp(")
        ]
        delete_prompt = source[
            source.index("async def handle_remove_chat("):
            source.index("async def handle_remove_chat_confirm(")
        ]
        delete_confirm = source[
            source.index("async def handle_remove_chat_confirm("):
            source.index("async def handle_reset_errors(")
        ]
        self.assertIn("clear_queue_confirm", clear_prompt)
        self.assertNotIn("service.clear_queue()", clear_prompt)
        self.assertIn("service.clear_queue()", clear_confirm)
        self.assertIn("remove_chat_confirm:{chat_id}", delete_prompt)
        self.assertNotIn("service.delete_chat(chat_id)", delete_prompt)
        self.assertIn("service.delete_chat(chat_id)", delete_confirm)
        self.assertIn('"clear_queue_confirm":', source)
        self.assertIn('"remove_chat_confirm":', source)

    def test_validation_workflow_avoids_duplicate_push_and_pr_runs(self):
        workflow = (ROOT / ".github/workflows/python-validation.yml").read_text(encoding="utf-8")
        lines = workflow.splitlines()
        push_index = lines.index("  push:")
        pull_index = lines.index("  pull_request:")
        self.assertEqual(lines[push_index + 1:push_index + 3], ["    branches:", "      - main"])
        self.assertEqual(lines[pull_index + 1:pull_index + 3], ["    branches:", "      - main"])
        self.assertIn("group: python-validation-${{ github.event.pull_request.number || github.ref }}", workflow)
        self.assertIn("cancel-in-progress: true", workflow)
        self.assertNotIn('      - "**"', workflow)

    def test_project_config_check_allows_optional_bot_and_rejects_sample_values(self):
        configured = {
            "API_ID": "123456789",
            "API_HASH": "real-api-hash",
            "YA_DISK_TOKEN": "real-yandex-token",
            "STRING_SESSION": "real-session-string",
        }
        self.assertTrue(is_env_configured(configured))
        without_session = {key: value for key, value in configured.items() if key != "STRING_SESSION"}
        self.assertFalse(is_env_configured(without_session))
        self.assertTrue(is_env_configured(without_session, session_available=True))
        self.assertFalse(is_env_configured({
            **configured, "STRING_SESSION": "ваша_сессия_от_pyro_session_maker"
        }))
        self.assertFalse(is_env_configured({
            **configured, "YA_DISK_TOKEN": "ваш_яндекс_токен"
        }))
        self.assertFalse(is_env_configured({
            **configured, "API_ID": "12345678"
        }))
        self.assertFalse(is_env_configured({
            **configured, "API_HASH": "a1b2c3d4e5f6g7h8i9j0"
        }))

    def test_local_session_path_uses_database_download_directory(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            db_path = root / "backup.db"
            connection = sqlite3.connect(db_path)
            connection.execute("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT)")
            connection.execute(
                "INSERT INTO settings (key, value) VALUES (?, ?)",
                ("paths", json.dumps({"download_dir": "archive/downloads"})),
            )
            connection.commit()
            connection.close()
            expected = root / "archive/downloads/user_session.session"
            self.assertEqual(get_local_session_path(root, db_path), expected)
            expected.parent.mkdir(parents=True)
            expected.touch()
            self.assertTrue(expected.is_file())

    def test_local_session_path_supports_absolute_download_directory(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            download_dir = root / "custom"
            db_path = root / "backup.db"
            connection = sqlite3.connect(db_path)
            connection.execute("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT)")
            connection.execute(
                "INSERT INTO settings (key, value) VALUES (?, ?)",
                ("paths", json.dumps({"download_dir": str(download_dir)})),
            )
            connection.commit()
            connection.close()
            self.assertEqual(
                get_local_session_path(root, db_path),
                download_dir / "user_session.session",
            )

    def test_local_session_path_rejects_non_object_paths_setting(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            db_path = root / "backup.db"
            connection = sqlite3.connect(db_path)
            connection.execute("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT)")
            connection.execute(
                "INSERT INTO settings (key, value) VALUES (?, ?)",
                ("paths", json.dumps([])),
            )
            connection.commit()
            connection.close()

            self.assertEqual(
                get_local_session_path(root, db_path),
                root / ".invalid-session-path",
            )

    def test_optional_bot_module_is_checked_only_with_valid_credentials(self):
        self.assertFalse(is_bot_configured({}))
        for placeholder in (
            "ваш_токен_бота_от_BotFather", "your_bot_token_here", "replace_me",
        ):
            self.assertFalse(is_bot_configured({
                "BOT_TOKEN": placeholder,
                "ALLOWED_USERS": "1, 2",
            }))
        self.assertFalse(is_bot_configured({
            "BOT_TOKEN": "123456:test-token",
            "ALLOWED_USERS": "",
        }))
        self.assertFalse(is_bot_configured({
            "BOT_TOKEN": "123456:test-token",
            "ALLOWED_USERS": "1,invalid",
        }))
        self.assertTrue(is_bot_configured({
            "BOT_TOKEN": "123456:test-token",
            "ALLOWED_USERS": "1, 2",
        }))

    def test_session_maker_does_not_close_client_when_connect_fails(self):
        class FakeClient:
            is_connected = False
            is_initialized = False
            disconnect = AsyncMock()
            stop = AsyncMock()

            async def connect(self):
                raise RuntimeError("connection failed")

        client = FakeClient()
        with patch("builtins.input", side_effect=["123456789", "api-hash", "+123456789"]):
            with patch("util.pyro_session_maker.Client", return_value=client):
                with patch("builtins.print"):
                    asyncio.run(create_session())
        client.disconnect.assert_not_awaited()
        client.stop.assert_not_awaited()

    def test_session_maker_disconnects_manually_connected_client(self):
        class FakeClient:
            is_connected = True
            is_initialized = False
            disconnect = AsyncMock()
            stop = AsyncMock()

            async def connect(self):
                return None

            async def send_code(self, phone):
                raise RuntimeError("send failed")

        client = FakeClient()
        with patch("builtins.input", side_effect=["123456789", "api-hash", "+123456789"]):
            with patch("util.pyro_session_maker.Client", return_value=client):
                with patch("builtins.print"):
                    asyncio.run(create_session())
        client.disconnect.assert_awaited_once()
        client.stop.assert_not_awaited()

    def test_session_maker_stops_initialized_client(self):
        class FakeClient:
            is_connected = True
            is_initialized = True
            disconnect = AsyncMock()
            stop = AsyncMock()

            async def connect(self):
                return None

            async def send_code(self, phone):
                raise RuntimeError("send failed")

        client = FakeClient()
        with patch("builtins.input", side_effect=["123456789", "api-hash", "+123456789"]):
            with patch("util.pyro_session_maker.Client", return_value=client):
                with patch("builtins.print"):
                    asyncio.run(create_session())
        client.stop.assert_awaited_once()
        client.disconnect.assert_not_awaited()

    def test_session_maker_fetches_authenticated_user_after_sign_in(self):
        from types import SimpleNamespace

        user = SimpleNamespace(
            first_name="Test", last_name="User", username="testuser", id=123
        )

        class FakeClient:
            is_connected = True
            is_initialized = False
            disconnect = AsyncMock()

            async def connect(self):
                return None

            async def send_code(self, phone):
                return SimpleNamespace(phone_code_hash="hash")

            async def sign_in(self, phone, phone_code_hash, code):
                return None

            async def export_session_string(self):
                return "session-string"

            get_me = AsyncMock(return_value=user)

        client = FakeClient()
        with patch(
            "builtins.input",
            side_effect=["123456789", "api-hash", "+123456789", "12345", "n"],
        ):
            with patch("util.pyro_session_maker.Client", return_value=client):
                with patch("builtins.print"):
                    asyncio.run(create_session())
        client.get_me.assert_awaited_once()
        client.disconnect.assert_awaited_once()

    def test_remote_filename_cannot_create_path_components(self):
        safe = PathSanitizer.sanitize('folder\\nested/file.txt')
        self.assertNotIn('/', safe)
        self.assertNotIn('\\', safe)

    def test_yandex_browser_is_confined_to_configured_backup_root(self):
        previous_base_path = server.YA_BASE_PATH
        previous_db_path = server.DB_PATH
        with tempfile.TemporaryDirectory() as temp_dir:
            # Isolate the test from a real production DB that may define
            # upload.base_path and intentionally override YA_BASE_PATH.
            server.DB_PATH = str(Path(temp_dir) / "backup.db")
            server.YA_BASE_PATH = '/private-backups'
            try:
                with patch.object(server, "call_db", return_value={}):
                    self.assertTrue(server._is_within_backup_disk_path('/private-backups'))
                    self.assertTrue(server._is_within_backup_disk_path('/private-backups/chat/topic'))
                    self.assertFalse(server._is_within_backup_disk_path('/private'))
                    self.assertFalse(server._is_within_backup_disk_path('/private-backups-elsewhere'))
                    self.assertFalse(server._is_within_backup_disk_path('/private-backups/../private'))
                    response = server.app.test_client().get('/backup/yadisk?path=%2Fprivate')
                    self.assertEqual(response.status_code, 400)
            finally:
                server.YA_BASE_PATH = previous_base_path
                server.DB_PATH = previous_db_path

    def test_compact_file_callbacks_stay_below_telegram_limit(self):
        payloads = [
            f"ft:{-1001234567890}:{12345678901234567890}:{1234567890}",
            f"fyt:{-1001234567890}:{12345678901234567890}:archive",
            f"fso:{-1001234567890}:{12345678901234567890}:video:desc",
            f"fpg:{-1001234567890}:{12345678901234567890}:9999",
            f"fsa:{-1001234567890}:{12345678901234567890}",
        ]
        self.assertTrue(all(len(payload) <= 64 for payload in payloads))

    def test_shell_installers_have_valid_syntax(self):
        for relative in ('util/install.sh', 'util/setup_web.sh'):
            result = subprocess.run(['bash', '-n', str(ROOT / relative)], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_installer_does_not_destroy_existing_venv_or_kill_by_process_name(self):
        script = (ROOT / 'util/install.sh').read_text(encoding='utf-8')
        self.assertNotIn('rm -rf venv', script)
        self.assertNotIn('pgrep -f', script)
        self.assertIn('pull --ff-only', script)

    def test_zip_installer_uses_isolated_staging_and_never_merges_existing_target(self):
        script = (ROOT / 'util/install.sh').read_text(encoding='utf-8')
        self.assertIn('mktemp -d "$INSTALL_PARENT/.tg2ya-install.XXXXXX"', script)
        self.assertIn('unzip -q "$ZIP_FILE" -d "$STAGING_DIR"', script)
        self.assertIn('mv -Tn -- "$EXTRACTED_DIR" "$INSTALL_DIR"', script)
        self.assertIn('[[ -e "$INSTALL_DIR" || -L "$INSTALL_DIR" ]]', script)
        self.assertNotIn('unzip -q /tmp/tg.zip -d "$HOME"', script)

    def test_web_setup_does_not_overwrite_proxy_auth_or_tls(self):
        script = (ROOT / 'util/setup_web.sh').read_text(encoding='utf-8')
        for forbidden in ('htpasswd -bc', '/etc/nginx/sites-available/', 'openssl req', 'rm -f /etc/nginx/sites-enabled/default'):
            self.assertNotIn(forbidden, script)
        self.assertIn('python3 -m venv', script)
        self.assertIn('pip install -r "$PROJECT_DIR/requirements.txt"', script)
        self.assertNotIn('pip install --user', script)

    def test_controls_template_uses_shared_css(self):
        controls = (ROOT / 'web/templates/controls.html').read_text(encoding='utf-8')
        self.assertNotIn('<style>', controls)
        self.assertIn('/backup/static/main.css', controls)
        for name in ('history.html', 'logs.html', 'queue.html'):
            template = (ROOT / 'web/templates' / name).read_text(encoding='utf-8')
            self.assertIn('pag-block', template)

    def test_readme_does_not_reference_nonexistent_config_or_unit_template(self):
        readme = (ROOT / 'README.md').read_text(encoding='utf-8')
        self.assertNotIn('.env.example', readme)
        self.assertNotIn('telegram-bot.service', readme)


if __name__ == '__main__':
    unittest.main()