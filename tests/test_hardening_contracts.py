import subprocess
import unittest
from pathlib import Path
from unittest import mock

from yandex_uploader import PathSanitizer
from web import server

ROOT = Path(__file__).resolve().parents[1]


class HardeningContractTests(unittest.TestCase):
    def test_remote_filename_cannot_create_path_components(self):
        safe = PathSanitizer.sanitize('folder\\nested/file.txt')
        self.assertNotIn('/', safe)
        self.assertNotIn('\\', safe)

    def test_yandex_browser_is_confined_to_configured_backup_root(self):
        previous = server.YA_BASE_PATH
        server.YA_BASE_PATH = '/private-backups'
        try:
            self.assertTrue(server._is_within_backup_disk_path('/private-backups'))
            self.assertTrue(server._is_within_backup_disk_path('/private-backups/chat/topic'))
            self.assertFalse(server._is_within_backup_disk_path('/private'))
            self.assertFalse(server._is_within_backup_disk_path('/private-backups-elsewhere'))
            self.assertFalse(server._is_within_backup_disk_path('/private-backups/../private'))
            response = server.app.test_client().get('/backup/yadisk?path=%2Fprivate')
            self.assertEqual(response.status_code, 400)
        finally:
            server.YA_BASE_PATH = previous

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
        self.assertIn('git pull --ff-only', script)

    def test_web_setup_does_not_overwrite_proxy_auth_or_tls(self):
        script = (ROOT / 'util/setup_web.sh').read_text(encoding='utf-8')
        for forbidden in ('htpasswd -bc', '/etc/nginx/sites-available/', 'openssl req', 'rm -f /etc/nginx/sites-enabled/default'):
            self.assertNotIn(forbidden, script)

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