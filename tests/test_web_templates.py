import re
import unittest
from html.parser import HTMLParser
from pathlib import Path

from jinja2 import Environment, FileSystemLoader
from unittest.mock import patch

from web.server import _build_topic_disk_path


ROOT = Path(__file__).resolve().parents[1]
TEMPLATE_DIR = ROOT / "web" / "templates"
STRICT_TAGS = {"div", "form", "table", "thead", "tbody", "tr", "td", "th", "button"}


class StructureParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack = []
        self.errors = []

    def handle_starttag(self, tag, attrs):
        if tag in STRICT_TAGS:
            self.stack.append(tag)

    def handle_endtag(self, tag):
        if tag not in STRICT_TAGS:
            return
        if not self.stack:
            self.errors.append(f"Unexpected closing tag </{tag}>")
            return
        current = self.stack.pop()
        if current != tag:
            self.errors.append(f"Expected </{current}> but found </{tag}>")

    def close(self):
        super().close()
        if self.stack:
            self.errors.append("Unclosed tags: " + ", ".join(self.stack))


class WebTemplateTests(unittest.TestCase):
    def test_general_chat_name_is_preserved_in_yandex_path(self):
        self.assertEqual(_build_topic_disk_path("general", "general"), "/tg_backup/general")
        self.assertEqual(_build_topic_disk_path("Chat", "general"), "/tg_backup/Chat")

    @classmethod
    def setUpClass(cls):
        cls.environment = Environment(loader=FileSystemLoader(str(TEMPLATE_DIR)))

    def test_all_templates_compile(self):
        for template_path in sorted(TEMPLATE_DIR.glob("*.html")):
            with self.subTest(template=template_path.name):
                self.environment.get_template(template_path.name)

    def test_template_structure_is_balanced(self):
        for template_path in sorted(TEMPLATE_DIR.glob("*.html")):
            with self.subTest(template=template_path.name):
                parser = StructureParser()
                parser.feed(template_path.read_text(encoding="utf-8"))
                parser.close()
                self.assertEqual(parser.errors, [], "\n".join(parser.errors))

    def test_topic_file_paths_use_safe_json_serialization(self):
        source = (TEMPLATE_DIR / "topic_files.html").read_text(encoding="utf-8")
        self.assertIn("disk_paths|tojson", source)
        self.assertIn("data-disk-path", source)
        self.assertIn("f.remote_filename or f.filename", source)
        self.assertIn("JSON.stringify({ paths: batch })", source)
        self.assertIn("const batchSize = 6", source)
        self.assertIn("diskPaths.slice(i, i + batchSize)", source)
        self.assertNotIn('var fp=[{% for f in files %}', source)

    def test_topic_preview_fetch_uses_post_json(self):
        source = (TEMPLATE_DIR / "topic_files.html").read_text(encoding="utf-8")
        self.assertIn('method: "POST"', source)
        self.assertIn('headers: { "Content-Type": "application/json" }', source)
        self.assertIn('JSON.stringify({ paths: batch })', source)
        self.assertIn("Promise.allSettled(batches.map(function (batch)", source)
        self.assertIn('if (result.status === "fulfilled") Object.assign(links, result.value)', source)
        self.assertIn("const batchSize = 6", source)
        self.assertNotIn('JSON.stringify({ paths: diskPaths })', source)
        self.assertNotIn('fetch("/backup/yadisk/links?paths=', source)

    def test_dashboard_chat_names_link_to_chat_detail(self):
        source = (TEMPLATE_DIR / "dashboard.html").read_text(encoding="utf-8")
        self.assertIn("url_for('backup.chat_detail', chat_id=c.chat_id)", source)
        self.assertIn("url_for('backup.chat_detail', chat_id=cid)", source)
        self.assertIn("titleLink.href = '/backup/chat/' + encodeURIComponent(chatId)", source)
        self.assertIn("link.href = '/backup/chat/' + encodeURIComponent(chat.chat_id)", source)

    def test_dashboard_updates_dynamic_sections_with_resilient_polling(self):
        source = (TEMPLATE_DIR / "dashboard.html").read_text(encoding="utf-8")
        self.assertIn("renderActive(data.active)", source)
        self.assertIn("renderScan(data.scan_progress)", source)
        self.assertIn("renderChatStats(data.chat_stats)", source)
        self.assertIn("window.setInterval(function ()", source)
        self.assertIn("}, 1000)", source)
        self.assertIn("if (!document.hidden) refresh();", source)
        self.assertIn("new AbortController()", source)
        self.assertIn("signal: controller.signal", source)
        self.assertIn("}, 10000)", source)
        self.assertIn("window.clearTimeout(requestTimeout)", source)
        self.assertIn("activeSnapshot !== lastActiveSnapshot", source)
        self.assertIn("scanSnapshot !== lastScanSnapshot", source)
        self.assertIn("chatStatsSnapshot !== lastChatStatsSnapshot", source)
        self.assertNotIn("window.location.reload()", source)
        self.assertNotIn("}, 4000)", source)
        self.assertIn("blinker.textContent = '🟢'", source)
        self.assertIn("blinker.style.opacity = blinker.style.opacity === '0.35' ? '1' : '0.35'", source)
        self.assertIn("statusDot.classList.toggle('running', !!data.running)", source)
        self.assertIn("statusDot.classList.toggle('stopped', !data.running)", source)
        self.assertNotIn("statusDot.className = 'status-dot '", source)
        self.assertIn("blinker.textContent = '🔴'", source)
        self.assertIn("blinker.style.opacity = '1'", source)
        self.assertIn("Связь с сервером работает", source)
        self.assertIn("Нет ответа от сервера", source)
        self.assertNotIn("Math.floor(Date.now() / 4000)", source)

    def test_chats_page_polls_global_scan_progress_without_reload(self):
        source = (TEMPLATE_DIR / "chats.html").read_text(encoding="utf-8")
        self.assertIn("Сканировать все чаты", source)
        self.assertNotIn("Сканирование не выполняется", source)
        self.assertIn("setInterval(refresh, 2000)", source)
        self.assertIn("data.scan_progress", source)
        self.assertNotIn("http-equiv=" + '"refresh"', source)

    def test_dashboard_does_not_force_periodic_full_page_reload(self):
        source = (TEMPLATE_DIR / "dashboard.html").read_text(encoding="utf-8")
        self.assertIn("window.setInterval(function ()", source)
        self.assertIn("}, 1000)", source)
        self.assertNotIn("window.location.reload()", source)
        self.assertNotIn("}, 4000)", source)

    def test_chat_detail_has_live_scan_polling_and_unified_controls(self):
        source = (TEMPLATE_DIR / "chat_detail.html").read_text(encoding="utf-8")
        self.assertIn("backup.chat_status", source)
        self.assertIn("setInterval(refresh, 2000)", source)
        self.assertIn("renderScan(data.scan || {}, !!data.scan_active)", source)
        self.assertIn("Сканировать", source)
        self.assertNotIn("Сканирование не выполняется", source)
        self.assertNotIn("http-equiv=" + '"refresh"', source)

    def test_chat_status_endpoint_is_read_only_and_returns_topics(self):
        source = (ROOT / "web" / "server.py").read_text(encoding="utf-8")
        self.assertIn("@backup_bp.route('/api/chat/<path:chat_id>/status')", source)
        self.assertIn("'scan_active': bool(scan) and not bool(scan.get('completed'))", source)
        self.assertIn("'topics': details['topics']", source)
        endpoint = source.split("def chat_status(chat_id):", 1)[1].split("@backup_bp.route", 1)[0]
        self.assertIn('call_db("get_chat_detail"', endpoint)
        self.assertNotIn(".execute(", endpoint)

    def test_topic_preview_uses_upload_path_sanitization(self):
        with patch("web.server.YA_BASE_PATH", "/tg_backup"):
            self.assertEqual(
                _build_topic_disk_path("Chat/Name", "Topic:One"),
                "/tg_backup/Chat_Name/Topic_One"
            )
            self.assertEqual(
                _build_topic_disk_path("Chat", "general"),
                "/tg_backup/Chat"
            )

    def test_stylesheet_references_resolve(self):
        for template_path in sorted(TEMPLATE_DIR.glob("*.html")):
            source = template_path.read_text(encoding="utf-8")
            for href in re.findall(r'<link[^>]+href=["\']([^"\']+\.css)["\']', source):
                if href.startswith("/backup/static/"):
                    stylesheet = TEMPLATE_DIR / "static" / href.rsplit("/", 1)[-1]
                    with self.subTest(template=template_path.name, stylesheet=href):
                        self.assertTrue(stylesheet.is_file())


if __name__ == "__main__":
    unittest.main()
